// Package cli provides easy-to-use commands to manage, monitor, and utilize AIS clusters.
// This file contains error handlers and utilities.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package cli

import (
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"strings"

	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/api/env"
	"github.com/NVIDIA/aistore/cmd/cli/config"
	"github.com/NVIDIA/aistore/cmd/cli/teb"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/debug"

	"github.com/urfave/cli"
)

const (
	errFmtSameBucket = "cannot %s bucket %q onto itself"
	errFmtExclusive  = "flags %s and %s are mutually exclusive"
)

type (
	errUsage struct {
		helpData      any
		context       *cli.Context
		message       string
		bottomMessage string
		helpTemplate  string
	}
	errAdditionalInfo struct {
		baseErr        error
		additionalInfo string
	}
	errDoesNotExist struct {
		what   string
		name   string
		suffix string
	}
	errStripped struct {
		err error
		msg string
	}
)

var (
	errUserCancel = errors.New("operation canceled")
)

//////////////
// errUsage //
//////////////

func (e *errUsage) Error() string {
	msg := helpErrMessage(e.helpTemplate, e.helpData)

	// remove "alias for" (simplify)
	reg := regexp.MustCompile(aliasForRegex)
	if loc := reg.FindStringIndex(msg); loc != nil {
		msg = msg[:loc[0]] + msg[loc[1]:]
	}

	// format
	if e.bottomMessage != "" {
		msg = strings.TrimSuffix(msg, "\n")
		msg = strings.TrimSuffix(msg, "\n")
		msg += "\n\n" + e.bottomMessage + "\n"
	}
	if e.context.Command.Name != "" {
		return fmt.Sprintf("Incorrect '%s %s' usage: %s.\n\n%s",
			e.context.App.Name, e.context.Command.Name, e.message, msg)
	}
	return fmt.Sprintf("Incorrect usage: %s.\n%s", e.message, msg)
}

///////////////////////
// errAdditionalInfo //
///////////////////////

func newAdditionalInfoError(err error, info string) error {
	return &errAdditionalInfo{baseErr: err, additionalInfo: info}
}

func (e *errAdditionalInfo) Error() string {
	return fmt.Sprintf("%s.\n%s\n", e.baseErr.Error(), strToSentence(e.additionalInfo))
}

/////////////////////
// errDoesNotExist //
/////////////////////

func (e *errDoesNotExist) Error() string {
	s := fmt.Sprintf("%q does not exist%s", e.name, e.suffix)
	if e.what != "" {
		return e.what + " " + s
	}
	return s
}

func isErrDoesNotExist(err error) bool {
	_, ok := err.(*errDoesNotExist)
	return ok
}

//
// misc. utils, helpers
//

// recognize TLS certificate verification errors
func isCertificateVerificationError(err error) bool {
	// check go type error first
	if _, ok := errors.AsType[*tls.CertificateVerificationError](err); ok {
		return true
	}
	// if serialized, check http type code
	herr := cmn.AsErrHTTP(err)
	return herr != nil && herr.TypeCode == "CertificateVerificationError"
}

func isUnreachableError(err error) (msg string, unreachable bool) {
	switch err := err.(type) {
	case *cmn.ErrHTTP:
		if cliConfVerbose() {
			err.Message = err.StringEx()
		}
		msg = err.Message
		unreachable = isUnreachableHerr(err)
	case *errUsage, *errAdditionalInfo:
		return "", false
	default:
		msg = err.Error()
		if herr := cmn.AsErrHTTP(err); herr != nil {
			unreachable = isUnreachableHerr(herr)
		} else if oerr, ok := errors.AsType[*net.OpError](err); ok && oerr.Op == "dial" {
			unreachable, msg = true, oerr.Error()
		}
	}
	return
}

// - status-based, as reported by the server (see cos.IsUnreachable)
// - or, failed to dial (connection refused, DNS lookup, dial timeout)
// (not unwrapping into cos.IsUnreachable: client timeouts and EOFs are not "unreachable")
func isUnreachableHerr(herr *cmn.ErrHTTP) bool {
	if oerr, ok := errors.AsType[*net.OpError](herr); ok && oerr.Op == "dial" {
		return true
	}
	return cos.IsUnreachable(nil, herr.Status)
}

// return the node URL that failed, if different from the configured CLI endpoint
// (e.g., primary from the cluster map)
func unreachableOther(err error) string {
	uerr, ok := errors.AsType[*url.Error](err)
	if !ok {
		return ""
	}
	u, e1 := url.Parse(uerr.URL)
	c, e2 := url.Parse(clusterURL)
	if e1 != nil || e2 != nil || u.Host == c.Host {
		return ""
	}
	return u.Scheme + "://" + u.Host
}

func redErr(err error) error {
	msg := strings.TrimRight(err.Error(), "\n")
	if i := strings.Index(msg, "Error:"); i >= 0 && len(msg) > i+10 {
		// e.g. "CertificateVerificationError: ..."
		if cos.IsAlphaNice(msg[:i]) {
			typeCode := msg[:i+6]

			// NOTE (usability vs hardcoded check)
			// quoting Go source, "OpError is the error type usually returned by functions in the net package."
			// the "Op" part in it is likely from "operation" - tells nothing...
			if typeCode == "OpError:" {
				typeCode = "NetworkError:"
			}

			return errors.New(fred(typeCode) + msg[i+6:])
		}
	}
	return errors.New(fred("Error: ") + msg)
}

func commandNotFoundError(c *cli.Context, cmd string) *errUsage {
	msg := "unknown subcommand \"" + cmd + "\""
	if !isAlphaLc(msg) {
		msg = "unknown or misplaced \"" + cmd + "\""
	}
	var (
		// via `similarWords` map
		similar = findCmdByKey(cmd).ToSlice()

		// alternatively, using https://en.wikipedia.org/wiki/Damerau–Levenshtein_distance
		closestCommand, distance = findClosestCommand(cmd, c.App.VisibleCommands())

		// finally, the case of trailing `show` (`ais object ... show` == `ais show object`)
		trailingShow = argLast(c) == commandShow
	)
	return &errUsage{
		context:       c,
		message:       msg,
		helpData:      c.App,
		helpTemplate:  teb.ExtendedUsageTmpl,
		bottomMessage: didYouMeanMessage(c, cmd, similar, closestCommand, distance, trailingShow),
	}
}

func didYouMeanMessage(c *cli.Context, cmd string, similar []string, closestCommand string, distance int, trailingShow bool) string {
	const prefix = "Did you mean: '"
	sb := &strings.Builder{}

	switch {
	case trailingShow:
		sb.WriteString(prefix)
		sb.WriteString(c.App.Name) // NOTE: the entire command-line (vs cliName)
		sb.WriteByte(' ')
		sb.WriteString(commandShow)
		sb.WriteByte(' ')
		sb.WriteString(c.Args()[0])
		sbWriteFlags(c, sb)
		sb.WriteString("'?")
		sbWriteSearch(sb, cmd, true)
	case strings.Contains(cmd, apc.BckProviderSeparator):
		_, objName, err := cmn.ParseBckObjectURI(cmd, cmn.ParseURIOpts{})
		if err != nil {
			return ""
		}
		sb.WriteString(prefix)
		sb.WriteString(c.App.Name) // ditto
		sbWriteTail(c, sb)
		sb.WriteByte(' ')
		if objName == "" {
			sb.WriteString(commandBucket)
		} else {
			sb.WriteString(commandObject)
		}
		sb.WriteByte(' ')
		sb.WriteString(cmd)
		sbWriteFlags(c, sb)
		sb.WriteString("'?")
	case len(similar) == 1:
		sb.WriteString(prefix)
		msg := fmt.Sprintf("%v", similar)
		sb.WriteString(msg)
		sbWriteTail(c, sb)
		sbWriteFlags(c, sb)
		sb.WriteString("'?")
		sbWriteSearch(sb, cmd, true)
	case distance < max(incorrectCmdDistance, len(cmd)/2):
		sb.WriteString(prefix)
		sb.WriteString(c.App.Name) // ditto
		sb.WriteByte(' ')
		sb.WriteString(closestCommand)
		sbWriteTail(c, sb)
		sbWriteFlags(c, sb)
		sb.WriteString("'?")
		sbWriteSearch(sb, cmd, true)
	default:
		sbWriteSearch(sb, cmd, false)
	}

	return sb.String()
}

func sbWriteTail(c *cli.Context, sb *strings.Builder) {
	if c.NArg() > 1 {
		for _, a := range c.Args()[1:] { // skip the wrong one
			sb.WriteByte(' ')
			sb.WriteString(a)
		}
	}
}

func sbWriteFlags(c *cli.Context, sb *strings.Builder) {
	for _, f := range c.Command.Flags {
		n := flprn(f)
		if !strings.Contains(n, "help") {
			sb.WriteString(" " + n)
		}
	}
}

func sbWriteSearch(sb *strings.Builder, cmd string, found bool) {
	searchCmd := cliName + " " + commandSearch + " " + cmd
	if found {
		sb.WriteString("\n")
		sb.WriteString("If not, try search: '" + searchCmd + "'")
	} else {
		sb.WriteString("Try search: '" + searchCmd + "'")
	}
}

func isAlphaLc(s string) bool {
	for _, c := range s {
		if (c >= 'a' && c <= 'z') || c == '-' {
			continue
		}
		return false
	}
	return true
}

func cannotExecuteError(c *cli.Context, err error, bottomMessage string) *errUsage {
	return &errUsage{
		context:       c,
		message:       err.Error(),
		helpData:      c.Command,
		helpTemplate:  teb.ShortUsageTmpl,
		bottomMessage: bottomMessage,
	}
}

func incorrectUsageMsg(c *cli.Context, fmtMsg string, args ...any) *errUsage {
	if fmtMsg == "" {
		if err := errTailArgsContainFlag(c.Args()); err != nil {
			return _errUsage(c, err.Error())
		}
		fmtMsg = "too many arguments: %v"
	}
	if len(args) == 0 {
		debug.AssertFunc(func() bool { return !strings.Contains(fmtMsg, "%") })
		return _errUsage(c, fmtMsg)
	}
	return _errUsage(c, fmt.Sprintf(fmtMsg, args...))
}

func errMutuallyExclusive(c *cli.Context, flags ...cli.Flag) error {
	for i := range flags {
		fli := flags[i]
		for j := i + 1; j < len(flags); j++ {
			flj := flags[j]
			if flagIsSet(c, fli) && flagIsSet(c, flj) {
				return incorrectUsageMsg(c, errFmtExclusive, qflprn(fli), qflprn(flj))
			}
		}
	}
	return nil
}

func missingArgumentsError(c *cli.Context, missingArgs ...string) *errUsage {
	var msg string
	if len(missingArgs) == 1 && !strings.Contains(missingArgs[0], " ") {
		arg := missingArgs[0]
		if arg != "" && arg[0] == '[' {
			arg = arg[1 : len(arg)-1]
		}
		msg = fmt.Sprintf("missing %q argument", arg)
	} else {
		msg = fmt.Sprintf("missing arguments %q", strings.Join(missingArgs, ", "))
	}
	return _errUsage(c, msg)
}

func missingNVError(c *cli.Context) *errUsage {
	return missingArgumentsError(c, "name=value pairs")
}

func objectNameArgNotExpected(c *cli.Context, objectName string) *errUsage {
	msg := fmt.Sprintf("unexpected object name argument %q", objectName)
	return _errUsage(c, msg)
}

func _errUsage(c *cli.Context, msg string) *errUsage {
	return &errUsage{
		context:      c,
		message:      msg,
		helpData:     c.Command,
		helpTemplate: teb.ShortUsageTmpl,
	}
}

// prints completion (TAB-TAB) error when calling AIS APIs
func completionErr(c *cli.Context, err error) {
	fmt.Fprintln(c.App.ErrWriter)
	fmt.Fprintln(c.App.ErrWriter, formatErr(err))
}

//
// ais errors -- formatting
//

func notV(err error) error {
	if err != nil && !cliConfVerbose() {
		if herr := cmn.AsErrHTTP(err); herr != nil {
			return errors.New(herr.Message)
		}
	}
	return err
}

func V(err error) error {
	if err != nil && cliConfVerbose() {
		if herr := cmn.AsErrHTTP(err); herr != nil {
			herr.Message = herr.StringEx()
			return herr
		}
	}
	return err
}

func hintForTokenRequired(herr *cmn.ErrHTTP) string {
	if herr.Status == http.StatusUnauthorized && herr.TypeCode == "ErrNoToken" {
		return fmt.Sprintf(
			"\n(Hint: log in with AuthN (i.e. '%s %s %s %s -p %s') or provide a JWT using '%s' or '%s')",
			cliName, commandAuth, cmdAuthLogin, userLoginArgument, userPassArgument,
			env.AisAuthToken, env.AisAuthTokenFile,
		)
	}
	return ""
}

// with hints and tips (compare with `stripErr` below)
func formatErr(err error) error {
	if err == nil {
		return nil
	}
	if _, unreachable := isUnreachableError(err); unreachable {
		if other := unreachableOther(err); other != "" {
			return redErr(fmt.Errorf("AIStore cannot be reached at %s (CLI endpoint: %s)", other, clusterURL))
		}
		errmsg := fmt.Sprintf("AIStore cannot be reached at %s\n", clusterURL)
		errmsg += fmt.Sprintf("Make sure that environment '%s' has the address of any AIS gateway (proxy).\n"+
			"For defaults, see CLI config at %s or run `ais show config cli`.",
			env.AisEndpoint, config.Path())
		return redErr(errors.New(errmsg))
	}
	if isCertificateVerificationError(err) {
		const tip = "\n(Tip: the requested DNS name or IP must match a certificate Subject Alternative Name; " +
			"configure a trusted CA with " + env.AisClientCA + " or CLI 'cluster.client_ca_tls')" +
			"\n  For testing only (insecure): 'ais config cli set cluster.skip_verify_crt true'"
		return redErr(errors.New(err.Error() + tip))
	}
	switch err := err.(type) {
	case *cmn.ErrHTTP:
		herr := err
		if hint := hintForTokenRequired(herr); hint != "" {
			return redErr(errors.New(herr.Message + hint))
		}
		return redErr(herr)
	case *errUsage:
		return err
	case *errAdditionalInfo:
		err.baseErr = formatErr(err.baseErr)
		return err
	default:
		return redErr(err)
	}
}

// remove "verb URL" from the error (compare with `formatErr`)
// TODO: add more apc.URLPath* paths
func stripErr(err error) error {
	var (
		s = err.Error()
		l int
	)
	i := strings.Index(s, apc.URLPathObjects.S)
	if i < 0 {
		i = strings.Index(s, apc.URLPathBuckets.S)
	}
	if i < 0 {
		return err
	}

	k := strings.Index(s[i+l:], " ")
	if k < 0 || len(s) < i+l+k+5 {
		return err
	}
	return &errStripped{err: err, msg: s[i+l+k+1:]}
}

func (e *errStripped) Error() string { return e.msg }
func (e *errStripped) Unwrap() error { return e.err }

func isStartingUp(err error) bool {
	if herr, ok := err.(*cmn.ErrHTTP); ok {
		return herr.Status == http.StatusServiceUnavailable
	}
	// TODO: look for fmt.Errorf("... %v", api-error) - must use %w instead
	if uerr := errors.Unwrap(err); uerr != nil {
		if herr, ok := uerr.(*cmn.ErrHTTP); ok {
			return herr.Status == http.StatusServiceUnavailable
		}
	}
	return false
}

//
// misplaced or mistyped flag(s)
//

func errArgIsFlag(c *cli.Context, arg string) (err error) {
	if len(arg) > 1 && arg[0] == '-' {
		err = incorrectUsageMsg(c, "missing command line argument (hint: flag '%s' misplaced?)", arg)
	}
	return err
}

func errTailArgsContainFlag(tail []string) error {
	for _, arg := range tail {
		if len(arg) > 1 && arg[0] == '-' {
			return fmt.Errorf("unrecognized or misplaced option %q", arg)
		}
	}
	return nil
}

// fail the command rather than silently ignore removed option (when it follows command's arguments)
// TODO: remove in v5.5
func errRemovedFlag(args []string) error {
	const removed = "encode-objname"
	for _, arg := range args {
		if arg == "--" {
			break
		}
		name, _, _ := strings.Cut(arg, "=")
		if name == "--"+removed || name == "-"+removed {
			return fmt.Errorf("option '--%s' is removed: object names are now encoded automatically\n"+
				"(to use a name that looks URL-encoded literally, e.g. 'a%%2Fb', specify %s)", removed, qflprn(literalObjnameFlag))
		}
	}
	return nil
}

//
// range read
//

func errRangeReadArch(what string) error {
	return fmt.Errorf("cannot range-read (%s, %s) archived content (%s) - "+NIY, qflprn(lengthFlag), qflprn(offsetFlag), what)
}

//
// parse uri
//

func errBucketNameInvalid(c *cli.Context, arg string, err error) error {
	if errV := errArgIsFlag(c, arg); errV != nil {
		return errV
	}
	if strings.Contains(err.Error(), cos.OnlyPlus) && strings.Contains(err.Error(), "bucket name") {
		if strings.Contains(arg, ":/") && !strings.Contains(arg, apc.BckProviderSeparator) {
			a := strings.Replace(arg, ":/", apc.BckProviderSeparator, 1)
			return fmt.Errorf("bucket name in %q is invalid: (did you mean %q?)", arg, a)
		}
		return fmt.Errorf("bucket name in %q is invalid: "+cos.OnlyPlus, arg)
	}
	return nil
}
