// Package cli provides easy-to-use commands to manage, monitor, and utilize AIS clusters.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package cli

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/url"
	"os"
	"path"
	"slices"
	"sort"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"
	"unicode"

	"github.com/NVIDIA/aistore/api"
	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/api/authn"
	"github.com/NVIDIA/aistore/cmd/cli/hf"
	"github.com/NVIDIA/aistore/cmd/cli/teb"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/debug"
	"github.com/NVIDIA/aistore/cmn/feat"
	"github.com/NVIDIA/aistore/core/meta"

	jsoniter "github.com/json-iterator/go"
	"github.com/urfave/cli"
)

// This file contains common utilities and low-level helpers.

const (
	pemKeyIndicator = "-----BEGIN"

	// Error messages
	dockerErrMsgFmt = "Failed to discover docker proxy URL: %v.\nUsing default %q.\n"
	invalidCmdMsg   = "invalid command name %q"

	gsHost = "storage.googleapis.com"
	s3Host = "s3.amazonaws.com"

	sizeArg  = "SIZE"
	unitsArg = "UNITS"

	incorrectCmdDistance = 3
)

var (
	clusterURL         string
	clientH, clientTLS *http.Client
	apiBP              api.BaseParams
	authParams         api.BaseParams
)

type (
	errInvalidNVpair struct {
		notpair string
		noName  bool // empty name
		missing bool // name followed by another known name (not the trailing argument)
	}
	nvpair struct {
		Name  string
		Value string
	}
	nvpairList []nvpair

	propDiff struct {
		Name    string
		Current string
		Old     string
	}

	dlSourceBackend struct {
		bck    cmn.Bck
		prefix string
	}
	dlSource struct {
		link    string
		backend dlSourceBackend
		headers http.Header // Custom headers for download
	}
)

func joinCommandWords(subcommands ...string) string {
	return strings.Join(subcommands, " ")
}

// TODO: unify, use instead of splitting handlers (that each have different flags)
// reflection possibly can be used but requires way too many lines
func actionIsHandler(action any, handler func(c *cli.Context) error) bool {
	return fmt.Sprintf("%p", action) == fmt.Sprintf("%p", handler)
}

func argLast(c *cli.Context) (last string) {
	if l := c.NArg(); l > 0 {
		last = c.Args().Get(l - 1)
	}
	return
}

// arg[0] only; used together with `optionalTargetIDArgument` & `optionalNodeIDArgument`
func arg0Node(c *cli.Context) (node *meta.Snode, sname string, err error) {
	if c.NArg() > 0 {
		node, sname, err = getNode(c, c.Args().Get(0))
	}
	return
}

func reorderTailArgs(left string, middle []string, right ...string) string {
	var sb strings.Builder
	sb.WriteString(left)
	sb.WriteByte(' ')
	for _, s := range middle {
		sb.WriteString(s)
		sb.WriteByte(' ')
	}
	for _, s := range right {
		sb.WriteString(s)
		sb.WriteByte(' ')
	}
	return strings.TrimSuffix(sb.String(), " ")
}

func isWebURL(url string) bool { return cos.IsHT(url) || cos.IsHTTPS(url) }

func jsonMarshalIndent(v any) ([]byte, error) { return jsoniter.MarshalIndent(v, "", "    ") }

func findClosestCommand(cmd string, candidates []cli.Command) (result string, distance int) {
	var (
		minDist     = math.MaxInt64
		closestName string
	)
	for i := range candidates {
		dist := DamerauLevenstheinDistance(cmd, candidates[i].Name)
		if dist < minDist {
			minDist = dist
			closestName = candidates[i].Name
		}
	}
	return closestName, minDist
}

func briefPause(seconds time.Duration) {
	time.Sleep(seconds * time.Second) //nolint:durationcheck // false positive
}

func isConfigProp(s string) bool {
	props := configPropList()
	for _, p := range props {
		if p == s || strings.HasPrefix(p, s+cmn.IterFieldNameSepa) {
			return true
		}
	}
	return slices.Contains(props, s)
}

func getPrefixFromPrimary() string {
	scheme, _ := cmn.ParseURLScheme(clusterURL)
	if scheme == "" {
		scheme = "http"
	}
	return scheme + apc.BckProviderSeparator
}

// _refreshRate returns the refresh interval for monitoring operations.
// This is a generic utility that only handles the common --refresh flag.
func _refreshRate(c *cli.Context) time.Duration {
	if flagIsSet(c, refreshFlag) {
		return max(parseDurationFlag(c, refreshFlag), refreshRateMinDur)
	}
	return refreshRateDefault
}

// Users can pass in a comma-separated list
func splitCsv(s string) (lst []string) {
	lst = strings.Split(s, ",")
	for i, val := range lst {
		lst[i] = strings.TrimSpace(val)
	}
	return
}

// convert name/value pairs to a map; collect feature and log-module lists
// - names (optional): known names, to report a missing value or an invalid list member
func makePairs(args, names []string) (cos.StrKVs, error) {
	pairs, err := parseNVPairs(args, &nvOpts{listValue: configListValue, names: names})
	if err != nil {
		return nil, err
	}
	nvs := make(cos.StrKVs, len(pairs))
	for _, pair := range pairs {
		nvs[pair.Name] = pair.Value
	}
	return nvs, nil
}

// recognize values that can extend a configuration list
func configListValue(name, val string) bool {
	if val == "" || val == apc.ResetToken {
		return false
	}
	switch name {
	case feat.PropName:
		_, err := parseFeatureFlags(val)
		return err == nil
	case confLogModules:
		return len(splitList(val)) > 0 && badLogModule(val) == ""
	default:
		return false
	}
}

// split a list value (features, log modules, access) at commas and whitespace
func splitList(val string) []string {
	return strings.FieldsFunc(val, func(r rune) bool { return r == ',' || unicode.IsSpace(r) })
}

// return the first unknown log module, if any
func badLogModule(val string) string {
	for _, mod := range splitList(val) {
		if !slices.Contains(cos.Mods[:], mod) {
			return mod
		}
	}
	return ""
}

// recognize values that can extend a bucket access or feature list
func bucketListValue(name, val string) bool {
	if name == feat.PropName {
		return configListValue(name, val)
	}
	if name == cmn.PropBucketAccessAttrs && val != "" {
		_, err := parseBucketACL(val)
		return err == nil
	}
	return false
}

func parseRemAliasURL(c *cli.Context) (alias, remAisURL string, err error) {
	if c.NArg() == 0 {
		return "", "", missingArgumentsError(c, aliasURLPairArgument)
	}
	pairs, err := parseNVPairs(c.Args(), nil)
	if err != nil {
		return "", "", err
	}
	if len(pairs) != 1 {
		return "", "", incorrectUsageMsg(c, "expecting one %s", aliasURLPairArgument)
	}
	alias, remAisURL = pairs[0].Name, pairs[0].Value
	if _, err = url.ParseRequestURI(remAisURL); err == nil {
		err = cmn.ValidateRemAlias(alias)
	}
	return alias, remAisURL, err
}

func isJSON(arg string) bool {
	possibleJSON := arg
	if possibleJSON == "" {
		return false
	}
	if possibleJSON[0] == '\'' && cos.IsLastB(possibleJSON, '\'') {
		possibleJSON = possibleJSON[1 : len(possibleJSON)-1]
	}
	if len(possibleJSON) >= 2 {
		return possibleJSON[0] == '{' && possibleJSON[len(possibleJSON)-1] == '}'
	}
	return false
}

func parseBucketACL(value string) (access apc.AccessAttrs, err error) {
	for _, perm := range splitList(value) {
		var acc apc.AccessAttrs
		if val, errNum := parseHexOrUint(perm); errNum == nil {
			acc = apc.AccessAttrs(val)
		} else if acc, err = apc.StrToAccess(perm); err != nil {
			return access, err
		}
		access |= acc
	}
	return access, nil
}

func parseFeatureFlags(value string) (res feat.Flags, err error) {
	for _, val := range splitList(value) {
		var f feat.Flags
		if num, errNum := parseHexOrUint(val); errNum == nil {
			f = feat.Flags(num)
		} else if f, err = feat.CSV2Feat(val); err != nil {
			return res, err
		}
		res = res.Set(f)
	}
	return res, nil
}

// return settable and read-only bucket property names
// - include backend_bck (expanded by reformatBackendProps)
func bckPropNames() (names, readonly []string) {
	names = make([]string, 0, 64)
	names = append(names, cmn.PropBackendBck)
	err := cmn.IterFields(&cmn.BpropsToSet{}, func(tag string, _ cmn.IterField) (error, bool) {
		names = append(names, tag)
		return nil, false
	})
	debug.AssertNoErr(err)
	err = cmn.IterFields(&cmn.Bprops{}, func(tag string, _ cmn.IterField) (error, bool) {
		if !slices.Contains(names, tag) {
			readonly = append(readonly, tag)
		}
		return nil, false
	})
	debug.AssertNoErr(err)
	return names, readonly
}

// parse bucket properties and convert access and feature lists to their numeric representation
// TODO: support `allow` and `deny` verbs/operations on existing access permissions
func makeBckPropPairs(args []string) (cos.StrKVs, error) {
	names, readonly := bckPropNames()
	opts := &nvOpts{
		listValue: bucketListValue,
		names:     slices.Concat(names, readonly),
		validateName: func(name string) (string, error) {
			name = strings.ToLower(name) // same as cmn.NewBpropsToSet
			if slices.Contains(names, name) {
				return name, nil
			}
			if slices.Contains(readonly, name) {
				return name, fmt.Errorf("property %q is readonly", name)
			}
			return name, fmt.Errorf("unknown property %q", name)
		},
	}
	pairs, err := parseNVPairs(args, opts)
	if err != nil {
		if nvErr, ok := err.(*errInvalidNVpair); ok {
			name := strings.ToLower(nvErr.notpair)
			switch {
			case nvErr.noName:
				return nil, fmt.Errorf("missing property name in %q", nvErr.notpair)
			case slices.Contains(readonly, name):
				return nil, fmt.Errorf("property %q is readonly", name)
			case !slices.Contains(names, name):
				return nil, fmt.Errorf("invalid property %q", name)
			default:
				return nil, fmt.Errorf("missing property %q value", name)
			}
		}
		return nil, err
	}
	nvs := make(cos.StrKVs, len(pairs))
	for _, pair := range pairs {
		switch pair.Name {
		case cmn.PropBucketAccessAttrs:
			access, err := parseBucketACL(pair.Value)
			if err != nil {
				return nil, err
			}
			pair.Value = access.String()
		case feat.PropName:
			features, err := parseFeatureFlags(pair.Value)
			if err != nil {
				return nil, err
			}
			pair.Value = features.String()
		}
		nvs[pair.Name] = pair.Value
	}
	return nvs, nil
}

func bucketsFromArgsOrEnv(c *cli.Context) ([]cmn.Bck, error) {
	uris := c.Args()
	bcks := make([]cmn.Bck, 0, len(uris))

	for _, bckURI := range uris {
		bck, err := parseBckURI(c, bckURI, false)
		if err != nil {
			return nil, err
		}
		if bckURI != "" {
			bcks = append(bcks, bck)
		}
	}

	if len(bcks) != 0 {
		return bcks, nil
	}

	return nil, missingArgumentsError(c, "bucket")
}

// NOTE:
// 1. By default, AIStore adds remote buckets to the cluster metadata on the fly.
// Remote bucket that was never accessed before just "shows up" when user performs
// HEAD, PUT, GET, SET-PROPS, and a variety of other operations.
// 2. This is done only once (and after confirming the bucket's existence and accessibility)
// and doesn't require any action from the user.
// However, when we explicitly do not want this (addition to BMD) to be happening,
// we override this behavior with `dontAddBckMD` parameter in the api.HeadBucket() call.
//
// 3. On the client side, we currently resort to an intuitive convention
// that all non-modifying operations (LIST, GET, HEAD) utilize `dontAddBckMD = true`.
func headBucket(bck cmn.Bck, dontAddBckMD bool) (p *cmn.Bprops, err error) {
	if p, err = api.HeadBucket(apiBP, bck, dontAddBckMD); err == nil {
		return
	}
	if herr, ok := err.(*cmn.ErrHTTP); ok {
		if isUnreachableHerr(herr) {
			return nil, herr // keep the type (see formatErr)
		}
		switch {
		case cliConfVerbose():
			herr.Message = herr.StringEx()
			err = errors.New(herr.Message)
		case herr.Status == http.StatusNotFound:
			err = &errDoesNotExist{what: "bucket", name: bck.Cname("")}
		case herr.Message != "":
			err = errors.New(herr.Message)
		default:
			err = fmt.Errorf("failed to HEAD bucket %q: %s", bck.String(), herr.Message)
		}
	} else {
		err = fmt.Errorf("failed to HEAD bucket %q: %w", bck.String(), err)
	}
	return
}

func shouldHeadRemote(c *cli.Context) bool {
	return !flagIsSet(c, dontHeadRemoteFlag)
}

// Prints multiple lines of fmtStr to writer w.
// For line number i, fmtStr is formatted with values of args at index i
// - if maxLines >= 0 prints at most maxLines
// - otherwise, prints everything until the end of one of the args
func limitedLineWriter(w io.Writer, maxLines int, fmtStr string, args ...[]string) {
	objs := make([]any, 0, len(args))
	if fmtStr == "" || !cos.IsLastB(fmtStr, '\n') {
		fmtStr += "\n"
	}

	if maxLines < 0 {
		maxLines = math.MaxInt64
	}
	minLen := math.MaxInt64
	for _, a := range args {
		minLen = min(minLen, len(a))
	}

	// Handle empty arguments
	if minLen == 0 {
		return
	}

	i := 0
	for {
		for _, a := range args {
			objs = append(objs, a[i])
		}
		fmt.Fprintf(w, fmtStr, objs...)
		i++

		for _, a := range args {
			if len(a) <= i {
				return
			}
		}
		if i >= maxLines {
			fmt.Fprintf(w, "(and %d more)\n", minLen-i)
			return
		}
		objs = objs[:0]
	}
}

func bckPropList(props *cmn.Bprops, verbose bool) (propList nvpairList) {
	if !verbose { // i.e., compact
		propList = nvpairList{
			{"created", fmtBucketCreatedTime(props.Created)},
			{"provider", props.Provider},
			{"access", props.Access.Describe(true /*incl. all*/)},
			{"checksum", props.Cksum.String()},
			{"mirror", props.Mirror.String()},
			{"ec", props.EC.String()},
			{"chunks", props.Chunks.String()},
			{"lru", props.LRU.String()},
			{"versioning", props.Versioning.String()},
		}
	} else {
		err := cmn.IterFields(props, func(tag string, field cmn.IterField) (error, bool) {
			var value string
			switch tag {
			case cmn.PropBucketCreated:
				value = fmtBucketCreatedTime(props.Created)
			case cmn.PropBucketAccessAttrs:
				value = props.Access.Describe(true /*incl. all*/)
			case "chunks.objsize_limit": // TODO -- FIXME: export the two constants
				v := field.Value()
				value = _toStr(v)
				if props.Chunks.ObjSizeLimit == 0 {
					value += " (auto-chunking disabled)"
				}
			default:
				v := field.Value()
				value = _toStr(v)
			}
			propList = append(propList, nvpair{Name: tag, Value: value})
			return nil, false
		})
		debug.AssertNoErr(err)
	}

	// see also: listBucketsSummHdr & listBucketsSummNoHdr
	if props.BID == 0 {
		propList = append(propList, nvpair{Name: "present", Value: "no"})
	} else {
		propList = append(propList, nvpair{Name: "present", Value: "yes"})
	}

	sort.Slice(propList, func(i, j int) bool {
		return propList[i].Name < propList[j].Name
	})
	return propList
}

func fmtBucketCreatedTime(created int64) string {
	if created == 0 {
		return teb.NotSetVal
	}
	return time.Unix(0, created).Format(time.RFC3339)
}

// compare with teb.isUnsetTime() and fmtBucketCreatedTime() above
func isUnsetTime(c *cli.Context, ts string) bool {
	t, err := time.Parse(time.RFC822, ts)
	if err != nil {
		actionWarnf(c, "failed to parse %q using RFC822", ts)
		return false
	}
	if t.IsZero() {
		return true
	}
	tss := t.String()
	return strings.HasPrefix(tss, "1969") || strings.HasPrefix(tss, "1970")
}

func readValue(c *cli.Context, prompt string) string {
	fmt.Fprint(c.App.Writer, prompt+": ")
	reader := bufio.NewReader(os.Stdin)
	line, err := reader.ReadString('\n')
	if err != nil {
		return ""
	}
	return strings.TrimSuffix(line, "\n")
}

func showWarnings(c *cli.Context, warnings []string) {
	for _, w := range warnings {
		actionWarn(c, w)
	}
}

func confirm(c *cli.Context, prompt string, warnings ...string) bool {
	showWarnings(c, warnings)
	inputPrompt := prompt + " [Y/N]"

	for {
		userInput := readValue(c, inputPrompt)
		if ok, err := cos.ParseBool(strings.ToLower(userInput)); err == nil {
			if !ok {
				fmt.Println("Operation canceled.")
			}
			return ok
		}
		fmt.Fprintln(c.App.ErrWriter, "Invalid input! Choose 'Y' for 'Yes' or 'N' for 'No'")
	}
}

func confirmWithPhrase(c *cli.Context, phrase string, warnings ...string) bool {
	showWarnings(c, warnings)
	inputPrompt := fmt.Sprintf("Type '%s' to confirm (or 'N' to cancel)", phrase)

	for {
		userInput := strings.TrimSpace(readValue(c, inputPrompt))
		if userInput == phrase {
			return true
		}
		if ok, err := cos.ParseBool(strings.ToLower(userInput)); err == nil && !ok {
			fmt.Println("Operation canceled.")
			return false
		}
		fmt.Fprintf(c.App.ErrWriter, "Invalid input! Type '%s' to confirm or 'N' to cancel\n", phrase)
	}
}

// (not to confuse with bck.IsEmpty())
func isBucketEmpty(bck cmn.Bck, cached bool) (bool, error) {
	msg := &apc.LsoMsg{}
	if cached {
		msg.SetFlag(apc.LsCached)
	}
	msg.SetFlag(apc.LsNameOnly)
	lst, err := lsoPage(bck, msg, api.ListArgs{})
	if err != nil {
		return false, V(err)
	}
	return len(lst.Entries) == 0, nil
}

func ensureRemoteProvider(bck cmn.Bck) error {
	if !apc.IsProvider(bck.Provider) {
		return fmt.Errorf("invalid bucket %q: missing backend provider", bck.String())
	}
	if bck.IsRemote() {
		return nil
	}
	if bck.Props == nil {
		// double-take: ais:// bucket with remote backend?
		p, err := headBucket(bck, true)
		if err != nil {
			return err
		}
		bck.Props = p
		if bck.IsRemote() {
			return nil // yes it is
		}
	}
	return fmt.Errorf("invalid bucket %q: expecting remote backend", bck.String())
}

// see also authNConfPairs
func flattenJSON(jstruct any, section string) (flat nvpairList) {
	flat = make(nvpairList, 0, 40)
	opts := cmn.IterOpts{OnlyRead: true}
	cmn.IterFields(jstruct, func(tag string, field cmn.IterField) (error, bool) {
		if section == "" || strings.HasPrefix(tag, section) {
			v := _toStr(field.Value())
			flat = append(flat, nvpair{tag, v})
		}
		return nil, false
	}, opts)
	return flat
}

func flattenBackends(backends []string) (flat nvpairList) {
	for _, b := range backends {
		nv := nvpair{Name: b}
		switch b {
		case apc.AWS:
			nv.Value = "Amazon S3"
		case apc.GCP:
			nv.Value = "Google Cloud Storage"
		case apc.Azure:
			nv.Value = "Azure Blob Storage"
		case apc.OCI:
			nv.Value = "Oracle Cloud Infrastructure (OCI) Object Storage"
		}
		flat = append(flat, nv)
	}
	return flat
}

// remove secrets, if any
func _toStr(v any) (s string) {
	m, ok := v.(map[string]any)
	if !ok {
		// handle string pointers
		if strPtr, ok := v.(*string); ok {
			if strPtr == nil {
				return ""
			}
			val := *strPtr
			return val
		}
		// feature flags: custom formatting
		if f, ok := v.(feat.Flags); ok {
			if f == 0 {
				v = apc.ResetToken
			} else {
				v = strings.Join(f.Names(), "\n\t ")
			}
		}
		return fmt.Sprintf("%v", v)
	}
	// prune
	for k, vv := range m {
		if strings.Contains(strings.ToLower(k), "secret") {
			delete(m, k)
			continue
		}
		if mm, ok := vv.(map[string]any); ok {
			for kk := range mm {
				if strings.Contains(strings.ToLower(kk), "secret") {
					delete(mm, kk)
				}
			}
		}
	}
	return fmt.Sprintf("%v", m) // for custom formatting, see e.g. AliasConfig.String()
}

func diffConfigs(actual, original nvpairList) []propDiff {
	diff := make([]propDiff, 0, len(actual))
	for _, a := range actual {
		item := propDiff{Name: a.Name, Current: a.Value, Old: "N/A"}
		for _, o := range original {
			if o.Name != a.Name {
				continue
			}
			if o.Value == a.Value {
				item.Old = teb.NotSetVal
			} else {
				item.Old = o.Value
			}
			break
		}
		diff = append(diff, item)
	}
	sort.Slice(diff, func(i, j int) bool {
		return diff[i].Name < diff[j].Name
	})
	return diff
}

// section == "": lists root-level sections
// section != "":
// - if found: list immediate children under the requested prefix when possible
// - otherwise, print "not found" and a scoped list of available sections
func showSectionNotFoundError(c *cli.Context, section string, config any, helpCmd string) {
	var (
		available []string
		label     string
	)

	if section == "" {
		available = _extractRootSections(config)
		label = "Available sections"
	} else {
		available = _extractChildSections(config, section)
		if len(available) == 0 {
			// Fallback: root-level (better than nothing)
			available = _extractRootSections(config)
			label = "Available sections"
		} else {
			label = "Available subsections"
		}
	}

	actionWarnf(c, "config section %q not found. %s: %s", section, label, strings.Join(available, ", "))

	if helpCmd != "" {
		actionNote(c, helpCmd)
	}
}

// _extractRootSections returns the unique top-level sections (first tag component).
func _extractRootSections(config any) []string {
	seen := make(map[string]bool, 32)
	opts := cmn.IterOpts{VisitAll: true, IncludeOmitEmpty: true, OnlyRead: true}

	_ = cmn.IterFields(config, func(tag string, _ cmn.IterField) (error, bool) {
		root := strings.Split(tag, ".")[0]
		if root != "" {
			seen[root] = true
		}
		return nil, false
	}, opts)

	out := make([]string, 0, len(seen))
	for k := range seen {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// _extractChildSections returns immediate children under the requested prefix
// e.g.:
// - prefix "extra"     => ["extra.aws", "extra.gcp"]
// - prefix "extra.gcp" => ["extra.gcp.application_creds"]
func _extractChildSections(config any, prefix string) []string {
	seen := make(map[string]bool, 32)
	opts := cmn.IterOpts{VisitAll: true, IncludeOmitEmpty: true, OnlyRead: true}

	pfx := prefix
	if !strings.HasSuffix(pfx, ".") {
		pfx += "."
	}

	_ = cmn.IterFields(config, func(tag string, _ cmn.IterField) (error, bool) {
		if !strings.HasPrefix(tag, pfx) {
			return nil, false
		}
		rest := strings.TrimPrefix(tag, pfx)
		if rest == "" {
			return nil, false
		}
		child := strings.Split(rest, ".")[0]
		if child == "" {
			return nil, false
		}
		seen[prefix+"."+child] = true
		return nil, false
	}, opts)

	out := make([]string, 0, len(seen))
	for k := range seen {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// marshal and print JSON for the given config section
// return:
// - true if the section was found and printed
// - false otherwise
func printSectionJSON(c *cli.Context, in any, section string) bool {
	if section == "" {
		data, err := jsonMarshalIndent(in)
		if err != nil {
			actionWarnf(c, "failed to marshal config: %v", err)
			return false
		}
		fmt.Fprintln(c.App.Writer, string(data))
		return true
	}

	// consider the section "found" if:
	// - exact tag exists (container or leaf), OR
	// - there is at least one leaf under it.
	var (
		foundExact bool
		foundLeaf  bool
		rootObj    = map[string]any{} // content under "section"
	)

	pfx := section
	if !strings.HasSuffix(pfx, ".") {
		pfx += "."
	}

	opts := cmn.IterOpts{VisitAll: true, IncludeOmitEmpty: true, OnlyRead: true}
	_ = cmn.IterFields(in, func(tag string, field cmn.IterField) (error, bool) {
		if tag == section {
			foundExact = true
			return nil, false
		}
		if !strings.HasPrefix(tag, pfx) {
			return nil, false
		}

		rest := strings.TrimPrefix(tag, pfx)
		if rest == "" {
			return nil, false
		}

		// build nested object for any depth under section
		parts := strings.Split(rest, ".")
		m := rootObj
		for i := range len(parts) - 1 {
			k := parts[i]
			nxt, ok := m[k].(map[string]any)
			if !ok {
				nxt = map[string]any{}
				m[k] = nxt
			}
			m = nxt
		}

		val := field.Value()
		if s, ok := val.(string); ok && s == "" {
			val = teb.NotSetVal
		} else if val == nil {
			val = teb.NotSetVal
		}
		m[parts[len(parts)-1]] = val
		foundLeaf = true
		return nil, false
	}, opts)

	if !foundExact && !foundLeaf {
		return false
	}

	// wrap as nested JSON
	out := _wrapNestedJSON(section, rootObj)
	data, err := jsonMarshalIndent(out)
	if err != nil {
		actionWarnf(c, "failed to marshal section %q: %v", section, err)
		return false
	}
	fmt.Fprintln(c.App.Writer, string(data))
	return true
}

func _wrapNestedJSON(path string, v any) any {
	parts := strings.Split(path, ".")
	m := v
	for _, part := range slices.Backward(parts) {
		m = map[string]any{part: m}
	}
	return m
}

// First, request cluster's config from the primary node that contains
// default Cksum type. Second, generate default list of properties.
func defaultBckProps(bck cmn.Bck) (*cmn.Bprops, error) {
	cfg, err := api.GetClusterConfig(apiBP)
	if err != nil {
		return nil, V(err)
	}
	props := bck.DefaultProps(cfg)
	return props, nil
}

// see also flattenJSON
func authNConfPairs(conf *authn.Config, prefix string) (nvpairList, error) {
	flat := make(nvpairList, 0, 8)
	opts := cmn.IterOpts{OnlyRead: true}
	err := cmn.IterFields(conf, func(tag string, field cmn.IterField) (error, bool) {
		if prefix != "" && !strings.HasPrefix(tag, prefix) {
			return nil, false
		}
		v := _toStr(field.Value())
		// Format PEM keys with newline before content for better display
		if v != "" && strings.Contains(v, pemKeyIndicator) {
			v = "\n" + v
		}
		flat = append(flat, nvpair{Name: tag, Value: v})
		return nil, false
	}, opts)
	sort.Slice(flat, func(i, j int) bool {
		return flat[i].Name < flat[j].Name
	})
	return flat, err
}

func configPropList(scopes ...string) []string {
	scope := apc.Cluster
	if len(scopes) > 0 {
		scope = scopes[0]
	}
	propList := make([]string, 0, 48)
	opts := cmn.IterOpts{Allowed: scope, OnlyRead: true}
	err := cmn.IterFields(cmn.Config{}, func(tag string, _ cmn.IterField) (err error, b bool) {
		propList = append(propList, tag)
		return
	}, opts)
	debug.AssertNoErr(err)
	return propList
}

func parseHexOrUint(s string) (uint64, error) {
	const hexPrefix = "0x"
	if strings.HasPrefix(s, hexPrefix) {
		return strconv.ParseUint(s[len(hexPrefix):], 16, 64)
	}
	return strconv.ParseUint(s, 10, 64)
}

// loosely, wildcard or range
func isPattern(ptrn string) bool {
	return strings.Contains(ptrn, "*") || strings.Contains(ptrn, "?") || strings.Contains(ptrn, "\\") ||
		(strings.Contains(ptrn, "{") && strings.Contains(ptrn, "}"))
}

// NOTE: as provider, AIS can be (local cluster | remote cluster) -
// return only the former and handle remote case separately
func selectProvidersExclRais(bcks cmn.Bcks) (sorted []string) {
	sorted = make([]string, 0, len(apc.Providers))
	for p := range apc.Providers {
		for _, bck := range bcks {
			if bck.Provider != p {
				continue
			}
			if bck.IsAIS() {
				sorted = append(sorted, p)
			} else if p != apc.AIS {
				sorted = append(sorted, p)
			}
			break
		}
	}
	sort.Strings(sorted)
	return
}

// see related: `verboseWarnings()`

func _fprintlnf(w io.Writer, prefix, format string, a ...any) {
	fmt.Fprintf(w, prefix+format+"\n", a...)
}

func actionDone(c *cli.Context, msg string) { fmt.Fprintln(c.App.Writer, msg) }

func actionDonef(c *cli.Context, format string, a ...any) {
	_fprintlnf(c.App.Writer, "", format, a...)
}

func actionWarn(c *cli.Context, msg string) { fmt.Fprintln(c.App.ErrWriter, fcyan("Warning: ")+msg) }

func actionWarnf(c *cli.Context, format string, a ...any) {
	_fprintlnf(c.App.ErrWriter, fcyan("Warning: "), format, a...)
}

func actionNote(c *cli.Context, msg string) { fmt.Fprintln(c.App.ErrWriter, fblue("Note: ")+msg) }

func actionCptn(c *cli.Context, prefix string, msgs ...any) {
	if prefix == "" {
		msgs[0] = fcyan(msgs[0])
		fmt.Fprintln(c.App.Writer, msgs...)
	} else {
		out := make([]any, len(msgs)+1)
		out[0] = fcyan(prefix)
		copy(out[1:], msgs)
		fmt.Fprintln(c.App.Writer, out...)
	}
}

func dryRunHeader() string {
	return fcyan("[DRY RUN]")
}

func dryRunCptn(c *cli.Context) {
	fmt.Fprintln(c.App.Writer, dryRunHeader()+" with no modifications to the cluster")
}

//////////////////////////
// HuggingFace wrappers //
//////////////////////////

// hasHuggingFaceRepoFlags checks if HF model or dataset flags are set
func hasHuggingFaceRepoFlags(c *cli.Context) bool {
	hasModel := flagIsSet(c, hfModelFlag)
	hasDataset := flagIsSet(c, hfDatasetFlag)
	return hf.HasHuggingFaceRepoFlags(hasModel, hasDataset)
}

// buildHuggingFaceURL extracts CLI flags and calls HF package
func buildHuggingFaceURL(c *cli.Context) (string, error) {
	model := parseStrFlag(c, hfModelFlag)
	dataset := parseStrFlag(c, hfDatasetFlag)
	file := parseStrFlag(c, hfFileFlag)
	revision := parseStrFlag(c, hfRevisionFlag)
	return hf.BuildHuggingFaceURL(model, dataset, file, revision)
}

//////////////
// dlSource //
//////////////

func parseDlSource(c *cli.Context, rawURL string) (dlSource, error) {
	var source dlSource
	var err error
	var needHFAuth bool // Check if HuggingFace auth should be added (if available)

	switch {
	case c != nil && hasHuggingFaceRepoFlags(c):
		// Case 1: Using HF convenience flags (--hf-model or --hf-dataset)
		// Example: ais download --hf-model bert-base-uncased --hf-file pytorch_model.bin ais://nnn

		if hf.IsHuggingFaceURL(rawURL) {
			return dlSource{}, fmt.Errorf("cannot use %s or %s flags with direct HuggingFace URL; use flags OR direct URL, not both",
				qflprn(hfModelFlag), qflprn(hfDatasetFlag))
		}

		hfURL, err := buildHuggingFaceURL(c)
		if err != nil {
			return dlSource{}, err
		}
		source, err = parseURLToSource(hfURL)
		if err != nil {
			return dlSource{}, err
		}
		needHFAuth = true

	default:
		// Direct URL case
		source, err = parseURLToSource(rawURL)
		if err != nil {
			return dlSource{}, err
		}
		needHFAuth = hf.IsHuggingFaceURL(rawURL) // Only HF-related if direct URL is HF
	}

	// Add HuggingFace auth header if this is HF-related AND auth is available
	if needHFAuth {
		if token := parseStrFlag(c, hfAuthFlag); token != "" {
			source.headers = http.Header{apc.HdrAuthorization: []string{apc.AuthenticationTypeBearer + " " + token}}
		}
	}

	return source, nil
}

// parseURLToSource handles the actual URL parsing logic
func parseURLToSource(rawURL string) (dlSource, error) {
	// Check for HuggingFace full repository download marker
	if strings.HasPrefix(rawURL, hf.HfFullRepoMarker) {
		// HuggingFace dataset download - pass marker to job handler
		return dlSource{link: rawURL}, nil
	}

	u, err := url.Parse(rawURL)
	if err != nil {
		return dlSource{}, err
	}

	var (
		cloudSource dlSourceBackend
		scheme      = u.Scheme
		host        = u.Host
		fullPath    = u.Path
	)

	// If `rawURL` is using `gs` or `s3` scheme ({gs/s3}://<bucket>/...)
	// then <bucket> is considered a `Host` by `url.Parse`.
	switch u.Scheme {
	case apc.GSScheme, apc.GCP:
		cloudSource = dlSourceBackend{
			bck:    cmn.Bck{Name: host, Provider: apc.GCP},
			prefix: strings.TrimPrefix(fullPath, "/"),
		}

		scheme = apc.DefaultScheme
		host = gsHost
		fullPath = path.Join(u.Host, fullPath)
	case apc.S3Scheme, apc.AWS:
		cloudSource = dlSourceBackend{
			bck:    cmn.Bck{Name: host, Provider: apc.AWS},
			prefix: strings.TrimPrefix(fullPath, "/"),
		}

		scheme = "http"
		host = s3Host
		fullPath = path.Join(u.Host, fullPath)
	case apc.AZScheme, apc.Azure:
		// NOTE: We don't set the link here because there is no way to translate
		//  `az://bucket/object` into Azure link without account name.
		return dlSource{
			link: "",
			backend: dlSourceBackend{
				bck:    cmn.Bck{Name: host, Provider: apc.Azure},
				prefix: strings.TrimPrefix(fullPath, "/"),
			},
		}, nil
	case apc.OCIScheme, apc.OCI:
		cloudSource = dlSourceBackend{
			bck:    cmn.Bck{Name: host, Provider: apc.OCI},
			prefix: strings.TrimPrefix(fullPath, "/"),
		}
	case apc.AISScheme:
		// TODO:
		// - add support for the remote cluster
		// - must handle https://
		// - default port hardcoded
		scheme = "http"
		if _, _, err := net.SplitHostPort(host); err != nil {
			host = cmn.HostPort(host, "8080")
		}
		fullPath = path.Join(apc.Version, apc.Objects, fullPath)
	case "":
		scheme = apc.DefaultScheme
	case apc.DefaultScheme, "http":
	default:
		return dlSource{}, fmt.Errorf("invalid scheme: %s", scheme)
	}

	normalizedURL := url.URL{
		Scheme:   scheme,
		User:     u.User,
		Host:     host,
		Path:     fullPath,
		RawQuery: u.RawQuery,
		Fragment: u.Fragment,
	}
	link, err := url.QueryUnescape(normalizedURL.String())
	return dlSource{
		link:    link,
		backend: cloudSource,
	}, err
}

//////////////////////
// errInvalidNVpair //
//////////////////////

func (e *errInvalidNVpair) Error() string {
	if e.noName {
		return fmt.Sprintf("missing name in %q", e.notpair)
	}
	if e.missing {
		return fmt.Sprintf("missing %q value", e.notpair)
	}
	return fmt.Sprintf("invalid name=value pair %q", e.notpair)
}

// allow a config lookup only for a sole bare name, without a malformed assignment
func (e *errInvalidNVpair) isLookup(args []string) bool {
	return !e.noName && !e.missing && e.notpair != "" && len(args) == 1 && nvEqual(args[0]) < 0
}

func openFileOrURL(source string) (io.ReadCloser, error) {
	if isWebURL(source) {
		// Download from HTTP URL
		resp, err := http.Get(source) //nolint:noctx // want to use http.NewRequest and default client
		if err != nil {
			return nil, fmt.Errorf("failed to download from %q: %v", source, err)
		}

		if resp.StatusCode != http.StatusOK {
			return nil, fmt.Errorf("HTTP %d error downloading from %q", resp.StatusCode, source)
		}

		return resp.Body, nil
	}

	// Read from local file
	return os.Open(source)
}

func parseETLNames(etlNameOrPipeline string) ([]string, error) {
	etlNames := strings.Split(etlNameOrPipeline, etlPipelineSeparator)

	// Trim whitespace from each ETL name
	for i, name := range etlNames {
		etlNames[i] = strings.TrimSpace(name)
	}

	if len(etlNames) == 0 || (len(etlNames) == 1 && etlNames[0] == "") {
		return nil, errors.New("ETL name cannot be empty")
	}

	return etlNames, nil
}

//
// usage: when AIS returns nanoseconds as base10 string
//

func s2UnixNano(s string) (int64, error) { return strconv.ParseInt(s, 10, 64) }

const fmtWarnEncoded = "name %q appears to be URL-encoded and will be used as %q (to use it literally, specify '%s')"

// only user input may already be encoded
// - resolve it before deriving a destination name or appending local filenames
// - return the original name when there's nothing to decode
func unescapeObjName(c *cli.Context, s string, warned *bool) (name string, encoded bool) {
	if !strings.Contains(s, "%") || flagIsSet(c, literalObjnameFlag) {
		return s, false
	}
	decoded, ok := maybeEncoded(s)
	if !ok {
		return s, false
	}
	if !*warned {
		actionWarnf(c, fmtWarnEncoded, s, decoded, flprn(literalObjnameFlag))
		*warned = true
	}
	return decoded, true
}

// escape a command-line argument for the URL path
// - for names from the filesystem or a listing, use cmn.EscapeObjName directly
func warnEscapeObjName(c *cli.Context, s string, warned *bool) string {
	if !cmn.HasSpecialSymbols(s) {
		return s
	}
	if _, encoded := unescapeObjName(c, s, warned); encoded {
		return s
	}
	return url.PathEscape(s)
}

// return true if the name has at least one %XX and no symbols that must be encoded
// (e.g., "a%2Fb" but not "a%2Fb#c", "100%", or "a b")
func maybeEncoded(s string) (string, bool) {
	decoded, err := url.PathUnescape(s)
	if err != nil || decoded == s {
		return "", false
	}
	for i := range len(s) {
		if s[i] != '%' && s[i] != '+' && cmn.HasSpecialSymbols(s[i:i+1]) {
			return "", false
		}
	}
	return decoded, true
}

//
// tab writer
//

func newTabWriter(c *cli.Context) *tabwriter.Writer {
	tw := &tabwriter.Writer{}
	tw.Init(c.App.Writer, 0, 8, 2, ' ', 0)
	return tw
}
