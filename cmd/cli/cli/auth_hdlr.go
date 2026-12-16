// Package cli provides easy-to-use commands to manage, monitor, and utilize AIS clusters.
// This file handles commands that create entities in the cluster.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package cli

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/NVIDIA/aistore/api"
	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/api/authn"
	"github.com/NVIDIA/aistore/api/env"
	"github.com/NVIDIA/aistore/cmd/cli/config"
	"github.com/NVIDIA/aistore/cmd/cli/teb"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/fname"
	"github.com/NVIDIA/aistore/cmn/jsp"
	"github.com/NVIDIA/aistore/core/meta"

	"github.com/fatih/color"
	jsoniter "github.com/json-iterator/go"
	"github.com/urfave/cli"
	"golang.org/x/term"
)

const (
	flagsAuthUserLogin   = "user_login"
	flagsAuthUserLogout  = "user_logout"
	flagsAuthUserShow    = "user_show"
	flagsAuthRoleAddSet  = "role_add_set"
	flagsAuthRevokeToken = "revoke_token"
	flagsAuthRoleShow    = "role_show"
	flagsAuthConfShow    = "conf_show"
	flagsAuthOIDCShow    = "oidc_show"
)

const authnUnreachable = `AuthN unreachable at %s. You may need to update AIS CLI configuration or environment variable %s`

var (
	authFlags = map[string][]cli.Flag{
		flagsAuthUserLogin:   {tokenFileFlag, passwordFlag, expireFlag, clusterTokenFlag},
		flagsAuthUserLogout:  {tokenFileFlag},
		cmdAuthUser:          {passwordFlag},
		flagsAuthRoleAddSet:  {descRoleFlag, clusterRoleFlag, bucketRoleFlag},
		flagsAuthRevokeToken: {tokenFileFlag, yesFlag},
		flagsAuthUserShow:    {nonverboseFlag, verboseFlag},
		flagsAuthRoleShow:    {nonverboseFlag, verboseFlag, clusterFilterFlag},
		flagsAuthConfShow:    {jsonFlag, noHeaderFlag},
		flagsAuthOIDCShow:    {jsonFlag, noHeaderFlag},
	}

	// define separately to allow for aliasing (see alias_hdlr.go)
	authCmdShow = cli.Command{
		Name:  cmdAuthShow,
		Usage: "Show entity in authn",
		Subcommands: []cli.Command{
			{
				Name:      cmdAuthCluster,
				Usage:     "Show AIS clusters managed by this AuthN instance",
				ArgsUsage: showAuthClusterArgument,
				Action:    wrapAuthN(showAuthClusterHandler),
			},
			{
				Name:         cmdAuthRole,
				Usage:        "Show existing AuthN roles",
				ArgsUsage:    showAuthRoleArgument,
				Flags:        sortFlags(authFlags[flagsAuthRoleShow]),
				Action:       wrapAuthN(showAuthRoleHandler),
				BashComplete: oneRoleCompletions,
			},
			{
				Name:      cmdAuthUser,
				Usage:     "Show user list and details",
				Flags:     sortFlags(authFlags[flagsAuthUserShow]),
				ArgsUsage: showAuthUserListArgument,
				Action:    wrapAuthN(showAuthUserHandler),
			},
			{
				Name:   cmdAuthConfig,
				Usage:  "Show AuthN server configuration",
				Flags:  sortFlags(authFlags[flagsAuthConfShow]),
				Action: wrapAuthN(showAuthConfigHandler),
			},
			{
				Name:   cmdAuthOIDC,
				Usage:  "Show AuthN OIDC configuration",
				Flags:  sortFlags(authFlags[flagsAuthOIDCShow]),
				Action: wrapAuthN(showAuthOIDCHandler),
			},
			{
				Name:   cmdAuthJWKS,
				Usage:  "Show AuthN public JWKS",
				Action: wrapAuthN(showAuthJWKSHandler),
			},
			{
				Name:   cmdAuthPubKey,
				Usage:  "Show AuthN public key (asymmetric signing, e.g. RSA)",
				Action: wrapAuthN(showAuthPubKeyHandler),
			},
		},
	}

	authCmd = cli.Command{
		Name:  commandAuth,
		Usage: "Add/remove/show users, manage user roles, manage access to AIS clusters",
		Subcommands: []cli.Command{
			// show
			authCmdShow,
			// add
			{
				Name:  cmdAuthAdd,
				Usage: "Add AuthN entity: user, role, AIS cluster",
				Subcommands: []cli.Command{
					{
						Name:         cmdAuthUser,
						Usage:        "Add a new user",
						ArgsUsage:    addAuthUserArgument,
						Flags:        sortFlags(authFlags[cmdAuthUser]),
						Action:       wrapAuthN(addAuthUserHandler),
						BashComplete: oneRoleCompletions,
					},
					{
						Name:      cmdAuthCluster,
						Usage:     "Add AIS cluster (to authenticate access to buckets and to the cluster)",
						ArgsUsage: addAuthClusterArgument,
						Action:    wrapAuthN(addAuthClusterHandler),
					},
					{
						Name:         cmdAuthRole,
						Usage:        "Create a new role",
						ArgsUsage:    addSetAuthRoleArgument,
						Flags:        sortFlags(authFlags[flagsAuthRoleAddSet]),
						Action:       wrapAuthN(addAuthRoleHandler),
						BashComplete: addRoleCompletions,
					},
				},
			},
			// rm
			{
				Name:  cmdAuthRemove,
				Usage: "Remove an entity from AuthN",
				Subcommands: []cli.Command{
					{
						Name:         cmdAuthUser,
						Usage:        "Remove an existing user",
						ArgsUsage:    deleteAuthUserArgument,
						Action:       wrapAuthN(deleteUserHandler),
						BashComplete: oneUserCompletions,
					},
					{
						Name:         cmdAuthCluster,
						Usage:        "Remove AIS cluster",
						ArgsUsage:    deleteAuthClusterArgument,
						Action:       wrapAuthN(deleteAuthClusterHandler),
						BashComplete: oneClusterCompletions,
					},
					{
						Name:         cmdAuthRole,
						Usage:        "Remove an existing role",
						ArgsUsage:    deleteAuthRoleArgument,
						Action:       wrapAuthN(deleteRoleHandler),
						BashComplete: oneRoleCompletions,
					},
					{
						Name:  cmdAuthToken,
						Usage: "Revoke AuthN token",
						Description: "Revoke the given TOKEN. If no TOKEN is provided, revoke the token from --file, " +
							"$AIS_AUTHN_TOKEN_FILE, or the default token file (~/.config/ais/cli/auth.token), in that order.",
						Flags:     sortFlags(authFlags[flagsAuthRevokeToken]),
						ArgsUsage: deleteAuthTokenArgument,
						Action:    wrapAuthN(revokeTokenHandler),
					},
				},
			},
			// set
			{
				Name:  cmdAuthSet,
				Usage: "Update AuthN configuration and its entities: users, roles, and AIS clusters",
				Subcommands: []cli.Command{
					{
						Name:         cmdAuthConfig,
						Usage:        "Update AuthN server configuration",
						Action:       wrapAuthN(setAuthConfigHandler),
						BashComplete: suggestUpdatableAuthNConfig,
					},
					{
						Name:         cmdAuthCluster,
						Usage:        "Update AIS cluster configuration (the cluster must be previously added to AuthN)",
						ArgsUsage:    addAuthClusterArgument,
						Action:       wrapAuthN(updateAuthClusterHandler),
						BashComplete: oneClusterCompletions,
					},
					{
						Name:         cmdAuthUser,
						Usage:        "Update an existing user",
						ArgsUsage:    addAuthUserArgument,
						Flags:        sortFlags(authFlags[cmdAuthUser]),
						Action:       wrapAuthN(updateAuthUserHandler),
						BashComplete: oneUserCompletionsWithRoles,
					},
					{
						Name:         cmdAuthRole,
						Usage:        "Update an existing role for all users that have it",
						ArgsUsage:    addSetAuthRoleArgument,
						Flags:        sortFlags(authFlags[flagsAuthRoleAddSet]),
						Action:       wrapAuthN(updateAuthRoleHandler),
						BashComplete: setRoleCompletions,
					},
				},
			},
			// login, logout
			{
				Name:      cmdAuthLogin,
				Usage:     "Log in with existing user ID and password",
				Flags:     sortFlags(authFlags[flagsAuthUserLogin]),
				ArgsUsage: userLoginArgument,
				Action:    wrapAuthN(loginUserHandler),
			},
			{
				Name:   cmdAuthLogout,
				Usage:  "Log out",
				Flags:  sortFlags(authFlags[flagsAuthUserLogout]),
				Action: wrapAuthN(logoutUserHandler),
			},
			{
				Name:   cmdAuthWhoami,
				Usage:  "Show current identity, role assignments, and token-derived access (warns if ACLs are stale)",
				Action: wrapWhoami(whoamiHandler),
			},
			{
				Name:   cmdAuthRotateKey,
				Usage:  "Rotate AuthN signing key (asymmetric keys, e.g. RSA; requires admin permissions)",
				Action: wrapAuthN(rotateKeyHandler),
			},
		},
	}
)

// Use the function to wrap every AuthN handler that does API calls.
// The function verifies that AuthN is up and running before doing the API call
// and augments API errors if needed.
func wrapAuthN(f cli.ActionFunc) cli.ActionFunc {
	return func(c *cli.Context) error {
		if authParams.Client == nil {
			return errors.New(env.AisAuthURL + " is not set")
		}
		err := f(c)
		if err != nil {
			if msg, unreachable := isUnreachableError(err); unreachable {
				err = fmt.Errorf(authnUnreachable, authParams.URL+" (detailed error: "+msg+")",
					env.AisAuthURL)
			}
		}
		return err
	}
}

// wrapWhoami checks for a local token first so `ais auth whoami` reports
// "not logged in" even when AuthN is not configured. Requests with a token
// continue through the standard AuthN checks.
func wrapWhoami(f cli.ActionFunc) cli.ActionFunc {
	return func(c *cli.Context) error {
		if loggedUserToken == "" {
			return errWhoamiNotLoggedIn
		}
		return wrapAuthN(f)(c)
	}
}

var errWhoamiNotLoggedIn = errors.New("not logged in (run `ais auth login` or set AIS_AUTHN_TOKEN / AIS_AUTHN_TOKEN_FILE)")

// whoamiClaims holds JWT claims needed to display the current session (doesn't verify signature).
type whoamiClaims struct {
	Subject     string
	Admin       bool
	Issuer      string
	Expires     time.Time
	ClusterACLs []*authn.CluACL
	BucketACLs  []*authn.BckACL
}

// parseWhoamiClaims decodes relevant whoami token fields without verifying the signature.
func parseWhoamiClaims(token string) (*whoamiClaims, error) {
	if token == "" {
		return nil, authn.ErrNoToken
	}
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		return nil, authn.ErrInvalidToken
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return nil, authn.ErrInvalidToken
	}
	var raw struct {
		Sub      string          `json:"sub"`
		Iss      string          `json:"iss"`
		Admin    bool            `json:"admin"`
		Exp      float64         `json:"exp"`
		Clusters []*authn.CluACL `json:"clusters"`
		Buckets  []*authn.BckACL `json:"buckets"`
	}
	if err := json.Unmarshal(payload, &raw); err != nil {
		return nil, authn.ErrInvalidToken
	}
	if raw.Sub == "" {
		return nil, authn.ErrNoSubject
	}
	var expires time.Time
	if raw.Exp > 0 {
		expires = time.Unix(int64(raw.Exp), 0).UTC()
	}
	return &whoamiClaims{
		Subject:     raw.Sub,
		Admin:       raw.Admin,
		Issuer:      raw.Iss,
		Expires:     expires,
		ClusterACLs: raw.Clusters,
		BucketACLs:  raw.Buckets,
	}, nil
}

func readMasked(c *cli.Context, prompt string) string {
	fmt.Fprint(c.App.Writer, prompt+": ")
	bytePass, err := term.ReadPassword(0)
	if err != nil {
		return ""
	}
	return strings.TrimSuffix(string(bytePass), "\n")
}

func cliAuthnURL(cfg *config.Config) string {
	return cos.Right(cfg.Auth.URL, os.Getenv(env.AisAuthURL))
}

func lookupClusterID(cluID string) (string, error) {
	cluList, err := authn.GetRegisteredClusters(authParams, authn.CluACL{})
	if err != nil {
		return "", err
	}
	for _, clu := range cluList {
		if clu.ID == cluID {
			return cluID, nil
		}
		if clu.Alias == cluID {
			return clu.ID, nil
		}
	}
	return "", fmt.Errorf("cluster %q not found", cluID)
}

func filterRolesByCluster(roles []*authn.Role, clusters []string) ([]*authn.Role, error) {
	cluIDs := clusters[:0]
	for _, clu := range clusters {
		// Empty ID is a special case: the role is applied to all clusters.
		if clu == "" {
			cluIDs = append(cluIDs, clu)
			continue
		}
		cluID, err := lookupClusterID(clu)
		if err != nil {
			return nil, err
		}
		cluIDs = append(cluIDs, cluID)
	}
	filtered := roles[:0]
	for _, role := range roles {
		for _, clu := range role.ClusterACLs {
			if slices.Contains(cluIDs, clu.ID) {
				filtered = append(filtered, role)
				break
			}
		}
		for _, bck := range role.BucketACLs {
			if slices.Contains(cluIDs, bck.Bck.Ns.UUID) {
				filtered = append(filtered, role)
				break
			}
		}
	}
	return filtered, nil
}

func cliAuthnUserName(c *cli.Context) string {
	name := c.Args().Get(0)
	if name == "" {
		name = readValue(c, "User login")
	}
	return name
}

func cliAuthnUserPassword(c *cli.Context, omitEmpty bool) string {
	pass := parseStrFlag(c, passwordFlag)
	if pass == "" && !omitEmpty {
		pass = readMasked(c, "User password")
	}
	return pass
}

func updateAuthUserHandler(c *cli.Context) error {
	user, err := userFromArgsOrStdin(c, true)
	if err != nil {
		return err
	}
	return authn.UpdateUser(authParams, user)
}

func addAuthUserHandler(c *cli.Context) error {
	user, err := userFromArgsOrStdin(c, false)
	if err != nil {
		return err
	}
	existingUsers, err := authn.GetAllUsers(authParams)
	if err != nil {
		return err
	}
	for _, u := range existingUsers {
		if u.ID == user.ID {
			return fmt.Errorf("user %q already exists", u.ID)
		}
	}
	fmt.Fprintln(c.App.Writer)
	return authn.AddUser(authParams, user)
}

func deleteUserHandler(c *cli.Context) (err error) {
	userName := c.Args().Get(0)
	if userName == "" {
		return missingArgumentsError(c, c.Command.ArgsUsage)
	}
	return authn.DeleteUser(authParams, userName)
}

func deleteRoleHandler(c *cli.Context) (err error) {
	role := c.Args().Get(0)
	if role == "" {
		return missingArgumentsError(c, c.Command.ArgsUsage)
	}
	return authn.DeleteRole(authParams, role)
}

func loginUserHandler(c *cli.Context) (err error) {
	var (
		expireIn *time.Duration
		name     = cliAuthnUserName(c)
		password = cliAuthnUserPassword(c, false)
	)
	if flagIsSet(c, expireFlag) {
		expireIn = apc.Ptr(parseDurationFlag(c, expireFlag))
	}
	if flagIsSet(c, clusterTokenFlag) {
		actionWarn(c, qflprn(clusterTokenFlag)+" is deprecated and ignored (the user's roles set the cluster access of the token), and will be removed in v5.4")
	}
	token, err := authn.LoginUser(authParams, name, password, expireIn)
	if err != nil {
		return err
	}
	tokenFilePath, err := getTokenFilePath(c)
	if err != nil {
		return err
	}
	if err := jsp.Save(tokenFilePath, token, jsp.Plain(), nil); err != nil {
		return fmt.Errorf("failed to write token %q: %v", tokenFilePath, err)
	}
	fmt.Fprintf(c.App.Writer, "Logged in (%s)\n", tokenFilePath)
	return nil
}

func logoutUserHandler(c *cli.Context) (err error) {
	tokenFilePath, err := getTokenFilePath(c)
	if err != nil {
		return fmt.Errorf("cannot logout: %v", err)
	}
	token, err := readTokenFile(tokenFilePath)
	if err != nil {
		return err
	}
	if err := authn.RevokeToken(authParams, token); err != nil {
		return err
	}
	if err := cos.RemoveFile(tokenFilePath); err != nil {
		return fmt.Errorf("failed to logout, could not remove token file %q: %v", tokenFilePath, err)
	}
	fmt.Fprintf(c.App.Writer, "Logged out (removed/revoked %q)\n", tokenFilePath)
	return nil
}

func whoamiHandler(c *cli.Context) (err error) {
	claims, err := parseWhoamiClaims(loggedUserToken)
	if err != nil {
		return err
	}
	if tokenExpired(time.Now(), claims.Expires) {
		return fmt.Errorf("token expired at %s (run `ais auth login` to renew)", claims.Expires.Format(time.RFC3339))
	}
	uInfo, err := authn.GetUser(authParams, claims.Subject)
	if err != nil {
		actionWarnf(c, "cannot reach AuthN server to verify server-side roles (%v); showing token-derived identity and access only", err)
		return printWhoami(c, claims, nil)
	}
	return printWhoami(c, claims, uInfo)
}

func tokenExpired(now, expires time.Time) bool {
	return !expires.IsZero() && !now.Before(expires)
}

func printWhoami(c *cli.Context, claims *whoamiClaims, uInfo *authn.User) error {
	w := c.App.Writer

	adminVal := "no"
	if claims.Admin {
		adminVal = fgreen("yes")
	}
	expiresVal := "-"
	if !claims.Expires.IsZero() {
		expiresVal = claims.Expires.Format(time.RFC3339)
		if d := time.Until(claims.Expires); d > 0 && d < 24*time.Hour {
			expiresVal += fmt.Sprintf(" (%s)", d.Round(time.Minute))
		}
	}
	issuerVal := claims.Issuer
	if issuerVal == "" {
		issuerVal = "-"
	}

	identity := nvpairList{
		{Name: "User", Value: claims.Subject},
		{Name: "Admin", Value: adminVal},
		{Name: "Issuer", Value: issuerVal},
		{Name: "Expires", Value: expiresVal},
	}
	fmt.Fprintln(w, fcyan("Identity"))
	if err := teb.Print(identity, teb.WhoamiPairTmpl); err != nil {
		return err
	}

	// Role names are not included in AuthN tokens, so show the current server-side assignments.
	// Access below always comes from the token being used.
	fmt.Fprintln(w)
	fmt.Fprintln(w, fcyan("Roles"))
	if uInfo == nil {
		fmt.Fprintln(w, "(unavailable)")
	} else if len(uInfo.Roles) == 0 {
		fmt.Fprintln(w, "(none)")
	} else if err := teb.Print(uInfo.Roles, teb.WhoamiRoleTmpl); err != nil {
		return err
	}

	// Access reflects what THIS token actually grants as the cluster/bucket ACLs are baked into
	// the JWT at login time and are what the AIS gateway enforces (it does not re-query AuthN).
	if claims.Admin {
		fmt.Fprintln(w)
		fmt.Fprintln(w, fcyan("Access"))
		fmt.Fprintln(w, "Full admin access")
	} else {
		if err := printWhoamiAccess(w, claims.ClusterACLs, claims.BucketACLs); err != nil {
			return err
		}
	}

	if uInfo != nil && whoamiAccessStale(claims, uInfo) {
		actionWarn(c, "your roles have been updated and are not reflected in your token's access list shown above.\nLog in again to refresh your token.")
	}
	return nil
}

func filterClusterACLs(acls []*authn.CluACL) []*authn.CluACL {
	filtered := make([]*authn.CluACL, 0, len(acls))
	for _, clu := range acls {
		// Only nil entries are dropped, as an empty ID is the valid default ("all clusters") ACL.
		if clu == nil {
			continue
		}
		filtered = append(filtered, clu)
	}
	return filtered
}

func filterBucketACLs(acls []*authn.BckACL) []*authn.BckACL {
	filtered := make([]*authn.BckACL, 0, len(acls))
	for _, bck := range acls {
		if bck == nil || bck.Bck.Name == "" {
			continue
		}
		filtered = append(filtered, bck)
	}
	return filtered
}

// whoamiBckName returns a user-facing bucket URI (e.g. ais://project-1).
// AuthN bucket ACLs carry the target cluster UUID in namespace; omit it for display.
func whoamiBckName(bck cmn.Bck) string {
	disp := cmn.Bck{Name: bck.Name, Provider: bck.Provider}
	return disp.Cname("")
}

type whoamiBckKey struct {
	provider string
	name     string
	ns       cmn.Ns
}

// whoamiAccessStale compares effective ACLs with the token's ACLs to determine if the token is stale. If the token
// is stale, it means that the user's roles have been updated and are not reflected in the token's access list.
func whoamiAccessStale(claims *whoamiClaims, uInfo *authn.User) bool {
	if claims.Admin != uInfo.IsAdmin() {
		return true
	}
	if claims.Admin {
		return false
	}

	aliases := make(map[string]string, len(claims.ClusterACLs))
	for _, acl := range claims.ClusterACLs {
		if acl != nil && acl.Alias != "" && acl.ID != "" {
			aliases[acl.Alias] = acl.ID
		}
	}
	resolveClusterID := func(id string) string {
		if resolved, ok := aliases[id]; ok {
			return resolved
		}
		return id
	}

	tokenClu := make(map[string]apc.AccessAttrs, len(claims.ClusterACLs))
	for _, acl := range claims.ClusterACLs {
		if acl != nil {
			tokenClu[resolveClusterID(acl.ID)] = acl.Access
		}
	}
	tokenBck := make(map[whoamiBckKey]apc.AccessAttrs, len(claims.BucketACLs))
	for _, acl := range claims.BucketACLs {
		if acl != nil {
			tokenBck[whoamiBucketKey(acl.Bck, resolveClusterID)] = acl.Access
		}
	}

	// Replicate cmd/authn/mgr.go issueToken's construction of server-side ACLs with the
	// authn.MergeClusterACLs/MergeBckACLs (union=true) functions. Nil roles and nil ACL
	// entries are quietly dropped.
	var mergedClu []*authn.CluACL
	var mergedBck []*authn.BckACL
	for _, role := range uInfo.Roles {
		if role == nil {
			continue
		}
		mergedClu = authn.MergeClusterACLs(mergedClu, role.ClusterACLs, "", true /*union*/)
		mergedBck = authn.MergeBckACLs(mergedBck, role.BucketACLs, "", true /*union*/)
	}

	serverClu := make(map[string]apc.AccessAttrs, len(mergedClu))
	for _, acl := range mergedClu {
		serverClu[resolveClusterID(acl.ID)] = acl.Access
	}
	serverBck := make(map[whoamiBckKey]apc.AccessAttrs, len(mergedBck))
	for _, acl := range mergedBck {
		serverBck[whoamiBucketKey(acl.Bck, resolveClusterID)] = acl.Access
	}
	return !maps.Equal(tokenClu, serverClu) || !maps.Equal(tokenBck, serverBck)
}

func whoamiBucketKey(bck cmn.Bck, resolveClusterID func(string) string) whoamiBckKey {
	bck.Ns.UUID = resolveClusterID(bck.Ns.UUID)
	return whoamiBckKey{provider: bck.Provider, name: bck.Name, ns: bck.Ns}
}

func printWhoamiAccess(w io.Writer, cluACLs []*authn.CluACL, bckACLs []*authn.BckACL) error {
	cluACLs = filterClusterACLs(cluACLs)
	bckACLs = filterBucketACLs(bckACLs)

	fmt.Fprintln(w)
	fmt.Fprintln(w, fcyan("Access"))
	if len(cluACLs) == 0 && len(bckACLs) == 0 {
		fmt.Fprintln(w, "(none)")
		return nil
	}
	if len(cluACLs) > 0 {
		nvs := make(nvpairList, 0, len(cluACLs))
		for _, clu := range cluACLs {
			name := cos.Left(clu.Alias, clu.ID)
			if name == "" {
				name = "all clusters"
			}
			nvs = append(nvs, nvpair{Name: name, Value: clu.Access.Describe(true)})
		}
		if err := teb.Print(nvs, teb.WhoamiClusterHdr+teb.WhoamiPairTmpl); err != nil {
			return err
		}
	}
	if len(bckACLs) > 0 {
		if len(cluACLs) > 0 {
			fmt.Fprintln(w)
		}
		nvs := make(nvpairList, 0, len(bckACLs))
		for _, bck := range bckACLs {
			nvs = append(nvs, nvpair{Name: whoamiBckName(bck.Bck), Value: bck.Access.Describe(true)})
		}
		if err := teb.Print(nvs, teb.WhoamiBucketHdr+teb.WhoamiPairTmpl); err != nil {
			return err
		}
	}
	return nil
}

func addAuthClusterHandler(c *cli.Context) (err error) {
	cluSpec, err := parseClusterSpecs(c)
	if err != nil {
		return
	}
	var smap *meta.Smap
	if len(cluSpec.URLs) == 0 {
		smap, err = getClusterMap(c)
		cluSpec.URLs = append(cluSpec.URLs, clusterURL)
	} else {
		bp := api.BaseParams{
			URL:   cluSpec.URLs[0],
			Token: loggedUserToken,
			UA:    ua,
		}
		if cos.IsHTTPS(bp.URL) {
			bp.Client = clientTLS
		} else {
			bp.Client = clientH
		}
		smap, err = api.GetClusterMap(bp)
		if err != nil {
			err = fmt.Errorf("failed to add cluster %q(%q, %s): %v", cluSpec.ID, cluSpec.Alias, cluSpec.URLs[0], err)
		}
	}
	if err != nil {
		return err
	}
	cluSpec.ID = smap.UUID
	return authn.RegisterCluster(authParams, cluSpec)
}

func updateAuthClusterHandler(c *cli.Context) (err error) {
	cluSpec, err := parseClusterSpecs(c)
	if err != nil {
		return
	}
	if cluSpec.Alias == "" && cluSpec.ID == "" {
		return missingArgumentsError(c, c.Command.ArgsUsage)
	}
	list, err := authn.GetRegisteredClusters(authParams, cluSpec)
	if err != nil {
		return err
	}
	if cluSpec.ID == "" {
		for _, cluster := range list {
			if cluSpec.Alias == cluster.ID {
				cluSpec.ID = cluSpec.Alias
				break
			}
			if cluSpec.Alias == cluster.Alias {
				cluSpec.ID = cluster.ID
				break
			}
		}
	}
	if cluSpec.ID == "" {
		return fmt.Errorf("cluster %q not found", cluSpec.Alias)
	}

	return authn.UpdateCluster(authParams, cluSpec)
}

func deleteAuthClusterHandler(c *cli.Context) (err error) {
	cid := c.Args().Get(0)
	if cid == "" {
		return missingArgumentsError(c, c.Command.ArgsUsage)
	}
	cluSpec := authn.CluACL{ID: cid}
	return authn.UnregisterCluster(authParams, cluSpec)
}

func showAuthClusterHandler(c *cli.Context) (err error) {
	cluSpec := authn.CluACL{
		ID: c.Args().Get(0),
	}
	list, err := authn.GetRegisteredClusters(authParams, cluSpec)
	if err != nil {
		return err
	}

	return teb.Print(list, teb.AuthNClusterTmpl)
}

func showAuthSingleRole(c *cli.Context, roleID string) error {
	rInfo, err := authn.GetRole(authParams, roleID)
	if err != nil {
		return err
	}
	// verbose is the implicit default when showing one
	if flagIsSet(c, nonverboseFlag) {
		return teb.Print([]*authn.Role{rInfo}, teb.AuthNRoleTmpl)
	}
	return teb.Print(rInfo, teb.AuthNRoleVerboseTmpl)
}
func showAuthAllRoles(c *cli.Context) error {
	list, err := authn.GetAllRoles(authParams)
	if err != nil {
		return err
	}
	cluID := parseStrFlag(c, clusterFilterFlag)
	if cluID != "" {
		l := splitCsv(cluID)
		if list, err = filterRolesByCluster(list, l); err != nil {
			return err
		}
	}
	// non-verbose is the implicit default when showing all
	if flagIsSet(c, verboseFlag) {
		for i, role := range list {
			rInfo, err := authn.GetRole(authParams, role.Name)
			if err != nil {
				color.New(color.FgRed).Fprintf(c.App.Writer, "%s: %v\n", role.Name, err)
			} else {
				if i > 0 {
					fmt.Fprintln(c.App.Writer)
				}
				teb.Print(rInfo, teb.AuthNRoleVerboseTmpl)
			}
		}
		return nil
	}
	return teb.Print(list, teb.AuthNRoleTmpl)
}

func showAuthRoleHandler(c *cli.Context) (err error) {
	roleID := c.Args().Get(0)
	if roleID != "" {
		return showAuthSingleRole(c, roleID)
	}
	return showAuthAllRoles(c)
}

func showAuthUserHandler(c *cli.Context) (err error) {
	userID := c.Args().Get(0)
	if userID == "" {
		list, err := authn.GetAllUsers(authParams)
		if err != nil {
			return err
		}
		// non-verbose is the implicit default when showing all
		if flagIsSet(c, verboseFlag) {
			for i, user := range list {
				if uInfo, err := authn.GetUser(authParams, user.ID); err != nil {
					color.New(color.FgRed).Fprintf(c.App.Writer, "%s: %v\n", user.ID, err)
				} else {
					if i > 0 {
						fmt.Fprintln(c.App.Writer)
					}
					teb.Print(uInfo, teb.AuthNUserVerboseTmpl)
				}
			}
			return nil
		}
		return teb.Print(list, teb.AuthNUserTmpl)
	}
	uInfo, err := authn.GetUser(authParams, userID)
	if err != nil {
		return err
	}
	// verbose is the implicit default when showing one
	if flagIsSet(c, nonverboseFlag) {
		return teb.Print([]*authn.User{uInfo}, teb.AuthNUserTmpl)
	}
	return teb.Print(uInfo, teb.AuthNUserVerboseTmpl)
}

func addAuthRoleHandler(c *cli.Context) error {
	rInfo, err := addOrUpdateRole(c)
	if err != nil {
		return err
	}
	return authn.AddRole(authParams, rInfo)
}

func updateAuthRoleHandler(c *cli.Context) error {
	rInfo, err := addOrUpdateRole(c)
	if err != nil {
		return err
	}
	return authn.UpdateRole(authParams, rInfo)
}

// TODO: bucket permissions
func addOrUpdateRole(c *cli.Context) (*authn.Role, error) {
	var (
		alias   string
		args    = c.Args()
		cluster = parseStrFlag(c, clusterRoleFlag)
		bucket  = parseStrFlag(c, bucketRoleFlag)
		role    = args.Get(0)
	)
	if bucket != "" && cluster == "" {
		return nil, fmt.Errorf("flag %s requires %s to be specified", qflprn(bucketRoleFlag), qflprn(clusterRoleFlag))
	}

	if cluster != "" {
		cluList, err := authn.GetRegisteredClusters(authParams, authn.CluACL{})
		if err != nil {
			return nil, err
		}
		var found bool
		for _, clu := range cluList {
			if cluster == clu.Alias {
				alias = cluster
				cluster = clu.ID
				found = true
				break
			}
			if cluster == clu.ID {
				found = true
				break
			}
		}
		if !found {
			return nil, fmt.Errorf("cluster %q not found", cluster)
		}
	}

	perms := apc.AccessNone
	for i := 1; i < c.NArg(); i++ {
		p, err := apc.StrToAccess(args.Get(i))
		if err != nil {
			return nil, err
		}
		perms |= p
	}
	roleACL := &authn.Role{
		Name:        role,
		Description: parseStrFlag(c, descRoleFlag),
	}
	if bucket != "" {
		bck, err := parseBckURI(c, bucket, false)
		if err != nil {
			return nil, err
		}
		bck.Ns.UUID = cluster
		roleACL.BucketACLs = []*authn.BckACL{
			{
				Bck:    bck,
				Access: perms,
			},
		}
	} else {
		roleACL.ClusterACLs = []*authn.CluACL{
			{
				ID:     cluster,
				Alias:  alias,
				Access: perms,
			},
		}
	}
	return roleACL, nil
}

func userFromArgsOrStdin(c *cli.Context, omitEmpty bool) (*authn.User, error) {
	var (
		username = cliAuthnUserName(c)
		userpass = cliAuthnUserPassword(c, omitEmpty)
		args     = c.Args().Tail()
	)

	roles := make([]*authn.Role, 0, len(args))
	for _, roleName := range args {
		roleName = strings.TrimSpace(roleName)
		roleInfo, err := authn.GetRole(authParams, roleName)
		if err != nil {
			fmt.Fprintf(c.App.Writer, "Role %q not found\n", roleName)
			return nil, err
		}
		roles = append(roles, roleInfo)
	}
	return &authn.User{ID: username, Password: userpass, Roles: roles}, nil
}

func parseClusterSpecs(c *cli.Context) (cluSpec authn.CluACL, err error) {
	cluSpec.URLs = make([]string, 0, 1)
	for idx := range c.NArg() {
		arg := c.Args().Get(idx)
		if strings.HasPrefix(arg, "http:") || strings.HasPrefix(arg, "https:") ||
			strings.HasPrefix(arg, "HTTP:") || strings.HasPrefix(arg, "HTTPS:") {
			cluSpec.URLs = append(cluSpec.URLs, arg)
			continue
		}
		if cluSpec.Alias != "" {
			err := fmt.Errorf("either invalid URL or duplicated alias %q", arg)
			return cluSpec, err
		}
		cluSpec.Alias = arg
	}
	return cluSpec, nil
}

func revokeTokenHandler(c *cli.Context) error {
	token, source, err := tokenToRevoke(c)
	if err != nil {
		return err
	}
	// A token whose claims don't decode is corrupt or not an AuthN JWT.
	claims, ok := decodeTokenClaims(token)
	if !ok {
		return fmt.Errorf("invalid token (%s): cannot decode claims", source)
	}
	if !flagIsSet(c, yesFlag) {
		printTokenInfo(c, claims, source)
		if !confirm(c, "Revoke this token?") {
			return nil
		}
	}
	return authn.RevokeToken(authParams, token)
}

// tokenClaims is the subset of JWT claims shown before revoking a token.
type tokenClaims struct {
	Subject string `json:"sub"`
	Admin   bool   `json:"admin"`
	Issuer  string `json:"iss"`
	Expires int64  `json:"exp"`
}

// decodeTokenClaims decodes a JWT payload for display only. Best-effort: the
// signature is not verified (the CLI does not hold the AuthN signing key).
func decodeTokenClaims(token string) (claims tokenClaims, ok bool) {
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		return claims, false
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return claims, false
	}
	return claims, jsoniter.Unmarshal(payload, &claims) == nil
}

// printTokenInfo prints the claims and source of the token to be revoked.
func printTokenInfo(c *cli.Context, claims tokenClaims, source string) {
	w := c.App.Writer
	field := func(label, value string) {
		if value != "" {
			fmt.Fprintf(w, "    %-9s %s\n", label+":", value)
		}
	}
	fmt.Fprintln(w, "Token to revoke:")
	fmt.Fprintln(w)
	field("User", claims.Subject)
	field("Admin", teb.FmtBool(claims.Admin))
	if claims.Expires != 0 {
		field("Expires", time.Unix(claims.Expires, 0).UTC().Format(time.DateTime)+" UTC")
	}
	field("Issuer", claims.Issuer)
	field("Source", source)
	fmt.Fprintln(w)
}

// tokenToRevoke returns the token to revoke and its source: the positional TOKEN
// argument, or a token file (--file, $AIS_AUTHN_TOKEN_FILE, or the default).
func tokenToRevoke(c *cli.Context) (string, string, error) {
	if tkn := c.Args().Get(0); tkn != "" {
		return tkn, "command-line argument", nil
	}
	tokenFilePath, err := getTokenFilePath(c)
	if err != nil {
		return "", "", err
	}
	token, err := readTokenFile(tokenFilePath)
	if err != nil {
		return "", "", err
	}
	return token, tokenFilePath, nil
}

func readTokenFile(tokenFilePath string) (string, error) {
	b, err := os.ReadFile(tokenFilePath)
	if err != nil {
		return "", fmt.Errorf("failed to read token %q: %v", tokenFilePath, err)
	}
	msg := &authn.TokenMsg{}
	if err := jsoniter.Unmarshal(b, msg); err != nil {
		return "", fmt.Errorf("invalid token %q format: %v", tokenFilePath, err)
	}
	return msg.Token, nil
}

func showAuthConfigHandler(c *cli.Context) (err error) {
	conf, err := authn.GetConfig(authParams)
	if err != nil {
		return err
	}

	list, err := authNConfPairs(conf, c.Args().Get(0))
	if err != nil {
		return err
	}
	usejs := flagIsSet(c, jsonFlag)
	switch {
	case usejs:
		return teb.Print(conf, teb.PropValTmpl, teb.Jopts(usejs))
	case flagIsSet(c, noHeaderFlag):
		return teb.Print(list, teb.PropValTmplNoHdr)
	default:
		return teb.Print(list, teb.PropValTmpl)
	}
}

func showAuthOIDCHandler(c *cli.Context) (err error) {
	oidc, err := authn.GetOIDCConfig(authParams)
	if err != nil {
		return err
	}
	list := flattenJSON(oidc, "")
	usejs := flagIsSet(c, jsonFlag)
	switch {
	case usejs:
		return teb.Print(oidc, teb.PropValTmpl, teb.Jopts(usejs))
	case flagIsSet(c, noHeaderFlag):
		return teb.Print(list, teb.PropValTmplNoHdr)
	default:
		return teb.Print(list, teb.PropValTmpl)
	}
}

func showAuthJWKSHandler(_ *cli.Context) (err error) {
	rawJSON, err := authn.GetJWKS(authParams)
	if err != nil {
		return err
	}

	// Decode into a generic map for flattening / table output
	var jwks any
	if err := json.Unmarshal(*rawJSON, &jwks); err != nil {
		return err
	}
	return teb.Print(jwks, teb.PropValTmpl, teb.Jopts(true))
}

func showAuthPubKeyHandler(c *cli.Context) error {
	key, err := authn.GetPublicKey(authParams)
	if err != nil {
		return err
	}
	fmt.Fprintln(c.App.Writer, key)
	return nil
}

func rotateKeyHandler(c *cli.Context) error {
	if err := authn.RotateKey(authParams); err != nil {
		return err
	}
	fmt.Fprintln(c.App.Writer, "Key rotated successfully")
	return nil
}

func authNConfigFromArgs(c *cli.Context) (conf *authn.ConfigToUpdate, err error) {
	conf = &authn.ConfigToUpdate{Server: &authn.ServerConfToSet{}}
	items := c.Args()
	for i := 0; i < len(items); {
		name, value := items.Get(i), items.Get(i+1)
		if idx := strings.Index(name, "="); idx > 0 {
			value = strings.TrimSpace(name[idx+1:])
			name = strings.TrimSpace(name[:idx])
			if value == "" {
				return nil, fmt.Errorf("'auth set config %q': missing value in %q", name, items.Get(i))
			}
			if name == "" {
				return nil, fmt.Errorf("'auth set config %q': empty name in %q", name, items.Get(i))
			}
			i++
		} else {
			i += 2
			if value == "" {
				return nil, fmt.Errorf("'auth set config %q': missing value", name)
			}
		}
		if err := cmn.UpdateFieldValue(conf, name, value); err != nil {
			return nil, err
		}
	}
	return conf, nil
}

func setAuthConfigHandler(c *cli.Context) (err error) {
	conf, err := authNConfigFromArgs(c)
	if err != nil {
		return err
	}
	return authn.SetConfig(authParams, conf)
}

// getTokenFilePath retrieves the file path for the authentication token.
// It checks the token file flag, environment variable, and default location in order of precedence.
// If the file does not exist, it attempts to create the necessary directories.
func getTokenFilePath(c *cli.Context) (string, error) {
	tokenFilePath := parseStrFlag(c, tokenFileFlag)
	if tokenFilePath == "" {
		tokenFilePath = os.Getenv(env.AisAuthTokenFile)
	}
	if tokenFilePath == "" {
		tokenFilePath = filepath.Join(config.ConfigDir, fname.Token)
	}
	if err := cos.Stat(tokenFilePath); err != nil {
		if !cos.IsNotExist(err) {
			return "", fmt.Errorf("failed to access token file %q: %v", tokenFilePath, err)
		}
		if createErr := cos.CreateDir(filepath.Dir(tokenFilePath)); createErr != nil {
			return "", fmt.Errorf("failed to create directory for token file %q: %v", tokenFilePath, createErr)
		}
	}
	return tokenFilePath, nil
}
