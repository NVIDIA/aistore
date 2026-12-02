// Package tok provides AuthN token (structure and methods)
// for validation by AIS gateways
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package tok

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/NVIDIA/aistore/ais/s3"
	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/api/authn"
	"github.com/NVIDIA/aistore/cmn"

	"github.com/golang-jwt/jwt/v5"
)

type (
	// AISClaims contains JWT claims with additional AIS functionality
	// Note: JWTs relying on legacy claims issued prior to v4.3 will fail validation on v4.3 clusters
	// Deprecated legacy claims 'username' and 'expires' have been removed in favor of 'sub' and 'exp'
	AISClaims struct {
		ClusterACLs []*authn.CluACL `json:"clusters"`
		BucketACLs  []*authn.BckACL `json:"buckets,omitempty"`
		IsAdmin     bool            `json:"admin"`
		jwt.RegisteredClaims
	}

	TokenParser struct {
		// provides public keys for validating JWT signature with e.g. a public key
		keyProvider KeyProvider
		// options for the jwt parser to use
		parseOpts []jwt.ParserOption
	}

	TokenHdr struct {
		// Request header containing token string
		Header string
		// Raw token string from request
		Token string
	}

	Parser interface {
		// ValidateToken verifies JWT signature and extracts token claims.
		ValidateToken(ctx context.Context, tokenStr string) (*AISClaims, error)
	}

	Signer interface {
		KeyProvider
		SignToken(c jwt.Claims) (string, error)
		ValidationConf() *authn.ServerConf
	}
)

var (
	ErrNoPermissions        = authn.ErrNoPermissions
	ErrInvalidToken         = authn.ErrInvalidToken
	ErrNoSubject            = authn.ErrNoSubject
	ErrNoToken              = authn.ErrNoToken
	ErrTokenExpired         = authn.ErrTokenExpired
	ErrTokenRevoked         = authn.ErrTokenRevoked
	supportedSigningMethods = []string{jwt.SigningMethodRS256.Name, jwt.SigningMethodRS384.Name, jwt.SigningMethodRS512.Name, jwt.SigningMethodHS256.Name}
)

func StandardClaims(regClaims *jwt.RegisteredClaims, bucketACLs []*authn.BckACL, clusterACLs []*authn.CluACL) *AISClaims {
	return &AISClaims{
		RegisteredClaims: *regClaims,
		BucketACLs:       bucketACLs,
		ClusterACLs:      clusterACLs,
	}
}

func AdminClaims(regClaims *jwt.RegisteredClaims) *AISClaims {
	return &AISClaims{
		RegisteredClaims: *regClaims,
		IsAdmin:          true,
	}
}

// extractBearerToken extracts a bearer token from the Authorization header.
// Header format: 'Authorization: Bearer <token>'
func extractBearerToken(hdr http.Header) (*TokenHdr, error) {
	s := hdr.Get(apc.HdrAuthorization)
	if s == "" {
		return nil, ErrNoToken
	}
	before, after, ok := strings.Cut(s, " ")
	if !ok || before != apc.AuthenticationTypeBearer || after == "" {
		return nil, ErrNoToken
	}
	return &TokenHdr{Header: apc.HdrAuthorization, Token: after}, nil
}

// ExtractToken extracts JWT token from either Authorization header (Bearer token)
// or X-Amz-Security-Token header with the following priority:
//  1. Authorization: Bearer <token> (standard JWT auth)
//  2. X-Amz-Security-Token: enables native AWS SDK clients to authenticate using AIS-compatible JWT tokens passed when
//     using SigV4 authentication.
func ExtractToken(hdr http.Header) (*TokenHdr, error) {
	// First, try standard Bearer token from Authorization header
	t, err := extractBearerToken(hdr)
	if err == nil {
		return t, nil
	}

	// Fallback to X-Amz-Security-Token for AWS SDK compatibility
	s := hdr.Get(s3.HeaderSecurityToken)
	if s != "" {
		return &TokenHdr{Header: s3.HeaderSecurityToken, Token: s}, nil
	}
	return nil, ErrNoToken
}

// NoTokenToHTTP converts ErrNoToken to cmn.ErrHTTP (401) with the tcode authn.TcodeNoToken,
// so that a client can tell it from other 401s (e.g., invalid or expired token).
// It returns any other error unchanged.
func NoTokenToHTTP(r *http.Request, err error) error {
	if !errors.Is(err, ErrNoToken) {
		return err
	}
	herr := cmn.NewErrHTTP(r, err, http.StatusUnauthorized)
	herr.TypeCode = authn.TcodeNoToken
	return herr
}

/////////////////
// TokenParser //
/////////////////

// NewTokenParser creates a new instance of TokenParser given a key provider and an optional set of auth configs
func NewTokenParser(keyProvider KeyProvider, conf *cmn.AuthConf) *TokenParser {
	return &TokenParser{
		keyProvider: keyProvider,
		parseOpts:   buildParseOptions(conf),
	}
}

func buildParseOptions(conf *cmn.AuthConf) []jwt.ParserOption {
	// Baseline options enforced for every token, regardless of (optional) config.
	opts := []jwt.ParserOption{
		jwt.WithValidMethods(supportedSigningMethods),
		jwt.WithStrictDecoding(),
		// Enforces the documented requirement that tokens carry a valid `exp` and that
		// expired tokens are rejected (see "Token Requirements" section in docs/auth_validation.md).
		jwt.WithExpirationRequired(),
	}
	// Config-driven claim requirements (e.g. audience) layered on when provided.
	if conf != nil && conf.RequiredClaims != nil && len(conf.RequiredClaims.Aud) > 0 {
		opts = append(opts, jwt.WithAudience(conf.RequiredClaims.Aud...))
	}
	return opts
}

// ValidateToken verifies JWT signature and extracts token claims
// (supporting both HMAC (HS256) and RSA (RS256) signing methods)
// - HS256: validates with secret (symmetric)
// - RS256: validates with pubKey (asymmetric)
func (p *TokenParser) ValidateToken(ctx context.Context, tokenStr string) (*AISClaims, error) {
	jwtToken, err := jwt.ParseWithClaims(
		tokenStr,
		&AISClaims{},
		func(t *jwt.Token) (any, error) {
			// Use the key provider to look up the key to validate this token's signature
			return p.keyProvider.ResolveKey(ctx, t)
		},
		p.parseOpts...,
	)
	if err != nil {
		if errors.Is(err, jwt.ErrTokenExpired) {
			return nil, fmt.Errorf("%w [err: %w]", ErrInvalidToken, ErrTokenExpired)
		}
		return nil, fmt.Errorf("%w [err: %w]", ErrInvalidToken, err)
	}
	claims, ok := jwtToken.Claims.(*AISClaims)
	if !ok || !jwtToken.Valid {
		return nil, ErrInvalidToken
	}
	return claims, nil
}

// GetKeyID returns the key ID from the provided token's headers
// Used by callers (KeyProviders) that must look up the associated public key of a token in a JWKS
func GetKeyID(t *jwt.Token) (string, error) {
	kid, ok := t.Header["kid"].(string)
	if !ok || kid == "" {
		return "", errors.New("header 'kid' missing")
	}
	// Validate kid to prevent injection attacks
	if strings.ContainsAny(kid, "/\\|;&$<>`\"'()") {
		return "", errors.New("invalid characters in 'kid' header")
	}
	if len(kid) > maxKidLength {
		return "", errors.New("'kid' header too long")
	}
	return kid, nil
}

///////////////
// AISClaims //
///////////////

// Validate implements Claims interface to add extra claims validation after parsing a token
func (c *AISClaims) Validate() error {
	if sub, err := c.GetSubject(); err != nil || sub == "" {
		return ErrNoSubject
	}
	return nil
}

func (c *AISClaims) String() string {
	sub, _ := c.GetSubject()
	return fmt.Sprintf("user %s, %s", sub, c.expiresIn())
}

func (c *AISClaims) IsExpired() bool {
	if c.ExpiresAt != nil && !c.ExpiresAt.IsZero() {
		return c.ExpiresAt.UTC().Before(time.Now())
	}
	return true
}

func (c *AISClaims) IsUser(user string) bool {
	sub, _ := c.GetSubject()
	return sub == user
}

// A user has two-level permissions: cluster-wide and on per bucket basis.
// To be able to access data, a user must have either permission. This
// allows creating users, e.g, with read-only access to the entire cluster,
// and read-write access to a single bucket.
// Per-bucket ACL overrides cluster-wide one.
// Permissions for a cluster with empty ID are used as default ones when
// a user do not have permissions for the given `clusterID`.
//
// ACL rules are checked in the following order (from highest to the lowest priority):
//  1. A user's role is an admin.
//  2. User's permissions for the given bucket
//  3. User's permissions for the given cluster
//  4. User's default cluster permissions (ACL for a cluster with empty clusterID)
//
// If there are no defined ACL found at any step, any access is denied.

func (c *AISClaims) CheckPermissions(clusterID string, bck *cmn.Bck, perms apc.AccessAttrs) error {
	if c.IsAdmin {
		return nil
	}
	if perms == 0 {
		return errors.New("empty permissions requested")
	}
	sub, _ := c.GetSubject()
	cluPerms := perms & (apc.ClusterAccessRW | apc.AceAdmin)
	objPerms := perms & (apc.AccessRW | apc.AccessBucketAdmin | apc.AcePromote)
	extra := perms &^ (cluPerms | objPerms)
	if extra != 0 {
		return fmt.Errorf("user `%s` has %w: invalid permissions %s", sub, ErrNoPermissions, extra.Describe(false))
	}
	cluACL, cluOk := c.aclForCluster(clusterID)
	if cluPerms != 0 {
		// Cluster-wide permissions requested
		if !cluOk {
			return fmt.Errorf("user `%s` has %w", sub, ErrNoPermissions)
		}
		if clusterID == "" {
			return errors.New("requested cluster permissions without cluster ID")
		}
		if !cluACL.Has(cluPerms) {
			return fmt.Errorf("user `%s` has %w: [cluster %s, %s, granted(%s)]", sub,
				ErrNoPermissions, clusterID, c, cluACL.Describe(false /*include all*/))
		}
	}
	if objPerms == 0 {
		return nil
	}

	// Check only bucket specific permissions.
	if bck == nil {
		return errors.New("requested bucket permissions without a bucket")
	}
	bckACL, bckOk := c.aclForBucket(clusterID, bck)
	if bckOk {
		if bckACL.Has(objPerms) {
			return nil
		}
		return fmt.Errorf("user `%s` has %w: [%s, bucket %s, granted(%s)]", sub,
			ErrNoPermissions, c, bck.String(), bckACL.Describe(false /*include all*/))
	}
	if !cluOk || !cluACL.Has(objPerms) {
		return fmt.Errorf("user `%s` has %w: [%s, granted(%s)]", sub, ErrNoPermissions, c, cluACL.Describe(false /*include all*/))
	}
	return nil
}

//
// private
//

func (c *AISClaims) expiresIn() string {
	if c.ExpiresAt == nil || c.ExpiresAt.IsZero() {
		return "token missing expiration"
	}
	dur := time.Until(c.ExpiresAt.UTC())
	if dur <= 0 {
		return ErrTokenExpired.Error()
	}
	// round up
	dur = dur.Round(time.Second)
	return "token expires in " + dur.String()
}

func (c *AISClaims) aclForCluster(clusterID string) (perms apc.AccessAttrs, ok bool) {
	var defaultCluster *authn.CluACL
	for _, pm := range c.ClusterACLs {
		if pm.ID == clusterID {
			return pm.Access, true
		}
		if pm.ID == "" {
			defaultCluster = pm
		}
	}
	if defaultCluster != nil {
		return defaultCluster.Access, true
	}
	return 0, false
}

func (c *AISClaims) aclForBucket(clusterID string, bck *cmn.Bck) (perms apc.AccessAttrs, ok bool) {
	for _, b := range c.BucketACLs {
		tbBck := b.Bck
		if tbBck.Ns.UUID != clusterID {
			continue
		}
		// For AuthN all buckets are external: they have UUIDs of the respective AIS clusters.
		// To correctly compare with the caller's `bck` we construct tokenBck from the token.
		tokenBck := cmn.Bck{Name: tbBck.Name, Provider: tbBck.Provider}
		if tokenBck.Equal(bck) {
			return b.Access, true
		}
	}
	return 0, false
}
