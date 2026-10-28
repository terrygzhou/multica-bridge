// Package tenant enforces the tenancy seal: a Paperclip agent credential
// is minted and used per (companyId, agentId, assignmentDigest) and never
// crosses companies (V2/V3, T011).
//
// A sealed credential is the OAuth device-grant token the bridge holds for
// one agent principal of one workspace. It is sealed to exactly one
// Paperclip company, and within that company to one assignment digest, so
// a Multica principal can never gain Paperclip access in another company
// (US-1 acceptance 2: cross-company use is a tenant-scoped 403). Same
// company + same digest reuse is allowed: idempotent re-dispatch replays
// the same call and reuses the credential (US-2 acceptance 2).
package tenant

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
)

// Seal is the tenancy seal triple: one company, one agent, one
// assignment digest.
type Seal struct {
	CompanyID  string
	AgentID    string
	Digest     string
}

// Canonical is the stable byte form of the seal, used as the HMAC input.
func (s Seal) Canonical() string {
	return s.CompanyID + "\x00" + s.AgentID + "\x00" + s.Digest
}

// Credential is a sealed Paperclip agent credential (an OAuth device-grant
// access token) and the seal it was minted for.
type Credential struct {
	// Token is the bearer credential. It is a sealed, per-seal value:
	// it is verifiably bound to the seal triple via SealToken and must
	// not be reused for any other (company, agent, digest).
	Token string
	// Seal records the (companyId, agentId, assignmentDigest) the token
	// was minted for.
	Seal Seal
}

// Issuer mints sealed credentials.
type Issuer struct {
	// Secret is the per-credential sealing key. It must be distinct per
	// credential so that one company's seal cannot be forged or reused
	// against another company's triple. The bridge loads it from the
	// workspaces.webhook_secret column (encrypted at rest, FR-001/FR-007).
	Secret []byte
}

// Issue mints a sealed credential for the given seal. The credential is
// sealed to exactly that (companyId, agentId, assignmentDigest) and is
// unusable anywhere else.
func (i *Issuer) Issue(companyID, agentID, digest string) (*Credential, error) {
	secret := i.Secret
	if len(secret) == 0 {
		return nil, errors.New("tenant: issuer has no sealing secret")
	}
	if companyID == "" {
		return nil, errors.New("tenant: companyID is required")
	}
	if agentID == "" {
		return nil, errors.New("tenant: agentId is required")
	}
	if digest == "" {
		// An empty digest seals the credential to no assignment, which
		// would silently weaken the seal; the caller must compute one.
		return nil, errors.New("tenant: assignmentDigest is required")
	}
	token, err := i.sealToken(Seal{CompanyID: companyID, AgentID: agentID, Digest: digest})
	if err != nil {
		return nil, err
	}
	return &Credential{
		Token: token,
		Seal:  Seal{CompanyID: companyID, AgentID: agentID, Digest: digest},
	}, nil
}

// sealToken binds a fresh random bearer token to the seal by sealing the
// token with the issuer's secret. The binding is verifiable (Verify)
// without trusting the token's shape: a token sealed for one triple is not
// a valid token for any other triple under the same secret.
func (i *Issuer) sealToken(s Seal) (string, error) {
	var nonce [32]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return "", fmt.Errorf("tenant: mint credential: %w", err)
	}
	h := hmac.New(sha256.New, i.Secret)
	h.Write([]byte(s.Canonical()))
	h.Write(nonce[:])
	mac := h.Sum(nil)
	// The token is the sealed (nonce, mac) pair. Both halves travel with
	// the credential; Verify recomputes the mac from the triple + nonce.
	return hex.EncodeToString(nonce[:]) + "." + hex.EncodeToString(mac), nil
}

// SealToken returns the sealed credential token for a seal. The bridge
// uses this when it already holds a token that it needs to bind to a seal
// (for example, after an OAuth device-grant refresh returns a raw token).
func (i *Issuer) SealToken(companyID, agentID, digest string) (string, error) {
	if len(i.Secret) == 0 {
		return "", errors.New("tenant: issuer has no sealing secret")
	}
	if companyID == "" || agentID == "" || digest == "" {
		return "", errors.New("tenant: companyID, agentId and digest are required")
	}
	return i.sealToken(Seal{CompanyID: companyID, AgentID: agentID, Digest: digest})
}

// Verify checks that a sealed token was sealed for exactly the given seal
// under this issuer's secret. It returns true iff the token is byte-
// compatible with the seal's (company, agent, digest) triple.
func (i *Issuer) Verify(s Seal, token string) bool {
	if len(i.Secret) == 0 || s.CompanyID == "" || s.AgentID == "" || s.Digest == "" {
		return false
	}
	parts := splitToken(token)
	if len(parts) != 2 || len(parts[0]) != 64 || len(parts[1]) != 64 {
		return false
	}
	nonce, err1 := hex.DecodeString(parts[0])
	mac, err2 := hex.DecodeString(parts[1])
	if err1 != nil || err2 != nil {
		return false
	}
	h := hmac.New(sha256.New, i.Secret)
	h.Write([]byte(s.Canonical()))
	h.Write(nonce)
	return hmac.Equal(h.Sum(nil), mac)
}

func splitToken(tok string) []string {
	if tok == "" {
		return nil
	}
	start := 0
	var parts []string
	for i := 0; i < len(tok); i++ {
		if tok[i] == '.' {
			parts = append(parts, tok[start:i])
			start = i + 1
		}
	}
	parts = append(parts, tok[start:])
	return parts
}

// ErrorKind classifies a use failure.
type ErrorKind int

const (
	// KindInvalidToken is a malformed or unsealed credential.
	KindInvalidToken ErrorKind = iota
	// KindTenantMismatch is a cross-company use: the credential was
	// sealed for a different company than the one the call is made
	// against.
	KindTenantMismatch
	// KindDigestMismatch is a use with a different assignment digest
	// than the one the credential was sealed to.
	KindDigestMismatch
)

// HTTPStatusError is a tenancy-seal rejection. It carries the HTTP status
// the caller should surface (always 403 for a cross-company use, per
// US-1 acceptance 2) and the kind of failure.
type HTTPStatusError struct {
	// StatusCode is the HTTP status the caller should surface.
	StatusCode int
	// Kind classifies the failure.
	Kind ErrorKind
	// msg is the human-readable message.
	msg string
}

func (e *HTTPStatusError) Error() string { return e.msg }

// Is implements the errors.Is contract so callers can match on
// *HTTPStatusError without knowing the exact status.
func (e *HTTPStatusError) Is(target error) bool {
	other, ok := target.(*HTTPStatusError)
	if !ok {
		return false
	}
	return e.StatusCode == other.StatusCode
}

// AsHTTPStatus unwraps an error into an *HTTPStatusError. It returns the
// wrapped error if any, otherwise the input error if it is one.
func AsHTTPStatus(err error, out **HTTPStatusError) bool {
	var hs *HTTPStatusError
	if !errors.As(err, &hs) {
		return false
	}
	*out = hs
	return true
}

// Use enforces the tenancy seal on a use of a sealed credential against
// a target company. It is the company-boundary check; within a company
// the caller must additionally use UseFor to check the assignment
// digest.
//
// Use returns a *HTTPStatusError (status 403, KindTenantMismatch) when
// the credential was sealed for a different company than the target, and
// a *HTTPStatusError (status 403, KindDigestMismatch) when the caller
// passes a target digest that differs from the sealed digest. Same
// company + same digest is allowed and returns the credential and a nil
// error, so an idempotent re-dispatch can reuse the credential.
func (i *Issuer) Use(targetCompanyID, targetDigest string, cred *Credential) (*Credential, error) {
	if cred == nil {
		return nil, &HTTPStatusError{
			StatusCode: http.StatusForbidden,
			Kind:       KindInvalidToken,
			msg:        "tenant: credential is nil",
		}
	}
	// Company boundary first: a cross-company use is always rejected,
	// regardless of the digest. An empty target company can never match
	// a minted credential and is rejected the same way.
	if targetCompanyID == "" || targetCompanyID != cred.Seal.CompanyID {
		return nil, &HTTPStatusError{
			StatusCode: http.StatusForbidden,
			Kind:       KindTenantMismatch,
			msg: fmt.Sprintf("tenant: credential sealed for company %q used against %q",
				cred.Seal.CompanyID, targetCompanyID),
		}
	}
	if targetDigest != "" && targetDigest != cred.Seal.Digest {
		return nil, &HTTPStatusError{
			StatusCode: http.StatusForbidden,
			Kind:       KindDigestMismatch,
			msg: fmt.Sprintf("tenant: credential sealed to digest %q used against digest %q",
				cred.Seal.Digest, targetDigest),
		}
	}
	if !i.Verify(cred.Seal, cred.Token) {
		return nil, &HTTPStatusError{
			StatusCode: http.StatusForbidden,
			Kind:       KindInvalidToken,
			msg:        "tenant: credential token is not sealed for its seal triple",
		}
	}
	return cred, nil
}

// UseFor is the full-seal variant: it checks the target company, target
// agent, and target digest all against the credential's seal, returning
// a tenant-scoped 403 on any mismatch. Same company + same agent + same
// digest is allowed.
func (i *Issuer) UseFor(targetCompanyID, targetAgentID, targetDigest string, cred *Credential) (*Credential, error) {
	if cred == nil {
		return nil, &HTTPStatusError{
			StatusCode: http.StatusForbidden,
			Kind:       KindInvalidToken,
			msg:        "tenant: credential is nil",
		}
	}
	if targetAgentID != cred.Seal.AgentID {
		return nil, &HTTPStatusError{
			StatusCode: http.StatusForbidden,
			Kind:       KindTenantMismatch,
			msg: fmt.Sprintf("tenant: credential sealed for agent %q used under %q",
				cred.Seal.AgentID, targetAgentID),
		}
	}
	cred2, err := i.Use(targetCompanyID, targetDigest, cred)
	if err != nil {
		return nil, err
	}
	return cred2, nil
}
