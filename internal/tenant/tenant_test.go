package tenant

import (
	"errors"
	"strings"
	"testing"
)

// newIssuer returns an Issuer with a fixed sealing secret for tests.
func newIssuer() *Issuer {
	return &Issuer{Secret: []byte("test-secret")}
}

// TestIssueSealsToCallerCompany verifies a minted credential carries its
// caller company and the assignment digest it was sealed to.
func TestIssueSealsToCallerCompany(t *testing.T) {
	issuer := newIssuer()
	cred, err := issuer.Issue("pc_co_acme", "ag_1", "digest-1")
	if err != nil {
		t.Fatalf("Issue: %v", err)
	}
	if cred.Seal.CompanyID != "pc_co_acme" {
		t.Errorf("Seal.CompanyID = %q, want pc_co_acme", cred.Seal.CompanyID)
	}
	if cred.Seal.AgentID != "ag_1" {
		t.Errorf("Seal.AgentID = %q, want ag_1", cred.Seal.AgentID)
	}
	if cred.Seal.Digest != "digest-1" {
		t.Errorf("Seal.Digest = %q, want digest-1", cred.Seal.Digest)
	}
	if !issuer.Verify(cred.Seal, cred.Token) {
		t.Error("Verify(cred.Seal, cred.Token) = false, want true")
	}
}

// TestUseCrossCompanyRejected is the tenancy-seal invariant (US-1
// acceptance 2): a credential minted for one company is rejected against
// another company, with a tenant-scoped 403.
func TestUseCrossCompanyRejected(t *testing.T) {
	issuer := newIssuer()
	cred, err := issuer.Issue("pc_co_acme", "ag_1", "digest-1")
	if err != nil {
		t.Fatalf("Issue: %v", err)
	}

	_, err = issuer.Use("pc_co_globex", "digest-1", cred)
	if err == nil {
		t.Fatal("Use across companies must be rejected, got nil error")
	}
	var hs *HTTPStatusError
	if !errors.As(err, &hs) {
		t.Fatalf("Use returned non-HTTP error: %v", err)
	}
	if hs.StatusCode != 403 {
		t.Errorf("cross-company Use status = %d, want 403", hs.StatusCode)
	}
	if hs.Kind != KindTenantMismatch {
		t.Errorf("cross-company Use kind = %v, want KindTenantMismatch", hs.Kind)
	}
	if !strings.Contains(err.Error(), "company") {
		t.Errorf("error should name the company mismatch: %v", err)
	}

	// The same credential remains valid for its mint company.
	if _, err := issuer.Use("pc_co_acme", "digest-1", cred); err != nil {
		t.Errorf("mint-company Use = %v, want nil", err)
	}
}

// TestUseSameCompanySameDigestReuse verifies the bridge may reuse the
// same credential for a repeat use of the identical assignment
// (idempotent re-dispatch), i.e. the seal keys on
// (companyId, agentId, assignmentDigest), not on the use-call.
func TestUseSameCompanySameDigestReuse(t *testing.T) {
	issuer := newIssuer()
	cred, err := issuer.Issue("pc_co_acme", "ag_1", "digest-1")
	if err != nil {
		t.Fatalf("Issue: %v", err)
	}

	if _, err := issuer.Use("pc_co_acme", "digest-1", cred); err != nil {
		t.Fatalf("first use: %v", err)
	}
	// Repeat: same company, same assignment digest.
	if _, err := issuer.Use("pc_co_acme", "digest-1", cred); err != nil {
		t.Errorf("same-company same-digest reuse must succeed, got %v", err)
	}
}

// TestUseDifferentDigestRejected guards the seal's third axis: a use for
// a different assignment digest is not what the credential was sealed
// to, so it is rejected (the caller must mint for that digest).
func TestUseDifferentDigestRejected(t *testing.T) {
	issuer := newIssuer()
	cred, err := issuer.Issue("pc_co_acme", "ag_1", "digest-1")
	if err != nil {
		t.Fatalf("Issue: %v", err)
	}
	_, err = issuer.UseFor("pc_co_acme", "ag_1", "digest-2", cred)
	if err == nil {
		t.Fatal("Use for a different assignment digest must be rejected")
	}
	var hs *HTTPStatusError
	if !errors.As(err, &hs) {
		t.Fatalf("UseFor returned non-HTTP error: %v", err)
	}
	if hs.StatusCode != 403 {
		t.Errorf("digest mismatch status = %d, want 403", hs.StatusCode)
	}
	if hs.Kind != KindDigestMismatch {
		t.Errorf("digest mismatch kind = %v, want KindDigestMismatch", hs.Kind)
	}
}

// TestUseForSameDigestAccepted is the positive twin of the digest check.
func TestUseForSameDigestAccepted(t *testing.T) {
	issuer := newIssuer()
	cred, err := issuer.Issue("pc_co_acme", "ag_1", "digest-1")
	if err != nil {
		t.Fatalf("Issue: %v", err)
	}
	if _, err := issuer.UseFor("pc_co_acme", "ag_1", "digest-1", cred); err != nil {
		t.Errorf("UseFor with the sealed digest must succeed, got %v", err)
	}
}

// TestUseMintCompanyMismatch is the cross-company case through UseFor,
// asserting the company check still wins when the digest also matches.
func TestUseMintCompanyMismatch(t *testing.T) {
	issuer := newIssuer()
	cred, err := issuer.Issue("pc_co_acme", "ag_1", "digest-1")
	if err != nil {
		t.Fatalf("Issue: %v", err)
	}
	_, err = issuer.UseFor("pc_co_globex", "ag_1", "digest-1", cred)
	if err == nil {
		t.Fatal("cross-company UseFor must be rejected")
	}
	var hs *HTTPStatusError
	if !errors.As(err, &hs) {
		t.Fatalf("UseFor returned non-HTTP error: %v", err)
	}
	if hs.StatusCode != 403 {
		t.Errorf("cross-company UseFor status = %d, want 403", hs.StatusCode)
	}
}

// TestUseNilCredentialRejected guards the nil-credential path.
func TestUseNilCredentialRejected(t *testing.T) {
	issuer := newIssuer()
	_, err := issuer.Use("pc_co_acme", "digest-1", nil)
	if err == nil {
		t.Fatal("Use(nil credential) must be rejected")
	}
	var hs *HTTPStatusError
	if !errors.As(err, &hs) || hs.Kind != KindInvalidToken {
		t.Errorf("Use(nil) error = %v, want *HTTPStatusError with KindInvalidToken", err)
	}
}

// TestVerifyRejectsCrossSeal guards that a token sealed for one triple
// does not verify under a different triple, even under the same secret.
func TestVerifyRejectsCrossSeal(t *testing.T) {
	issuer := newIssuer()
	cred, err := issuer.Issue("pc_co_acme", "ag_1", "digest-1")
	if err != nil {
		t.Fatalf("Issue: %v", err)
	}
	// Same company, different digest: the token must not verify.
	if issuer.Verify(Seal{CompanyID: "pc_co_acme", AgentID: "ag_1", Digest: "digest-2"}, cred.Token) {
		t.Error("Verify under a different digest must be false")
	}
	// Same digest, different company: the token must not verify.
	if issuer.Verify(Seal{CompanyID: "pc_co_globex", AgentID: "ag_1", Digest: "digest-1"}, cred.Token) {
		t.Error("Verify under a different company must be false")
	}
	// Same triple: the token must verify.
	if !issuer.Verify(cred.Seal, cred.Token) {
		t.Error("Verify under the exact seal must be true")
	}
}
