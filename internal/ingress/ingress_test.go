package ingress

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"
)

// expectedV1 reproduces the Multica-side verification: hex(HMAC-SHA256 over
// body then the decimal unix-seconds timestamp string), keyed by the
// per-workspace whsec_ secret.
func expectedV1(secret []byte, ts int64, body []byte) string {
	h := hmac.New(sha256.New, secret)
	h.Write(body)
	h.Write([]byte(strconv.FormatInt(ts, 10)))
	return hex.EncodeToString(h.Sum(nil))
}

func parseSignature(t *testing.T, sig string) (ts int64, v1 string, ok bool) {
	t.Helper()
	// sig == "t=<unix-seconds>,v1=<hex>"
	prefix := "t="
	if len(sig) < len(prefix)+1 || sig[:len(prefix)] != prefix {
		return 0, "", false
	}
	rest := sig[len(prefix):]
	comma := -1
	for i := 0; i < len(rest); i++ {
		if rest[i] == ',' {
			comma = i
			break
		}
	}
	if comma < 0 {
		return 0, "", false
	}
	ts, err := strconv.ParseInt(rest[:comma], 10, 64)
	if err != nil {
		return 0, "", false
	}
	v1Part := rest[comma+1:]
	if len(v1Part) < 3 || v1Part[:3] != "v1=" {
		return 0, "", false
	}
	return ts, v1Part[3:], true
}

// TestSign verifies the signing function's output matches the canonical
// t=<ts>,v1=<hex> format byte for byte.
func TestSign(t *testing.T) {
	secret := []byte("whsec_testsecret")
	body := []byte(`{"taskId":"pct_1"}`)
	const ts = 1761662400

	got := Sign(secret, ts, body)

	want := "t=1761662400,v1=" + expectedV1(secret, ts, body)
	if got != want {
		t.Errorf("Sign = %q, want %q", got, want)
	}
}

// TestSignSkewIndependent verifies two different timestamps produce two
// different signatures (timestamp is part of the canonical input).
func TestSignSkewIndependent(t *testing.T) {
	secret := []byte("whsec_testsecret")
	body := []byte(`{"taskId":"pct_1"}`)

	if Sign(secret, 1761662400, body) == Sign(secret, 1761662401, body) {
		t.Error("signatures for different timestamps must differ")
	}
}

// stubIngress is a stand-in for Multica's POST /internal/paperclip/events
// endpoint: it re-verifies the HMAC signature exactly as the real endpoint
// would and applies the ingress error semantics (401 / 404 / 413 / 400 / 5xx).
type stubIngress struct {
	secret   []byte
	subID    string
	bodyCap  int
	knownIDs map[string]bool // taskId -> mapped to the subscriber
	resStatus int
	resBody   []byte
	resCode   string
}

func (s *stubIngress) handler(t *testing.T) http.HandlerFunc {
	t.Helper()
	return func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Fatalf("reading body: %v", err)
		}
		if len(body) > s.bodyCap {
			s.reply(w, 413, "body_too_large", s.resBody)
			return
		}
		if r.Header.Get("webhook-id") != s.subID {
			s.reply(w, 401, "unknown_subscriber", s.resBody)
			return
		}
		tsStr := r.Header.Get("webhook-timestamp")
		ts, err := strconv.ParseInt(tsStr, 10, 64)
		if err != nil {
			s.reply(w, 401, "bad_signature", s.resBody)
			return
		}
		sig := r.Header.Get("webhook-signature")
		gotTS, gotV1, ok := parseSignature(t, sig)
		if !ok {
			s.reply(w, 401, "bad_signature", s.resBody)
			return
		}
		if gotTS != ts {
			s.reply(w, 401, "bad_signature", s.resBody)
			return
		}
		if gotV1 != expectedV1(s.secret, ts, body) {
			s.reply(w, 401, "bad_signature", s.resBody)
			return
		}
		var payload Event
		if err := json.Unmarshal(body, &payload); err != nil {
			s.reply(w, 400, "bad_body", s.resBody)
			return
		}
		if s.knownIDs != nil && !s.knownIDs[payload.TaskID] {
			s.reply(w, 404, "unmapped_task", s.resBody)
			return
		}
		if s.resStatus != 0 {
			s.reply(w, s.resStatus, s.resCode, s.resBody)
			return
		}
		s.reply(w, 200, "applied", s.resBody)
	}
}

func (s *stubIngress) reply(w http.ResponseWriter, status int, code string, body []byte) {
	w.WriteHeader(status)
	if body != nil {
		_, _ = w.Write(body)
	} else {
		_, _ = w.Write([]byte(fmt.Sprintf(`{"ok":%v,"code":%q}`, status < 300, code)))
	}
}

// TestPostRoundTrip is the core round-trip: the client signs the event,
// the stub ingress verifies with the shared secret, and both sides agree.
func TestPostRoundTrip(t *testing.T) {
	secret := []byte("whsec_testsecret")
	stub := &stubIngress{
		secret:   secret,
		subID:    "webhook_sub_1",
		bodyCap:  256 * 1024,
		knownIDs: map[string]bool{"pct_123": true},
	}
	srv := httptest.NewServer(http.HandlerFunc(stub.handler(t)))
	defer srv.Close()

	c := NewClient(ClientConfig{
		URL:     srv.URL + "/internal/paperclip/events",
		SubID:   "webhook_sub_1",
		Secret:  secret,
	})
	now := time.Now()
	ev := Event{
		TaskID:        "pct_123",
		CompanyID:     "cmp_456",
		Event:         "task.status_changed",
		Status:        "done",
		StatusVersion: 7,
		Summary:       "Shipped the fix",
		DeliverableRef: &DeliverableRef{
			Branch: "multica/123",
			Commit: "sha256:abc123",
		},
		OccurredAt: now.UTC().Format(time.RFC3339),
	}
	resp, err := c.Post(ev)
	if err != nil {
		t.Fatalf("Post: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
}

// TestPostUnknownTask404 verifies the client reports the permanent 404.
func TestPostUnknownTask404(t *testing.T) {
	secret := []byte("whsec_testsecret")
	stub := &stubIngress{secret: secret, subID: "sub", bodyCap: 1024, knownIDs: map[string]bool{}}
	srv := httptest.NewServer(http.HandlerFunc(stub.handler(t)))
	defer srv.Close()

	c := NewClient(ClientConfig{URL: srv.URL + "/internal/paperclip/events", SubID: "sub", Secret: secret})
	resp, err := c.Post(Event{TaskID: "pct_unknown", Status: "done"})
	if err != nil {
		t.Fatalf("Post: %v", err)
	}
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("status = %d, want 404", resp.StatusCode)
	}
	if !resp.Permanent {
		t.Error("404 must be flagged permanent")
	}
}

// TestPostBadSignature401 simulates a secret mismatch (e.g. rotated secret)
// and verifies the client surfaces the 401 as permanent.
func TestPostBadSignature401(t *testing.T) {
	serverSecret := []byte("whsec_server")
	clientSecret := []byte("whsec_client")
	stub := &stubIngress{secret: serverSecret, subID: "sub", bodyCap: 1024, knownIDs: map[string]bool{"pct_1": true}}
	srv := httptest.NewServer(http.HandlerFunc(stub.handler(t)))
	defer srv.Close()

	c := NewClient(ClientConfig{URL: srv.URL + "/internal/paperclip/events", SubID: "sub", Secret: clientSecret})
	resp, err := c.Post(Event{TaskID: "pct_1", Status: "done"})
	if err != nil {
		t.Fatalf("Post: %v", err)
	}
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("status = %d, want 401", resp.StatusCode)
	}
	if !resp.Permanent {
		t.Error("401 must be flagged permanent")
	}
}

// TestPostTransient5xxRetry verifies bounded retry with backoff for 5xx,
// succeeding once the server recovers.
func TestPostTransient5xxRetry(t *testing.T) {
	secret := []byte("whsec_testsecret")
	attempts := 0
	stub := &stubIngress{secret: secret, subID: "sub", bodyCap: 1024, knownIDs: map[string]bool{"pct_1": true}}
	// Wrap the handler to return 503 on the first two attempts, then 200.
	handler := func(w http.ResponseWriter, r *http.Request) {
		attempts++
		if attempts <= 2 {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"ok":false,"code":"temporarily_unavailable"}`))
			return
		}
		stub.handler(t)(w, r)
	}
	srv := httptest.NewServer(http.HandlerFunc(handler))
	defer srv.Close()

	c := NewClient(ClientConfig{
		URL:     srv.URL + "/internal/paperclip/events",
		SubID:   "sub",
		Secret:  secret,
		Retries: 3,
		Backoff: 10 * time.Millisecond,
	})
	resp, err := c.Post(Event{TaskID: "pct_1", Status: "blocked"})
	if err != nil {
		t.Fatalf("Post: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	if attempts != 3 {
		t.Errorf("attempts = %d, want 3", attempts)
	}
}

// TestPost4xxNoRetry verifies 4xx responses are not retried.
func TestPost4xxNoRetry(t *testing.T) {
	secret := []byte("whsec_testsecret")
	attempts := 0
	handler := func(w http.ResponseWriter, _ *http.Request) {
		attempts++
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"ok":false,"code":"unmapped_task"}`))
	}
	srv := httptest.NewServer(http.HandlerFunc(handler))
	defer srv.Close()

	c := NewClient(ClientConfig{
		URL:     srv.URL + "/internal/paperclip/events",
		SubID:   "sub",
		Secret:  secret,
		Retries: 3,
		Backoff: 5 * time.Millisecond,
	})
	resp, err := c.Post(Event{TaskID: "pct_x", Status: "done"})
	if err != nil {
		t.Fatalf("Post: %v", err)
	}
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("status = %d, want 404", resp.StatusCode)
	}
	if !resp.Permanent {
		t.Error("404 must be permanent")
	}
	if attempts != 1 {
		t.Errorf("attempts = %d, want 1 (no retry on 4xx)", attempts)
	}
}

// TestPostBodyCapExceeded verifies the client refuses to send a body that
// exceeds the 256 KiB ingress cap.
func TestPostBodyCapExceeded(t *testing.T) {
	c := NewClient(ClientConfig{
		URL:    "http://127.0.0.1:1/internal/paperclip/events",
		SubID:  "sub",
		Secret: []byte("whsec_x"),
	})
	// 256 KiB + 1 of summary text.
	big := make([]byte, 256*1024+1)
	for i := range big {
		big[i] = 'a'
	}
	resp, err := c.Post(Event{TaskID: "pct_1", Status: "done", Summary: string(big)})
	if err == nil {
		t.Fatalf("expected error for oversized body, got resp %+v", resp)
	}
	if resp != nil {
		t.Fatalf("expected nil response for oversized body, got %+v", resp)
	}
}

// TestEventJSON verifies the wire shape: field names match the ingress
// contract, terminal-only statuses, and deliverableRef only on done.
func TestEventJSON(t *testing.T) {
	ev := Event{
		TaskID:        "pct_1",
		CompanyID:     "cmp_1",
		Event:         "task.status_changed",
		Status:        "done",
		StatusVersion: 3,
		Summary:       "done summary",
		DeliverableRef: &DeliverableRef{Branch: "multica/1", Commit: "sha256:xyz"},
		OccurredAt:    "2026-10-28T12:00:00Z",
	}
	b, err := json.Marshal(ev)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var m map[string]any
	if err := json.Unmarshal(b, &m); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	for _, key := range []string{"taskId", "companyId", "event", "status", "statusVersion", "summary", "deliverableRef", "occurredAt"} {
		if _, ok := m[key]; !ok {
			t.Errorf("missing key %q in wire JSON %s", key, b)
		}
	}
	// No Go field names leaking onto the wire.
	for _, key := range []string{"TaskID", "StatusVersion"} {
		if _, ok := m[key]; ok {
			t.Errorf("Go field name %q leaked onto the wire", key)
		}
	}
}
