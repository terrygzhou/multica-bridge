package mcp

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// --- test doubles -------------------------------------------------------

// jsonRPC is the minimal JSON-RPC 2.0 envelope the streamable-HTTP gateway
// speaks for tools/call.
type jsonRPC struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      any             `json:"id"`
	Method  string          `json:"method,omitempty"`
	Params  json.RawMessage `json:"params,omitempty"`
	Result  json.RawMessage `json:"result,omitempty"`
	Error   *jsonRPCError   `json:"error,omitempty"`
}

type jsonRPCError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

// stubGateway emulates Paperclip's public MCP streamable-HTTP endpoint plus
// the OAuth device-grant endpoints (POST /mcp/oauth/device_authorization,
// POST /mcp/oauth/token). It records every tools/call for assertions and
// lets tests script per-tool results and HTTP-level failures.
type stubGateway struct {
	// Per-tool scripted results: tool name -> result payload (encoded JSON).
	results map[string]json.RawMessage
	// Per-call override: index (0-based across all tools/call requests) ->
	// {status, body} to return; a zero status falls through to the scripted
	// per-tool result.
	calls []stubCall
	// seenCalls records every tools/call the gateway handled.
	seenCalls []SeenCall
	// First-call authz failure, applied to call #0 before per-index scripts.
	firstAuthzStatus int
	firstAuthzBody   string
	// Device grant behaviour, keyed by device code; pending = number of
	// token-endpoint polls that must return authorization_pending.
	deviceGrant map[string]deviceGrantScript
	// tokenIssued counts successful token issuances from the stub.
	tokenIssued int64
}

type stubCall struct {
	status int
	body   string
}

type SeenCall struct {
	Tool   string
	Params json.RawMessage
}

type deviceGrantScript struct {
	pending int
}

// --- helpers ------------------------------------------------------------

func formKey(raw, key string) string {
	for _, part := range strings.Split(raw, "&") {
		kv := strings.SplitN(part, "=", 2)
		if len(kv) == 2 && kv[0] == key {
			return kv[1]
		}
	}
	return ""
}

// newStubGateway builds the stub under /mcp (tools/call) and /mcp/oauth/*
// (device grant), returning its base URL.
func newStubGateway(t *testing.T, gw *stubGateway) string {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc("/mcp", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		if r.Header.Get("Authorization") == "" {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"error":"invalid_token"}`))
			return
		}
		body, _ := io.ReadAll(r.Body)
		var req jsonRPC
		if err := json.Unmarshal(body, &req); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if req.Method != "tools/call" {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"error":"unknown method"}`))
			return
		}
		var params struct {
			Name      string          `json:"name"`
			Arguments json.RawMessage `json:"arguments"`
		}
		_ = json.Unmarshal(req.Params, &params)

		idx := len(gw.seenCalls)
		gw.seenCalls = append(gw.seenCalls, SeenCall{Tool: params.Name, Params: params.Arguments})

		if idx < len(gw.calls) && gw.calls[idx].status != 0 {
			w.WriteHeader(gw.calls[idx].status)
			_, _ = w.Write([]byte(gw.calls[idx].body))
			return
		}
		if idx == 0 && gw.firstAuthzStatus != 0 {
			w.WriteHeader(gw.firstAuthzStatus)
			_, _ = w.Write([]byte(gw.firstAuthzBody))
			return
		}
		res := gw.results[params.Name]
		if res == nil {
			res = json.RawMessage(`{}`)
		}
		out := jsonRPC{JSONRPC: "2.0", ID: req.ID, Result: res}
		b, _ := json.Marshal(out)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(b)
	})

	if gw.deviceGrant != nil {
		state := map[string]int{} // device_code -> pending polls remaining
		mux.HandleFunc("/mcp/oauth/device_authorization", func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodPost {
				w.WriteHeader(http.StatusMethodNotAllowed)
				return
			}
			// Unsupported scopes are rejected exactly like the gateway.
			body, _ := io.ReadAll(r.Body)
			if s := formKey(string(body), "scope"); s == "paperclip:admin" {
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"error":"invalid_scope","error_description":"Unsupported Paperclip scope."}`))
				return
			}
			deviceCode := "pcmcp_device_test"
			pending := 0
			for code, script := range gw.deviceGrant {
				deviceCode = code
				pending = script.pending
				break
			}
			state[deviceCode] = pending
			out := map[string]any{
				"device_code":               deviceCode,
				"user_code":                 "ABCD-EFGH",
				"verification_uri":          "http://paperclip.local/mcp/device",
				"verification_uri_complete": "http://paperclip.local/mcp/device?uc=ABCD-EFGH",
				"expires_in":                600,
				"interval":                  5,
			}
			b, _ := json.Marshal(out)
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write(b)
		})
		mux.HandleFunc("/mcp/oauth/token", func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodPost {
				w.WriteHeader(http.StatusMethodNotAllowed)
				return
			}
			body, _ := io.ReadAll(r.Body)
			raw := string(body)
			if formKey(raw, "grant_type") != "device_code" {
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"error":"unsupported_grant_type"}`))
				return
			}
			deviceCode := formKey(raw, "device_code")
			next, ok := state[deviceCode]
			if !ok {
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"error":"invalid_grant","error_description":"Unknown device code."}`))
				return
			}
			if next > 0 {
				state[deviceCode] = next - 1
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"error":"authorization_pending"}`))
				return
			}
			atomic.AddInt64(&gw.tokenIssued, 1)
			out := map[string]any{
				"access_token":  "pcat_access",
				"refresh_token": "pcrt_refresh",
				"token_type":    "Bearer",
				"expires_in":    900,
			}
			b, _ := json.Marshal(out)
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write(b)
		})
	}
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv.URL
}

// --- tests --------------------------------------------------------------

// TestToolsCallRoundTrip is the core seam: the client sends a JSON-RPC
// tools/call over streamable-HTTP, the stub gateway returns the scripted
// result, and the client decodes it back to a tool payload.
func TestToolsCallRoundTrip(t *testing.T) {
	gw := &stubGateway{results: map[string]json.RawMessage{
		"read_task": json.RawMessage(`{"taskId":"pct_1","status":"done","summary":"done summary","deliverableRef":{"branch":"multica/1","commit":"sha256:abc"},"statusVersion":7}`),
	}}
	url := newStubGateway(t, gw)

	c := NewClient(ClientConfig{Gateway: url + "/mcp", Token: "pcat_access"})
	res, err := c.CallTool("read_task", map[string]any{"taskId": "pct_1"})
	if err != nil {
		t.Fatalf("CallTool(read_task): %v", err)
	}
	got := map[string]any{}
	_ = json.Unmarshal(res, &got)
	if got["taskId"] != "pct_1" || got["status"] != "done" {
		t.Errorf("read_task result = %v, want taskId=pct_1 status=done", got)
	}
	if len(gw.seenCalls) != 1 || gw.seenCalls[0].Tool != "read_task" {
		t.Errorf("gateway saw %+v, want one read_task call", gw.seenCalls)
	}
}

// TestToolsCall4xxPermanent verifies a 4xx (e.g. 401 bad token) is
// reported as a permanent error with no retry.
func TestToolsCall4xxPermanent(t *testing.T) {
	gw := &stubGateway{}
	gw.firstAuthzStatus = http.StatusUnauthorized
	gw.firstAuthzBody = `{"error":"invalid_token"}`
	url := newStubGateway(t, gw)

	c := NewClient(ClientConfig{Gateway: url + "/mcp", Token: "pcat_access"})
	_, err := c.CallTool("read_task", map[string]any{"taskId": "pct_1"})
	if err == nil {
		t.Fatal("expected error on 401")
	}
	if !IsPermanent(err) {
		t.Errorf("401 must be permanent, got %v", err)
	}
	if len(gw.seenCalls) != 1 {
		t.Errorf("attempts = %d, want 1 (no retry on 4xx)", len(gw.seenCalls))
	}
}

// TestToolsCall5xxRetry verifies bounded retry with backoff for 5xx,
// succeeding on recovery.
func TestToolsCall5xxRetry(t *testing.T) {
	gw := &stubGateway{
		results: map[string]json.RawMessage{
			"create_task": json.RawMessage(`{"taskId":"pct_new"}`),
		},
		calls: []stubCall{{status: 503, body: `{"error":"temporarily_unavailable"}`}},
	}
	url := newStubGateway(t, gw)

	c := NewClient(ClientConfig{
		Gateway: url + "/mcp",
		Token:   "pcat_access",
		Retries: 2,
		Backoff: 5 * time.Millisecond,
	})
	res, err := c.CallTool("create_task", map[string]any{"projectId": "prj_1"})
	if err != nil {
		t.Fatalf("CallTool(create_task): %v", err)
	}
	got := map[string]any{}
	_ = json.Unmarshal(res, &got)
	if got["taskId"] != "pct_new" {
		t.Errorf("create_task result = %v, want taskId=pct_new", got)
	}
	if len(gw.seenCalls) != 2 {
		t.Errorf("attempts = %d, want 2 (one 503 + one success)", len(gw.seenCalls))
	}
}

// TestCallToolOriginMarkers verifies the forward path carries the
// Multica-origin markers (origin_kind=multica, origin_id=<issue>) in
// create_task calls, per the MCP forward contract.
func TestCallToolOriginMarkers(t *testing.T) {
	gw := &stubGateway{results: map[string]json.RawMessage{
		"create_task": json.RawMessage(`{"taskId":"pct_new"}`),
	}}
	url := newStubGateway(t, gw)

	c := NewClient(ClientConfig{Gateway: url + "/mcp", Token: "pcat_access"})
	_, err := c.CallToolWithOrigin("create_task", map[string]any{"projectId": "prj_1", "title": "Fix bug"}, "issue_42")
	if err != nil {
		t.Fatalf("CallToolWithOrigin: %v", err)
	}
	if len(gw.seenCalls) != 1 {
		t.Fatalf("gateway saw %d calls, want 1", len(gw.seenCalls))
	}
	var args map[string]any
	_ = json.Unmarshal(gw.seenCalls[0].Params, &args)
	if args["originKind"] != "multica" || args["originId"] != "issue_42" {
		t.Errorf("origin markers not on the wire: %+v", args)
	}
}

// TestDeviceGrantFlow walks the full device-grant: request a device code,
// poll the token endpoint while pending, then collect the token pair.
func TestDeviceGrantFlow(t *testing.T) {
	gw := &stubGateway{deviceGrant: map[string]deviceGrantScript{"pcmcp_device_test": {pending: 2}}}
	url := newStubGateway(t, gw)

	c := NewClient(ClientConfig{
		Gateway:  url + "/mcp",
		ClientID: "pc_client_1",
		Scopes:   []string{"paperclip:read", "paperclip:write"},
		Backoff:  5 * time.Millisecond,
	})
	tok, err := c.DeviceGrant()
	if err != nil {
		t.Fatalf("DeviceGrant: %v", err)
	}
	if tok.AccessToken != "pcat_access" || tok.RefreshToken != "pcrt_refresh" {
		t.Errorf("token pair = %+v, want pcat_access/pcrt_refresh", tok)
	}
	if n := atomic.LoadInt64(&gw.tokenIssued); n != 1 {
		t.Errorf("token endpoint issued %d tokens, want 1", n)
	}
}

// TestDeviceGrantInvalidScope verifies the client surfaces an OAuth scope
// rejection as a permanent error without hammering the token endpoint.
func TestDeviceGrantInvalidScope(t *testing.T) {
	gw := &stubGateway{deviceGrant: map[string]deviceGrantScript{"pcmcp_device_test": {}}}
	url := newStubGateway(t, gw)

	c := NewClient(ClientConfig{
		Gateway:  url + "/mcp",
		ClientID: "pc_client_1",
		Scopes:   []string{"paperclip:admin"},
		Backoff:  5 * time.Millisecond,
	})
	_, err := c.DeviceGrant()
	if err == nil {
		t.Fatal("expected error for unsupported scope, got nil")
	}
	if !IsPermanent(err) {
		t.Errorf("invalid_scope must be permanent, got %v", err)
	}
}

// TestIsPermanent sanity-checks the exported classifier.
func TestIsPermanent(t *testing.T) {
	if IsPermanent(errors.New("x")) {
		t.Error("plain errors must not be permanent")
	}
	pe := &PermanentError{Message: "bad token"}
	if !IsPermanent(pe) {
		t.Error("PermanentError must classify as permanent")
	}
	_ = fmt.Sprintf
}
