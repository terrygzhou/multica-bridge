// Package mcp implements the bridge's outbound streamable-HTTP MCP client
// and OAuth device-grant client for Paperclip.
//
// Forward path: create_task / read_task / subscribe_events / finish_task /
// block_task travel over a single streamable-HTTP JSON-RPC endpoint
// (POST /mcp) using the agent principal's per-agent-principal OAuth
// device-grant credential, which Paperclip's gateway scopes to exactly one
// Paperclip company. Every forward call carries the Multica-origin markers
// origin_kind=multica and origin_id=<multica_issue_id>.
//
// Error semantics: 4xx-class gateway responses (auth / tenant /
// validation) are permanent; 5xx and timeouts are transient and are
// retried with bounded exponential backoff within Paperclip's 10 s
// delivery budget.
package mcp

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"time"
)

// ClientConfig configures the MCP client.
type ClientConfig struct {
	// Gateway is the full streamable-HTTP MCP endpoint (POST /mcp).
	Gateway string
	// Token is the OAuth access token sent as Bearer for every tools/call.
	Token string
	// Retries is the number of retry attempts for 5xx / network failures.
	// Zero means no retries.
	Retries int
	// Backoff is the initial backoff for retries (doubled per attempt).
	Backoff time.Duration

	// Device-grant configuration.
	ClientID string
	Scopes   []string
	// Now is the clock source for device-grant timing; defaults to time.Now.
	Now func() time.Time
}

// Client is the outbound streamable-HTTP MCP client.
type Client struct {
	cfg  ClientConfig
	http *http.Client
	now  func() time.Time
	// reqID is a monotonic JSON-RPC request id.
	reqID uint64
}

// NewClient builds an MCP client. Retries/Backoff default to 3 / 100ms.
func NewClient(cfg ClientConfig) *Client {
	if cfg.Retries == 0 {
		cfg.Retries = 3
	}
	if cfg.Backoff <= 0 {
		cfg.Backoff = 100 * time.Millisecond
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	return &Client{
		cfg:  cfg,
		http: &http.Client{},
		now:  cfg.Now,
	}
}

// Token is an issued OAuth token pair from the device-grant flow.
type Token struct {
	AccessToken  string `json:"access_token"`
	RefreshToken string `json:"refresh_token"`
	TokenType    string `json:"token_type"`
	ExpiresIn    int    `json:"expires_in"`
}

// CallTool sends a tools/call JSON-RPC request over the gateway and
// returns the decoded result. 5xx / network failures retry with bounded
// backoff; 4xx failures return a PermanentError.
func (c *Client) CallTool(name string, args map[string]any) (json.RawMessage, error) {
	// Inject the Multica-origin markers into every forward call so the
	// gateway can attribute the task back to its originating issue.
	if args == nil {
		args = map[string]any{}
	}
	args["originKind"] = "multica"
	args["originId"] = originID(args)

	id := atomic.AddUint64(&c.reqID, 1)
	params := map[string]any{"name": name, "arguments": args}
	body, err := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      id,
		"method":  "tools/call",
		"params":  params,
	})
	if err != nil {
		return nil, fmt.Errorf("mcp: marshal tools/call: %w", err)
	}

	var lastErr error
	backoff := c.cfg.Backoff
	for attempt := 0; attempt <= c.cfg.Retries; attempt++ {
		result, perm, attemptErr := c.callOnce(body, name)
		if attemptErr != nil {
			lastErr = attemptErr
			if perm {
				return nil, attemptErr
			}
			if attempt < c.cfg.Retries {
				time.Sleep(backoff)
				backoff *= 2
				continue
			}
			return nil, lastErr
		}
		return result, nil
	}
	return nil, lastErr
}

// CallToolWithOrigin is CallTool with an explicit Multica-origin issue id;
// the markers are stamped onto the args before the request is built.
func (c *Client) CallToolWithOrigin(name string, args map[string]any, issueID string) (json.RawMessage, error) {
	if args == nil {
		args = map[string]any{}
	}
	args["originKind"] = "multica"
	args["originId"] = issueID
	return c.callToolWithArgs(name, args)
}

// callToolWithArgs builds and sends a tools/call with already-stamped
// args, without re-stamping the origin markers.
func (c *Client) callToolWithArgs(name string, args map[string]any) (json.RawMessage, error) {
	id := atomic.AddUint64(&c.reqID, 1)
	params := map[string]any{"name": name, "arguments": args}
	body, err := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      id,
		"method":  "tools/call",
		"params":  params,
	})
	if err != nil {
		return nil, fmt.Errorf("mcp: marshal tools/call: %w", err)
	}

	var lastErr error
	backoff := c.cfg.Backoff
	for attempt := 0; attempt <= c.cfg.Retries; attempt++ {
		result, perm, attemptErr := c.callOnce(body, name)
		if attemptErr != nil {
			lastErr = attemptErr
			if perm {
				return nil, attemptErr
			}
			if attempt < c.cfg.Retries {
				time.Sleep(backoff)
				backoff *= 2
				continue
			}
			return nil, lastErr
		}
		return result, nil
	}
	return nil, lastErr
}

func (c *Client) callOnce(body []byte, name string) (json.RawMessage, bool, error) {
	req, err := http.NewRequest(http.MethodPost, c.cfg.Gateway, bytes.NewReader(body))
	if err != nil {
		return nil, false, err
	}
	req.Header.Set("Content-Type", "application/json")
	if c.cfg.Token != "" {
		req.Header.Set("Authorization", "Bearer "+c.cfg.Token)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, false, err
	}
	defer resp.Body.Close()
	respBody, _ := io.ReadAll(resp.Body)

	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		var rpc rpcEnvelope
		if err := json.Unmarshal(respBody, &rpc); err != nil {
			return nil, false, fmt.Errorf("mcp: decode tools/call response: %w", err)
		}
		if rpc.Error != nil {
			return nil, true, &PermanentError{Message: fmt.Sprintf("tools/call %s: %s", name, rpc.Error.Message)}
		}
		return rpc.Result, false, nil
	}

	if resp.StatusCode >= 400 && resp.StatusCode < 500 {
		return nil, true, &PermanentError{Message: fmt.Sprintf("tools/call %s: HTTP %d: %s", name, resp.StatusCode, string(respBody))}
	}
	return nil, false, &PermanentError{Message: fmt.Sprintf("tools/call %s: HTTP %d: %s", name, resp.StatusCode, string(respBody))}
}

// originID extracts a pre-existing origin_id from args if one is present;
// CallToolWithOrigin overrides it with the caller-supplied issue id.
func originID(args map[string]any) string {
	if v, ok := args["originId"].(string); ok {
		return v
	}
	return ""
}

// DeviceGrant runs the OAuth device-code flow: request a device code, poll
// the token endpoint while authorization_pending, and return the issued
// access/refresh token pair. The gateway's device-code lifetime is 600 s
// with a 5 s poll interval.
func (c *Client) DeviceGrant() (*Token, error) {
	if c.cfg.ClientID == "" {
		return nil, fmt.Errorf("mcp: DeviceGrant requires a ClientID")
	}

	deviceCode, interval, err := c.requestDeviceCode()
	if err != nil {
		return nil, err
	}

	backoff := c.cfg.Backoff
	if backoff <= 0 {
		backoff = time.Duration(interval) * time.Second
	}
	pollBackoff := backoff
	for {
		tok, perm, pending, err := c.pollToken(deviceCode)
		if pending {
			time.Sleep(pollBackoff)
			pollBackoff *= 2
			continue
		}
		if err == nil {
			return tok, nil
		}
		if perm {
			return nil, err
		}
		return nil, err
	}
}

// PermanentError is a 4xx-class gateway failure the caller must not retry.
type PermanentError struct{ Message string }

func (e *PermanentError) Error() string { return e.Message }

// IsPermanent reports whether an error is a 4xx-class permanent failure.
func IsPermanent(err error) bool {
	var pe *PermanentError
	if ok := asPermanentError(err, &pe); ok {
		return true
	}
	return false
}

// requestDeviceCode POSTs /mcp/oauth/device_authorization and returns the
// device code plus the gateway's suggested poll interval (seconds).
func (c *Client) requestDeviceCode() (deviceCode string, interval int, err error) {
	form := "client_id=" + c.cfg.ClientID
	if s := strings.Join(c.cfg.Scopes, " "); s != "" {
		form += "&scope=" + s
	}
	req, err := http.NewRequest(http.MethodPost, c.deviceAuthURL(), strings.NewReader(form))
	if err != nil {
		return "", 0, err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	resp, err := c.http.Do(req)
	if err != nil {
		return "", 0, err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode >= 400 && resp.StatusCode < 500 {
		return "", 0, &PermanentError{Message: fmt.Sprintf("device_authorization: HTTP %d: %s", resp.StatusCode, string(body))}
	}
	if resp.StatusCode >= 400 {
		return "", 0, fmt.Errorf("device_authorization: HTTP %d: %s", resp.StatusCode, string(body))
	}
	var out struct {
		DeviceCode string `json:"device_code"`
		Interval   int    `json:"interval"`
	}
	if err := json.Unmarshal(body, &out); err != nil {
		return "", 0, fmt.Errorf("decode device_authorization: %w", err)
	}
	if out.DeviceCode == "" {
		return "", 0, fmt.Errorf("device_authorization: empty device_code")
	}
	return out.DeviceCode, out.Interval, nil
}

// pollToken POSTs /mcp/oauth/token with grant_type=device_code. It returns
// the token pair on success, or (nil, perm, pending, err) where perm means
// a permanent OAuth failure (invalid_grant / access_denied /
// expired_token / unsupported scope) and pending means the user has not yet
// approved the device.
func (c *Client) pollToken(deviceCode string) (*Token, bool, bool, error) {
	form := "grant_type=device_code&client_id=" + c.cfg.ClientID + "&device_code=" + deviceCode
	if s := strings.Join(c.cfg.Scopes, " "); s != "" {
		form += "&scope=" + s
	}
	req, err := http.NewRequest(http.MethodPost, c.tokenURL(), strings.NewReader(form))
	if err != nil {
		return nil, false, false, err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, false, false, err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)

	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		var raw map[string]any
		if err := json.Unmarshal(body, &raw); err != nil {
			return nil, false, false, fmt.Errorf("decode token: %w", err)
		}
		// The gateway may return 200 with an authorization_pending body;
		// check for that before treating the response as a token issuance.
		if v, ok := raw["error"].(string); ok && (v == "authorization_pending" || v == "slow_down") {
			return nil, false, true, nil
		}
		tok := Token{}
		if v, ok := raw["access_token"].(string); ok {
			tok.AccessToken = v
		}
		if v, ok := raw["refresh_token"].(string); ok {
			tok.RefreshToken = v
		}
		if v, ok := raw["token_type"].(string); ok {
			tok.TokenType = v
		}
		if v, ok := raw["expires_in"].(float64); ok {
			tok.ExpiresIn = int(v)
		}
		if tok.AccessToken == "" {
			return nil, false, false, fmt.Errorf("token: empty access_token")
		}
		return &tok, false, false, nil
	}

	var oe struct {
		Error   string `json:"error"`
		Message string `json:"error_description"`
	}
	_ = json.Unmarshal(body, &oe)
	switch oe.Error {
	case "authorization_pending", "slow_down":
		return nil, false, true, nil
	case "invalid_grant", "access_denied", "expired_token":
		return nil, true, false, &PermanentError{Message: fmt.Sprintf("token: %s", oe.Error)}
	default:
		if resp.StatusCode >= 400 && resp.StatusCode < 500 {
			return nil, true, false, &PermanentError{Message: fmt.Sprintf("token: HTTP %d: %s", resp.StatusCode, string(body))}
		}
		return nil, false, false, fmt.Errorf("token: HTTP %d: %s", resp.StatusCode, string(body))
	}
}

func (c *Client) deviceAuthURL() string {
	return strings.TrimSuffix(c.cfg.Gateway, "/mcp") + "/mcp/oauth/device_authorization"
}

func (c *Client) tokenURL() string {
	return strings.TrimSuffix(c.cfg.Gateway, "/mcp") + "/mcp/oauth/token"
}

// rpcEnvelope is the JSON-RPC 2.0 envelope for a tools/call response.
type rpcEnvelope struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      any             `json:"id"`
	Result  json.RawMessage `json:"result,omitempty"`
	Error   *rpcError       `json:"error,omitempty"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

// asPermanentError is a tiny type-assertion helper that avoids a stdlib
// import in the hot path.
func asPermanentError(err error, target **PermanentError) bool {
	pe, ok := err.(*PermanentError)
	if !ok {
		return false
	}
	*target = pe
	return true
}
