// Package ingress implements the Paperclip→Multica return path: on a
// terminal task event it HMAC-SHA256-signs the event and POSTs it to the
// Multica ingress endpoint POST /internal/paperclip/events.
//
// Signing follows Paperclip's event-webhook convention: the per-workspace
// whsec_ secret keys an HMAC-SHA256 over the canonical body followed by the
// decimal unix-seconds timestamp, and the wire format is
// t=<ts>,v1=<hex>. Multica verifies within a 10 s skew window, enforces a
// 256 KiB body cap, and accepts terminal statuses only
// (done | blocked | cancelled).
package ingress

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"time"

	"github.com/multica-ai/bridge/internal/health"
)

// MaxBodyBytes is the Multica ingress body cap (256 KiB). The client
// enforces it locally so an oversized event never leaves the process.
const MaxBodyBytes = 256 * 1024

// DeliverableRef is the identifier-only deliverable pointer present on a
// done terminal event (the bridge read-backs it via MCP before posting).
type DeliverableRef struct {
	Branch string `json:"branch"`
	Commit string `json:"commit"`
}

// Event is the terminal-status ingress body sent to Multica.
type Event struct {
	TaskID         string          `json:"taskId"`
	CompanyID      string          `json:"companyId"`
	Event          string          `json:"event"`
	Status         string          `json:"status"`
	StatusVersion  int64           `json:"statusVersion"`
	Summary        string          `json:"summary,omitempty"`
	DeliverableRef *DeliverableRef `json:"deliverableRef,omitempty"`
	OccurredAt     string          `json:"occurredAt"`
}

// ClientConfig configures a Multica ingress client.
type ClientConfig struct {
	// URL is the full ingress endpoint (POST /internal/paperclip/events).
	URL string
	// SubID is the workspace-scoped webhook subscriber id sent in the
	// webhook-id header.
	SubID string
	// Secret is the per-workspace whsec_-prefixed HMAC key.
	Secret []byte
	// Retries is the number of retry attempts for 5xx / transient
	// failures. Zero means no retries; the default client uses 3.
	Retries int
	// Backoff is the initial backoff for retries (doubled per attempt).
	Backoff time.Duration
	// Now is the clock source for the webhook timestamp; defaults to
	// time.Now when nil.
	Now func() time.Time
}

// Client signs terminal events and POSTs them to the Multica ingress
// endpoint with bounded retry for transient failures.
type Client struct {
	cfg      ClientConfig
	http     *http.Client
	now      func() time.Time
	// Counters receives ingress delivery metrics (B6, T020). Nil-safe;
	// leave nil for clients that do not record metrics.
	Counters *health.Counters
}

// NewClient builds a Client. Retries/Backoff default to 3 / 100ms when
// unset, matching Paperclip's 10 s delivery budget.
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

// Response is the outcome of a single successful POST attempt.
type Response struct {
	StatusCode int
	// Body carries the {"ok":bool,"code":"..."} JSON response.
	Body []byte
	// Permanent is true for 4xx-class failures that the caller must not
	// retry: 401 (bad signature / unknown subscriber), 404 (unmapped
	// task), 400 (non-terminal status), 413 (body cap).
	Permanent bool
}

// Sign renders the canonical webhook-signature header value
// "t=<ts>,v1=<hex hmac-sha256 of body + ts>" for the given key.
func Sign(secret []byte, ts int64, body []byte) string {
	h := hmac.New(sha256.New, secret)
	h.Write(body)
	h.Write([]byte(strconv.FormatInt(ts, 10)))
	return "t=" + strconv.FormatInt(ts, 10) + ",v1=" + hex.EncodeToString(h.Sum(nil))
}

// Post signs the event and POSTs it to the configured ingress endpoint.
// 5xx responses are retried with exponential backoff within cfg.Retries;
// 4xx responses are returned immediately flagged permanent.
func (c *Client) Post(ev Event) (*Response, error) {
	body, err := json.Marshal(ev)
	if err != nil {
		return nil, fmt.Errorf("ingress: marshal event: %w", err)
	}
	if len(body) > MaxBodyBytes {
		return nil, fmt.Errorf("ingress: event body %d bytes exceeds %d byte cap", len(body), MaxBodyBytes)
	}

	var last *Response
	backoff := c.cfg.Backoff
	for attempt := 0; attempt <= c.cfg.Retries; attempt++ {
		resp, err := c.postOnce(body)
		if err != nil {
			// Network-level failure is transient; retry with backoff.
			if attempt < c.cfg.Retries {
				time.Sleep(backoff)
				backoff *= 2
				last = nil
				continue
			}
			c.Counters.RecordIngress(false, false, true)
			return nil, fmt.Errorf("ingress: POST: %w", err)
		}
		last = resp
		if resp.StatusCode >= 200 && resp.StatusCode < 300 {
			c.Counters.RecordIngress(true, false, false)
			return resp, nil
		}
		if resp.Permanent {
			c.Counters.RecordIngress(false, true, false)
			return resp, nil
		}
		if attempt < c.cfg.Retries {
			time.Sleep(backoff)
			backoff *= 2
		}
	}
	if last != nil {
		// All retry attempts returned a transient 5xx; record the
		// transient outcome once for the whole Post() call.
		c.Counters.RecordIngress(false, false, true)
		return last, nil
	}
	c.Counters.RecordIngress(false, false, true)
	return nil, fmt.Errorf("ingress: all attempts failed")
}

func (c *Client) postOnce(body []byte) (*Response, error) {
	ts := c.now().Unix()
	req, err := http.NewRequest(http.MethodPost, c.cfg.URL, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("webhook-id", c.cfg.SubID)
	req.Header.Set("webhook-timestamp", strconv.FormatInt(ts, 10))
	req.Header.Set("webhook-signature", Sign(c.cfg.Secret, ts, body))

	resp, err := c.http.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	respBody, _ := io.ReadAll(resp.Body)
	r := &Response{StatusCode: resp.StatusCode, Body: respBody}
	switch {
	case resp.StatusCode >= 400 && resp.StatusCode < 500:
		// 4xx-class ingress responses are permanent: bad signature or
		// unknown subscriber (401), unmapped task (404), non-terminal
		// status (400), body cap (413).
		r.Permanent = true
	}
	return r, nil
}
