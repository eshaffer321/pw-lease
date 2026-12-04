package broker

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/eshaffer321/pw-lease/internal/timing"
)

// DefaultTransport allows tests to plug in an in-memory RoundTripper without binding loopback ports.
var DefaultTransport http.RoundTripper

// Client talks to a running `pw-lease broker` HTTP server.
type Client struct {
	BaseURL           string
	AuthToken         string
	AllowInsecureHTTP bool
	HTTPClient        *http.Client
}

// NewClient constructs a broker HTTP client with sensible defaults.
func NewClient(baseURL string) *Client {
	return NewClientWithToken(baseURL, "")
}

// NewClientWithToken constructs a broker HTTP client that attaches `Authorization: Bearer <token>` when non-empty.
func NewClientWithToken(baseURL, authToken string) *Client {
	c := &Client{
		BaseURL:   strings.TrimRight(strings.TrimSpace(baseURL), "/"),
		AuthToken: strings.TrimSpace(authToken),
	}
	c.HTTPClient = &http.Client{
		Timeout:   30 * time.Second,
		Transport: DefaultTransport,
	}
	return c
}

func (c *Client) CreateRun(ctx context.Context, req CreateRunRequest) (CreateRunResponse, error) {
	var resp CreateRunResponse
	err := c.doJSON(ctx, http.MethodPost, "/v1/runs", req, &resp)
	return resp, err
}

func (c *Client) Lease(ctx context.Context, runID string, req LeaseRequest) (LeaseResponse, error) {
	var resp LeaseResponse
	err := c.doJSON(ctx, http.MethodPost, "/v1/runs/"+url.PathEscape(runID)+"/lease", req, &resp)
	return resp, err
}

func (c *Client) Complete(ctx context.Context, runID string, req CompleteRequest) (CompleteResponse, error) {
	var resp CompleteResponse
	err := c.doJSON(ctx, http.MethodPost, "/v1/runs/"+url.PathEscape(runID)+"/complete", req, &resp)
	return resp, err
}

func (c *Client) Summary(ctx context.Context, runID string) (RunSummary, error) {
	var resp RunSummary
	err := c.doJSON(ctx, http.MethodGet, "/v1/runs/"+url.PathEscape(runID)+"/summary", nil, &resp)
	return resp, err
}

func (c *Client) GetTimings(ctx context.Context) (timing.Snapshot, error) {
	return c.GetTimingsForRun(ctx, "")
}

func (c *Client) GetTimingsForRun(ctx context.Context, runID string) (timing.Snapshot, error) {
	var resp timing.Snapshot
	path := "/v1/timings"
	if id := strings.TrimSpace(runID); id != "" {
		path += "?run_id=" + url.QueryEscape(id)
	}
	err := c.doJSON(ctx, http.MethodGet, path, nil, &resp)
	return resp, err
}

func (c *Client) PostTimings(ctx context.Context, observations []timing.Observation) (TimingUpdateResponse, error) {
	var resp TimingUpdateResponse
	err := c.doJSON(ctx, http.MethodPost, "/v1/timings", TimingUpdateRequest{Observations: observations}, &resp)
	return resp, err
}

func (c *Client) doJSON(ctx context.Context, method, path string, body any, out any) error {
	var r io.Reader
	if body != nil {
		buf, err := json.Marshal(body)
		if err != nil {
			return fmt.Errorf("marshal request: %w", err)
		}
		r = bytes.NewReader(buf)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.BaseURL+path, r)
	if err != nil {
		return fmt.Errorf("new request: %w", err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	tok := strings.TrimSpace(c.AuthToken)
	if tok != "" {
		if err := c.validateTokenTransport(req.URL); err != nil {
			return err
		}
		req.Header.Set("Authorization", "Bearer "+tok)
	}

	hc := c.HTTPClient
	if hc == nil {
		hc = http.DefaultClient
	}
	if tok != "" {
		// Copy client with a CheckRedirect guard so Authorization is never forwarded across an HTTPS->HTTP downgrade.
		hcCopy := *hc
		prevCheck := hc.CheckRedirect
		hcCopy.CheckRedirect = func(redirectReq *http.Request, via []*http.Request) error {
			if err := c.validateTokenTransport(redirectReq.URL); err != nil {
				return fmt.Errorf("refusing redirect with bearer token: %w", err)
			}
			if prevCheck != nil {
				return prevCheck(redirectReq, via)
			}
			if len(via) >= 10 {
				return fmt.Errorf("stopped after 10 redirects")
			}
			return nil
		}
		hc = &hcCopy
	}
	res, err := hc.Do(req)
	if err != nil {
		return fmt.Errorf("broker %s %s: %w", method, path, err)
	}
	defer res.Body.Close()

	raw, err := io.ReadAll(io.LimitReader(res.Body, 16*1024*1024))
	if err != nil {
		return fmt.Errorf("read broker response: %w", err)
	}
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		return fmt.Errorf("broker %s %s returned %d: %s", method, path, res.StatusCode, strings.TrimSpace(string(raw)))
	}
	if out != nil && len(raw) > 0 {
		if err := json.Unmarshal(raw, out); err != nil {
			return fmt.Errorf("decode broker response: %w", err)
		}
	}
	return nil
}

func (c *Client) validateTokenTransport(u *url.URL) error {
	if c.AllowInsecureHTTP || u == nil {
		return nil
	}
	if strings.EqualFold(u.Scheme, "https") || isLoopbackHost(u.Hostname()) {
		return nil
	}
	return fmt.Errorf("refusing to send bearer token over insecure %s:// to non-loopback host %q (use https:// or set AllowInsecureHTTP/--allow-insecure-http)", u.Scheme, u.Hostname())
}

func isLoopbackHost(host string) bool {
	h := strings.ToLower(strings.TrimSpace(host))
	if h == "localhost" {
		return true
	}
	ip := net.ParseIP(h)
	return ip != nil && ip.IsLoopback()
}
