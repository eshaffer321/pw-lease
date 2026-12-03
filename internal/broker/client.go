package broker

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"pw-lease/internal/timing"
)

// DefaultTransport allows tests to plug in an in-memory RoundTripper without binding loopback ports.
var DefaultTransport http.RoundTripper

// Client talks to a running `pw-lease broker` HTTP server.
type Client struct {
	BaseURL    string
	HTTPClient *http.Client
}

// NewClient constructs a broker HTTP client with sensible defaults.
func NewClient(baseURL string) *Client {
	return &Client{
		BaseURL: strings.TrimRight(strings.TrimSpace(baseURL), "/"),
		HTTPClient: &http.Client{
			Timeout:   30 * time.Second,
			Transport: DefaultTransport,
		},
	}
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
	var resp timing.Snapshot
	err := c.doJSON(ctx, http.MethodGet, "/v1/timings", nil, &resp)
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

	hc := c.HTTPClient
	if hc == nil {
		hc = http.DefaultClient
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
