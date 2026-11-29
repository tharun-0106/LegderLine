package psp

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
)

// HTTPClient is a Client that talks to a PSP over HTTP:
// POST /charges and GET /charges/{key}.
type HTTPClient struct {
	base string
	hc   *http.Client
}

var _ Client = (*HTTPClient)(nil)

// maxResponseBytes bounds a PSP response body.
const maxResponseBytes = 1 << 20

// NewHTTPClient returns a client for the PSP at baseURL. Each call gives up
// after timeout, and the outcome is then indeterminate.
func NewHTTPClient(baseURL string, timeout time.Duration) *HTTPClient {
	return &HTTPClient{base: strings.TrimRight(baseURL, "/"), hc: &http.Client{Timeout: timeout}}
}

// Charge sends POST /charges.
func (c *HTTPClient) Charge(ctx context.Context, req ChargeRequest) (Charge, error) {
	body, err := json.Marshal(req)
	if err != nil {
		return Charge{}, fmt.Errorf("psp: encode charge request: %w", err)
	}
	hr, err := http.NewRequestWithContext(ctx, http.MethodPost, c.base+"/charges", bytes.NewReader(body))
	if err != nil {
		return Charge{}, fmt.Errorf("psp: build charge request: %w", err)
	}
	hr.Header.Set("Content-Type", "application/json")
	ch, status, err := c.do(hr)
	if err != nil {
		return Charge{}, &IndeterminateError{Op: "charge", Err: err}
	}
	if status != http.StatusOK {
		return Charge{}, &IndeterminateError{Op: "charge", Err: fmt.Errorf("status %d", status)}
	}
	if err := ch.validFor(req.Key); err != nil {
		return Charge{}, &IndeterminateError{Op: "charge", Err: err}
	}
	return ch, nil
}

// GetCharge sends GET /charges/{key}.
func (c *HTTPClient) GetCharge(ctx context.Context, key string) (Charge, error) {
	hr, err := http.NewRequestWithContext(ctx, http.MethodGet, c.base+"/charges/"+url.PathEscape(key), nil)
	if err != nil {
		return Charge{}, fmt.Errorf("psp: build get request: %w", err)
	}
	ch, status, err := c.do(hr)
	switch {
	case err != nil:
		return Charge{}, &IndeterminateError{Op: "get charge", Err: err}
	case status == http.StatusNotFound:
		return Charge{}, ErrNotFound
	case status != http.StatusOK:
		return Charge{}, &IndeterminateError{Op: "get charge", Err: fmt.Errorf("status %d", status)}
	}
	if err := ch.validFor(key); err != nil {
		return Charge{}, &IndeterminateError{Op: "get charge", Err: err}
	}
	return ch, nil
}

// do sends hr and decodes a 200 body as a Charge. Other statuses are
// returned without decoding.
func (c *HTTPClient) do(hr *http.Request) (Charge, int, error) {
	resp, err := c.hc.Do(hr)
	if err != nil {
		return Charge{}, 0, err
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes))
	if err != nil {
		return Charge{}, 0, fmt.Errorf("read response: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return Charge{}, resp.StatusCode, nil
	}
	var ch Charge
	if err := json.Unmarshal(raw, &ch); err != nil {
		return Charge{}, 0, fmt.Errorf("decode response: %w", err)
	}
	return ch, resp.StatusCode, nil
}

func (ch Charge) validFor(key string) error {
	if ch.Key != key {
		return fmt.Errorf("response is for key %q, asked for %q", ch.Key, key)
	}
	if ch.ID == "" {
		return fmt.Errorf("response has no charge id")
	}
	if ch.Status != StatusCaptured && ch.Status != StatusDeclined {
		return fmt.Errorf("unexpected charge status %q", ch.Status)
	}
	return nil
}
