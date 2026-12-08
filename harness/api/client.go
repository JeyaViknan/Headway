// Package api is a small client for Headway's API and the mock partner's control API.
package api

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"time"

	"github.com/jeyaviknan/headway/harness/check"
	"github.com/jeyaviknan/headway/harness/partner"
)

// Client talks to Headway.
type Client struct {
	Base  string
	Admin string
	HTTP  *http.Client
}

// New returns a client for the API at base.
func New(base, admin string) *Client {
	return &Client{Base: base, Admin: admin, HTTP: &http.Client{Timeout: 30 * time.Second}}
}

// StatusError is a non-2xx answer.
type StatusError struct {
	Code int
	Body string
}

func (e *StatusError) Error() string { return fmt.Sprintf("HTTP %d: %s", e.Code, e.Body) }

func (c *Client) do(ctx context.Context, method, path, token string, in, out any) error {
	var body io.Reader
	if in != nil {
		b, err := json.Marshal(in)
		if err != nil {
			return err
		}
		body = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.Base+path, body)
	if err != nil {
		return err
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return &StatusError{resp.StatusCode, string(raw)}
	}
	if out != nil && len(raw) > 0 {
		return json.Unmarshal(raw, out)
	}
	return nil
}

// PutTenant creates or updates a tenant with a known API key.
func (c *Client) PutTenant(ctx context.Context, id, apiKey string, weight int) error {
	return c.do(ctx, "PUT", "/v1/tenants/"+id, c.Admin, map[string]any{"weight": weight, "api_key": apiKey}, nil)
}

// Endpoint is an endpoint registration.
type Endpoint struct {
	ID          string   `json:"-"`
	TenantID    string   `json:"tenant_id"`
	URL         string   `json:"url"`
	Secret      string   `json:"secret,omitempty"`
	EventTypes  []string `json:"event_types,omitempty"`
	RatePerSec  float64  `json:"rate_per_sec,omitempty"`
	Burst       int      `json:"burst,omitempty"`
	MaxInFlight int      `json:"max_in_flight,omitempty"`
	Enabled     *bool    `json:"enabled,omitempty"`
}

// PutEndpoint creates or updates an endpoint.
func (c *Client) PutEndpoint(ctx context.Context, e Endpoint) error {
	return c.do(ctx, "PUT", "/v1/endpoints/"+e.ID, c.Admin, e, nil)
}

// Rotate adds a new signing key and returns its version.
func (c *Client) Rotate(ctx context.Context, endpoint, secret string) (int, error) {
	var out struct {
		Version int `json:"version"`
	}
	err := c.do(ctx, "POST", "/v1/endpoints/"+endpoint+"/keys/rotate", c.Admin, map[string]any{"secret": secret}, &out)
	return out.Version, err
}

// Retire stops a key from signing.
func (c *Client) Retire(ctx context.Context, endpoint string, version int) error {
	return c.do(ctx, "POST", fmt.Sprintf("/v1/endpoints/%s/keys/%d/retire", endpoint, version), c.Admin, nil, nil)
}

// DLQ lists a tenant's parked lanes.
func (c *Client) DLQ(ctx context.Context, tenant string) ([]check.Parked, error) {
	var out struct {
		Lanes []check.Parked `json:"lanes"`
	}
	err := c.do(ctx, "GET", "/v1/dlq?limit=1000&tenant="+url.QueryEscape(tenant), c.Admin, nil, &out)
	return out.Lanes, err
}

// Replay un-parks every parked lane of an endpoint.
func (c *Client) Replay(ctx context.Context, endpoint string) (int, error) {
	var out struct {
		N int `json:"replayed_lanes"`
	}
	err := c.do(ctx, "POST", "/v1/dlq/replay", c.Admin, map[string]any{"endpoint_id": endpoint}, &out)
	return out.N, err
}

// Why is the tenant diagnosis.
type Why struct {
	Verdict string `json:"verdict"`
	Reasons []struct {
		Code     string `json:"code"`
		Endpoint string `json:"endpoint"`
		Events   int64  `json:"events_affected"`
	} `json:"reasons"`
	Endpoints []struct {
		ID            string `json:"id"`
		Owner         string `json:"owner"`
		LeaseValid    bool   `json:"lease_valid"`
		DueEvents     int64  `json:"due_events"`
		BackoffEvents int64  `json:"backing_off_events"`
		ParkedEvents  int64  `json:"parked_events"`
	} `json:"endpoints"`
}

// Why asks why a tenant is slow.
func (c *Client) Why(ctx context.Context, tenant string) (Why, error) {
	var w Why
	err := c.do(ctx, "GET", "/v1/tenants/"+tenant+"/why", c.Admin, nil, &w)
	return w, err
}

// Event is one event to submit.
type Event struct {
	PartitionKey   string          `json:"partition_key"`
	Type           string          `json:"type"`
	IdempotencyKey string          `json:"idempotency_key"`
	Payload        json.RawMessage `json:"payload"`
}

// Accepted is the API's answer for one event.
type Accepted struct {
	EventID    int64            `json:"event_id"`
	Duplicate  bool             `json:"duplicate"`
	Deliveries []check.Delivery `json:"deliveries"`
}

// Send submits a batch with a tenant API key.
func (c *Client) Send(ctx context.Context, apiKey string, events []Event) ([]Accepted, error) {
	var out struct {
		Results []Accepted `json:"results"`
	}
	err := c.do(ctx, "POST", "/v1/events", apiKey, map[string]any{"events": events}, &out)
	return out.Results, err
}

// Get fetches a URL and returns status and body (for health and metrics checks).
func (c *Client) Get(ctx context.Context, url string) (int, string, error) {
	req, err := http.NewRequestWithContext(ctx, "GET", url, nil)
	if err != nil {
		return 0, "", err
	}
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return 0, "", err
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b), nil
}

// Partner controls the mock partner.
type Partner struct {
	Base string
	c    *Client
}

// NewPartner returns a client for the mock partner at base.
func NewPartner(base string) *Partner {
	return &Partner{Base: base, c: &Client{Base: base, HTTP: &http.Client{Timeout: 60 * time.Second}}}
}

// URL is the address Headway should deliver to for an endpoint.
func (p *Partner) URL(endpoint string) string { return p.Base + "/p/" + endpoint }

// Configure sets an endpoint's behaviour.
func (p *Partner) Configure(ctx context.Context, endpoint string, b partner.Behaviour) error {
	return p.c.do(ctx, "PUT", "/control/endpoints/"+endpoint, "", b, nil)
}

// Receipts returns receipts for endpoints whose id starts with prefix.
func (p *Partner) Receipts(ctx context.Context, prefix string) ([]partner.Receipt, error) {
	var out []partner.Receipt
	err := p.c.do(ctx, "GET", "/control/receipts?prefix="+url.QueryEscape(prefix), "", nil, &out)
	return out, err
}
