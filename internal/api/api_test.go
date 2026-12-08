package api_test

import (
	"bytes"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/jeyaviknan/headway/internal/api"
	"github.com/jeyaviknan/headway/internal/db/dbtest"
)

type client struct {
	t   *testing.T
	url string
}

func (c client) do(method, path, token string, body any) (int, map[string]any) {
	c.t.Helper()
	var rd io.Reader
	if body != nil {
		b, _ := json.Marshal(body)
		rd = bytes.NewReader(b)
	}
	req, _ := http.NewRequest(method, c.url+path, rd)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		c.t.Fatal(err)
	}
	defer resp.Body.Close()
	var out map[string]any
	json.NewDecoder(resp.Body).Decode(&out) //nolint:errcheck
	return resp.StatusCode, out
}

func TestAPIFlow(t *testing.T) {
	pool := dbtest.New(t)
	mux := http.NewServeMux()
	api.New(pool, "admin", slog.New(slog.NewTextHandler(io.Discard, nil))).Mount(mux)
	srv := httptest.NewServer(mux)
	defer srv.Close()
	c := client{t, srv.URL}

	if code, _ := c.do("PUT", "/v1/tenants/acme", "wrong", map[string]any{"weight": 3}); code != 401 {
		t.Fatalf("bad admin token: %d", code)
	}
	code, ten := c.do("PUT", "/v1/tenants/acme", "admin", map[string]any{"weight": 3})
	if code != 200 || ten["api_key"] == "" {
		t.Fatalf("create tenant: %d %v", code, ten)
	}
	key := ten["api_key"].(string)
	code, ep := c.do("PUT", "/v1/endpoints/ep1", "admin", map[string]any{"tenant_id": "acme", "url": "https://partner.example/hook"})
	if code != 200 || ep["secret"] == "" {
		t.Fatalf("create endpoint: %d %v", code, ep)
	}

	ev := map[string]any{"partition_key": "o42", "type": "order.paid", "idempotency_key": "e1", "payload": map[string]any{"total": 5}}
	if code, _ := c.do("POST", "/v1/events", "", ev); code != 401 {
		t.Fatalf("no tenant key: %d", code)
	}
	code, first := c.do("POST", "/v1/events", key, ev)
	if code != 202 || first["event_id"] == nil {
		t.Fatalf("accept: %d %v", code, first)
	}
	code, again := c.do("POST", "/v1/events", key, ev)
	if code != 202 || again["duplicate"] != true || again["event_id"] != first["event_id"] {
		t.Fatalf("repeat: %d %v", code, again)
	}
	code, batch := c.do("POST", "/v1/events", key, map[string]any{"events": []any{
		map[string]any{"partition_key": "o42", "type": "order.shipped", "idempotency_key": "e2", "payload": map[string]any{}},
		map[string]any{"partition_key": "o43", "type": "order.paid", "idempotency_key": "e3", "payload": map[string]any{}},
	}})
	if code != 202 || len(batch["results"].([]any)) != 2 {
		t.Fatalf("batch: %d %v", code, batch)
	}
	if code, _ := c.do("POST", "/v1/events", key, map[string]any{"partition_key": "x", "type": "t", "payload": 1}); code != 400 {
		t.Fatalf("missing idempotency key: %d", code)
	}

	if code, rot := c.do("POST", "/v1/endpoints/ep1/keys/rotate", "admin", nil); code != 200 || rot["version"].(float64) != 2 {
		t.Fatalf("rotate: %d %v", code, rot)
	}
	if code, _ := c.do("POST", "/v1/endpoints/ep1/keys/2/retire", "admin", nil); code != 409 {
		t.Fatalf("retire active: %d", code)
	}
	if code, _ := c.do("POST", "/v1/endpoints/ep1/keys/1/retire", "admin", nil); code != 200 {
		t.Fatalf("retire old: %d", code)
	}

	if _, err := pool.Exec(t.Context(), `UPDATE lanes SET state = 'parked', parked_at = now(), last_error = 'HTTP 500' WHERE partition_key = 'o42'`); err != nil {
		t.Fatal(err)
	}
	code, dlq := c.do("GET", "/v1/dlq?tenant=acme", "admin", nil)
	if code != 200 || dlq["events"].(float64) != 2 {
		t.Fatalf("dlq: %d %v", code, dlq)
	}
	code, why := c.do("GET", "/v1/tenants/acme/why", "admin", nil)
	if code != 200 || why["verdict"] == "" || len(why["reasons"].([]any)) == 0 {
		t.Fatalf("why: %d %v", code, why)
	}
	t.Logf("verdict: %s", why["verdict"])
	if code, rep := c.do("POST", "/v1/dlq/replay", "admin", map[string]any{"endpoint_id": "ep1"}); code != 200 || rep["replayed_lanes"].(float64) != 1 {
		t.Fatalf("replay: %d %v", code, rep)
	}
	if code, ev := c.do("GET", "/v1/events/1", "admin", nil); code != 200 || len(ev["deliveries"].([]any)) != 1 {
		t.Fatalf("event: %d %v", code, ev)
	}
	if code, _ := c.do("GET", "/v1/tenants/nobody/why", "admin", nil); code != 404 {
		t.Fatalf("unknown tenant why: %d", code)
	}
}
