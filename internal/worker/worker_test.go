package worker_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/jeyaviknan/headway/internal/admin"
	"github.com/jeyaviknan/headway/internal/config"
	"github.com/jeyaviknan/headway/internal/db/dbtest"
	"github.com/jeyaviknan/headway/internal/ingest"
	"github.com/jeyaviknan/headway/internal/signing"
	"github.com/jeyaviknan/headway/internal/worker"
)

// partner is a fake partner that records every request and verifies its signature.
type partner struct {
	t       *testing.T
	secret  []byte
	mu      sync.Mutex
	got     []receipt
	arrived []time.Time
	handler func(r receipt) int // status to answer; nil = 200
	delay   time.Duration
}

type receipt struct {
	endpoint, key, deliveryID, eventType string
	seq                                  int64
	at                                   time.Time
}

func (p *partner) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	ts, _ := strconv.ParseInt(r.Header.Get("X-Timestamp"), 10, 64)
	id := r.Header.Get("X-Delivery-Id")
	if !signing.Verify(p.secret, r.Header.Get("X-Signature"), id, ts, body, time.Now(), time.Minute) {
		p.t.Errorf("bad signature on delivery %s", id)
	}
	p.mu.Lock()
	p.arrived = append(p.arrived, time.Now())
	p.mu.Unlock()
	seq, _ := strconv.ParseInt(r.Header.Get("X-Sequence"), 10, 64)
	rc := receipt{endpoint: strings.TrimPrefix(r.URL.Path, "/"), key: r.Header.Get("X-Partition-Key"), deliveryID: id,
		eventType: r.Header.Get("X-Event-Type"), seq: seq, at: time.Now()}
	if p.delay > 0 {
		select {
		case <-time.After(p.delay):
		case <-r.Context().Done():
			return
		}
	}
	status := 200
	if p.handler != nil {
		status = p.handler(rc)
	}
	if status == 200 {
		p.mu.Lock()
		p.got = append(p.got, rc)
		p.mu.Unlock()
	}
	w.WriteHeader(status)
}

func (p *partner) receipts() []receipt {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]receipt(nil), p.got...)
}

// check asserts that, per lane, the first successful receipt of each delivery is in seq
// order with no gaps, that every expected delivery arrived, and that any duplicate reuses
// its delivery id. It returns the number of duplicates.
func (p *partner) check(t *testing.T, want map[string]int) (dups int) {
	t.Helper()
	type lane struct{ ep, key string }
	next := map[lane]int64{}
	seen := map[string]receipt{}
	for _, r := range p.receipts() {
		if prev, ok := seen[r.deliveryID]; ok {
			if prev.seq != r.seq || prev.key != r.key || prev.endpoint != r.endpoint {
				t.Fatalf("delivery id %s reused for a different event", r.deliveryID)
			}
			dups++
			continue
		}
		seen[r.deliveryID] = r
		l := lane{r.endpoint, r.key}
		if r.seq != next[l]+1 {
			t.Fatalf("lane %s/%s: got seq %d after %d", r.endpoint, r.key, r.seq, next[l])
		}
		next[l] = r.seq
	}
	per := map[string]int{}
	for l, n := range next {
		per[l.ep] += int(n)
	}
	for ep, n := range want {
		if per[ep] != n {
			t.Fatalf("endpoint %s: %d distinct deliveries, want %d", ep, per[ep], n)
		}
	}
	return dups
}

func testConfig() config.Config {
	return config.Config{
		WorkerName: "w", LeaseTTL: 2 * time.Second, LeaseRenewEvery: 300 * time.Millisecond, LeaseMargin: 500 * time.Millisecond,
		MaxInFlight: 64, HTTPTimeout: 5 * time.Second, DrainTimeout: 5 * time.Second, PollEvery: 20 * time.Millisecond,
		MaxAttempts: 8, RetryBase: 10 * time.Millisecond, RetryCap: 100 * time.Millisecond,
		DefaultPause: time.Second, MaxPause: time.Minute,
		BreakerFailures: 1000, BreakerWindow: 10 * time.Second, BreakerCooldown: time.Second, AllowPrivate: true,
	}
}

func logger() *slog.Logger {
	level := slog.LevelWarn
	if testing.Verbose() {
		level = slog.LevelInfo
	}
	return slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level}))
}

type running struct {
	w    *worker.Worker
	stop chan struct{}
	done chan struct{}
}

func start(pool *pgxpool.Pool, cfg config.Config, name string) *running {
	cfg.WorkerName = name
	r := &running{w: worker.New(pool, cfg, "test", logger()), stop: make(chan struct{}), done: make(chan struct{})}
	go func() { r.w.Run(context.Background(), r.stop); close(r.done) }()
	return r
}

func (r *running) drain(t *testing.T) {
	close(r.stop)
	select {
	case <-r.done:
	case <-time.After(15 * time.Second):
		t.Fatal("worker did not finish draining")
	}
}

func setup(t *testing.T, p *partner, endpoints int) (*pgxpool.Pool, *httptest.Server) {
	t.Helper()
	pool := dbtest.New(t)
	srv := httptest.NewServer(p)
	t.Cleanup(srv.Close)
	ctx := context.Background()
	if _, err := admin.UpsertTenant(ctx, pool, admin.Tenant{ID: "acme"}); err != nil {
		t.Fatal(err)
	}
	for i := range endpoints {
		id := fmt.Sprint("ep", i)
		if _, err := admin.UpsertEndpoint(ctx, pool, admin.Endpoint{ID: id, TenantID: "acme", URL: srv.URL + "/" + id,
			Secret: string(p.secret), RatePerSec: 10000, Burst: 1000, MaxInFlight: 16}); err != nil {
			t.Fatal(err)
		}
	}
	return pool, srv
}

func produce(t *testing.T, pool *pgxpool.Pool, n, keys int, prefix string) {
	t.Helper()
	for b := 0; b < n; b += 100 {
		var evs []ingest.Event
		for i := b; i < min(b+100, n); i++ {
			evs = append(evs, ingest.Event{PartitionKey: fmt.Sprint("k", i%keys), Type: "order.updated",
				IdempotencyKey: fmt.Sprint(prefix, i), Payload: json.RawMessage(`{"i":` + strconv.Itoa(i) + `}`)})
		}
		if _, err := ingest.Accept(context.Background(), pool, "acme", evs); err != nil {
			t.Fatal(err)
		}
	}
}

func waitDelivered(t *testing.T, pool *pgxpool.Pool, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		var pending int
		if err := pool.QueryRow(context.Background(), `SELECT coalesce(sum(next_seq - head_seq), 0) FROM lanes`).Scan(&pending); err != nil {
			t.Fatal(err)
		}
		if pending == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d deliveries still pending after %s", pending, timeout)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func TestTwoWorkersDeliverEverythingInOrder(t *testing.T) {
	p := &partner{t: t, secret: []byte("s3cret")}
	pool, _ := setup(t, p, 4)
	produce(t, pool, 2000, 40, "a")

	w1 := start(pool, testConfig(), "w1")
	w2 := start(pool, testConfig(), "w2")
	waitDelivered(t, pool, 30*time.Second)
	w1.drain(t)
	w2.drain(t)

	p.check(t, map[string]int{"ep0": 2000, "ep1": 2000, "ep2": 2000, "ep3": 2000})
	var workers int
	if err := pool.QueryRow(context.Background(), `SELECT count(DISTINCT worker_id) FROM attempts`).Scan(&workers); err != nil || workers != 2 {
		t.Fatalf("deliveries made by %d workers (%v); want both", workers, err)
	}
	var leftover int
	pool.QueryRow(context.Background(), `SELECT count(*) FROM endpoint_leases WHERE owner IS NOT NULL`).Scan(&leftover) //nolint:errcheck
	if leftover != 0 {
		t.Fatalf("%d leases still held after both workers drained", leftover)
	}
}

// The worked example: "paid" for order 42 fails, "shipped" waits for it, order 43 flows.
func TestFailingHeadHoldsOnlyItsKey(t *testing.T) {
	var mu sync.Mutex
	fails := 0
	p := &partner{t: t, secret: []byte("s")}
	p.handler = func(r receipt) int {
		mu.Lock()
		defer mu.Unlock()
		if r.key == "o42" && r.eventType == "order.paid" && fails < 3 {
			fails++
			return 500
		}
		return 200
	}
	pool, _ := setup(t, p, 1)
	ctx := context.Background()
	if _, err := ingest.Accept(ctx, pool, "acme", []ingest.Event{
		{PartitionKey: "o42", Type: "order.paid", IdempotencyKey: "1", Payload: json.RawMessage(`{}`)},
		{PartitionKey: "o42", Type: "order.shipped", IdempotencyKey: "2", Payload: json.RawMessage(`{}`)},
		{PartitionKey: "o43", Type: "order.paid", IdempotencyKey: "3", Payload: json.RawMessage(`{}`)},
		{PartitionKey: "o43", Type: "order.shipped", IdempotencyKey: "4", Payload: json.RawMessage(`{}`)},
	}); err != nil {
		t.Fatal(err)
	}
	cfg := testConfig()
	cfg.RetryBase, cfg.RetryCap = 100*time.Millisecond, 200*time.Millisecond
	w := start(pool, cfg, "w1")
	waitDelivered(t, pool, 20*time.Second)
	w.drain(t)

	p.check(t, map[string]int{"ep0": 4})
	var order []string
	for _, r := range p.receipts() {
		order = append(order, r.key+":"+r.eventType)
	}
	idx := func(s string) int {
		for i, o := range order {
			if o == s {
				return i
			}
		}
		return -1
	}
	if idx("o43:order.shipped") > idx("o42:order.paid") {
		t.Fatalf("order 43 waited for order 42's retries: %v", order)
	}
	if fails != 3 {
		t.Fatalf("paid failed %d times; want 3", fails)
	}
}

func TestExhaustedAttemptsParkTheLane(t *testing.T) {
	p := &partner{t: t, secret: []byte("s")}
	p.handler = func(r receipt) int {
		if r.key == "o42" {
			return 503
		}
		return 200
	}
	pool, _ := setup(t, p, 1)
	ctx := context.Background()
	if _, err := ingest.Accept(ctx, pool, "acme", []ingest.Event{
		{PartitionKey: "o42", Type: "order.paid", IdempotencyKey: "1", Payload: json.RawMessage(`{}`)},
		{PartitionKey: "o42", Type: "order.shipped", IdempotencyKey: "2", Payload: json.RawMessage(`{}`)},
		{PartitionKey: "o43", Type: "order.paid", IdempotencyKey: "3", Payload: json.RawMessage(`{}`)},
	}); err != nil {
		t.Fatal(err)
	}
	cfg := testConfig()
	cfg.MaxAttempts = 4
	w := start(pool, cfg, "w1")
	defer w.drain(t)
	deadline := time.Now().Add(15 * time.Second)
	for {
		var state string
		var attempts int
		if err := pool.QueryRow(ctx, `SELECT state, attempts FROM lanes WHERE partition_key = 'o42'`).Scan(&state, &attempts); err != nil {
			t.Fatal(err)
		}
		if state == "parked" {
			if attempts != 4 {
				t.Fatalf("parked after %d attempts; want 4", attempts)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("lane not parked: state=%s attempts=%d", state, attempts)
		}
		time.Sleep(50 * time.Millisecond)
	}
	var n int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM attempts a JOIN deliveries d ON d.id = a.delivery_id JOIN lanes l ON l.id = d.lane_id WHERE l.partition_key = 'o42'`).Scan(&n); err != nil || n != 4 {
		t.Fatalf("o42 attempts recorded = %d (%v); want 4, all on the head", n, err)
	}
}

// Rolling deploy in miniature: a worker drains mid-traffic while another takes over.
func TestDrainHandsOverWithoutLoss(t *testing.T) {
	p := &partner{t: t, secret: []byte("s"), delay: 30 * time.Millisecond}
	pool, _ := setup(t, p, 4)
	produce(t, pool, 1500, 30, "a")

	w1 := start(pool, testConfig(), "w1")
	time.Sleep(700 * time.Millisecond)
	w2 := start(pool, testConfig(), "w2")
	time.Sleep(700 * time.Millisecond)
	produce(t, pool, 500, 30, "b")
	w1.drain(t) // in flight: finished and recorded, or abandoned and resent by w2
	w3 := start(pool, testConfig(), "w3")
	produce(t, pool, 500, 30, "c")
	waitDelivered(t, pool, 60*time.Second)
	w2.drain(t)
	w3.drain(t)

	dups := p.check(t, map[string]int{"ep0": 2500, "ep1": 2500, "ep2": 2500, "ep3": 2500})
	t.Logf("duplicates (same delivery id): %d", dups)
}

// A worker whose lease is taken (as when it was frozen past its lease) must stop, and none
// of its late results may move a lane.
func TestStolenLeaseStopsTheOldOwner(t *testing.T) {
	p := &partner{t: t, secret: []byte("s"), delay: 50 * time.Millisecond}
	pool, _ := setup(t, p, 1)
	produce(t, pool, 400, 8, "a")
	ctx := context.Background()

	w1 := start(pool, testConfig(), "w1")
	time.Sleep(500 * time.Millisecond)
	if _, err := pool.Exec(ctx, `UPDATE endpoint_leases SET owner = 'thief', epoch = epoch + 1, expires_at = now() + interval '1 hour'`); err != nil {
		t.Fatal(err)
	}
	stolen := time.Now()
	time.Sleep(1500 * time.Millisecond)
	// Within one renewal period (300 ms) the old owner notices and stops sending.
	quietFrom := stolen.Add(400 * time.Millisecond)
	p.mu.Lock()
	late := 0
	for _, at := range p.arrived {
		if at.After(quietFrom) {
			late++
		}
	}
	p.mu.Unlock()
	if late != 0 {
		t.Fatalf("%d requests reached the partner after the lease was stolen", late)
	}
	var recorded int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM attempts WHERE started_at > $1`, quietFrom).Scan(&recorded); err != nil || recorded != 0 {
		t.Fatalf("%d attempts recorded after the lease was stolen (%v)", recorded, err)
	}
	// The thief disappears; w1 takes the endpoint back and finishes.
	if _, err := pool.Exec(ctx, `UPDATE endpoint_leases SET owner = NULL, expires_at = now()`); err != nil {
		t.Fatal(err)
	}
	waitDelivered(t, pool, 30*time.Second)
	w1.drain(t)
	p.check(t, map[string]int{"ep0": 400})
}

// With every tenant backlogged and dispatch slots the bottleneck, deliveries split by
// weight. Each tenant has many keys, so per-lane order never limits it.
func TestWeightedShareUnderContention(t *testing.T) {
	// 64 slots and 100 ms per request: about 640 deliveries a second, so neither tenant's
	// 6,000 events run out during the measurement.
	p := &partner{t: t, secret: []byte("s"), delay: 100 * time.Millisecond}
	pool := dbtest.New(t)
	srv := httptest.NewServer(p)
	t.Cleanup(srv.Close)
	ctx := context.Background()
	for _, tn := range []struct {
		id     string
		weight int
	}{{"heavy", 3}, {"light", 1}} {
		if _, err := admin.UpsertTenant(ctx, pool, admin.Tenant{ID: tn.id, Weight: tn.weight}); err != nil {
			t.Fatal(err)
		}
		if _, err := admin.UpsertEndpoint(ctx, pool, admin.Endpoint{ID: tn.id + "-ep", TenantID: tn.id, URL: srv.URL + "/" + tn.id + "-ep",
			Secret: "s", RatePerSec: 100000, Burst: 100000, MaxInFlight: 200}); err != nil {
			t.Fatal(err)
		}
		for b := 0; b < 6000; b += 500 {
			var evs []ingest.Event
			for i := b; i < b+500; i++ {
				evs = append(evs, ingest.Event{PartitionKey: fmt.Sprint("k", i%1500), Type: "t", IdempotencyKey: fmt.Sprint(i), Payload: json.RawMessage(`{}`)})
			}
			if _, err := ingest.Accept(ctx, pool, tn.id, evs); err != nil {
				t.Fatal(err)
			}
		}
	}
	cfg := testConfig()
	cfg.MaxInFlight = 64
	w := start(pool, cfg, "w1")
	defer w.drain(t)
	time.Sleep(2 * time.Second)
	from := time.Now()
	time.Sleep(5 * time.Second)
	to := time.Now()
	count := map[string]int{}
	for _, r := range p.receipts() {
		if r.at.After(from) && r.at.Before(to) {
			count[r.endpoint]++
		}
	}
	ratio := float64(count["heavy-ep"]) / float64(max(count["light-ep"], 1))
	t.Logf("heavy %d, light %d, ratio %.2f", count["heavy-ep"], count["light-ep"], ratio)
	if count["light-ep"] == 0 || count["heavy-ep"]+count["light-ep"] < 500 {
		t.Fatalf("not enough deliveries to judge: %v", count)
	}
	if ratio < 2.7 || ratio > 3.3 {
		t.Fatalf("ratio %.2f, want 3 ± 10%%", ratio)
	}
}
