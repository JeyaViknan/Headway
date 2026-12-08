package lanes_test

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/jeyaviknan/headway/internal/admin"
	"github.com/jeyaviknan/headway/internal/db/dbtest"
	"github.com/jeyaviknan/headway/internal/ingest"
	"github.com/jeyaviknan/headway/internal/lanes"
)

const worker = "w1"

func setup(t *testing.T) *pgxpool.Pool {
	t.Helper()
	pool := dbtest.New(t)
	ctx := context.Background()
	if _, err := admin.UpsertTenant(ctx, pool, admin.Tenant{ID: "acme"}); err != nil {
		t.Fatal(err)
	}
	if _, err := admin.UpsertEndpoint(ctx, pool, admin.Endpoint{ID: "ep", TenantID: "acme", URL: "http://partner.test/"}); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `UPDATE endpoint_leases SET owner = $1, epoch = 1, expires_at = 'infinity'`, worker); err != nil {
		t.Fatal(err)
	}
	return pool
}

func accept(t *testing.T, pool *pgxpool.Pool, events ...[2]string) {
	t.Helper()
	var evs []ingest.Event
	for _, e := range events {
		evs = append(evs, ingest.Event{PartitionKey: e[0], Type: e[1], IdempotencyKey: e[0] + "/" + e[1], Payload: json.RawMessage(`{}`)})
	}
	if _, err := ingest.Accept(context.Background(), pool, "acme", evs); err != nil {
		t.Fatal(err)
	}
}

func heads(t *testing.T, pool *pgxpool.Pool) map[string]lanes.Head {
	t.Helper()
	hs, err := lanes.ReadyHeads(context.Background(), pool, "ep", nil, 100)
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]lanes.Head{}
	for _, h := range hs {
		out[h.PartitionKey] = h
	}
	return out
}

func commit(t *testing.T, pool *pgxpool.Pool, epoch int64, results ...lanes.Result) []string {
	t.Helper()
	lost, err := lanes.Commit(context.Background(), pool, lanes.Batch{
		WorkerID: worker, Fences: []lanes.Fence{{EndpointID: "ep", Epoch: epoch}}, Results: results})
	if err != nil {
		t.Fatal(err)
	}
	return lost
}

// The worked example: order 42's "paid" fails, so "shipped" waits; order 43 is not held up.
func TestFailingHeadBlocksOnlyItsOwnKey(t *testing.T) {
	pool := setup(t)
	accept(t, pool, [2]string{"o42", "order.paid"}, [2]string{"o42", "order.shipped"}, [2]string{"o43", "order.paid"}, [2]string{"o43", "order.shipped"})

	h := heads(t, pool)
	if len(h) != 2 || h["o42"].EventType != "order.paid" || h["o43"].EventType != "order.paid" {
		t.Fatalf("heads = %+v", h)
	}
	commit(t, pool, 1,
		lanes.Result{Head: h["o42"], Outcome: lanes.Failed, Status: 500, Error: "HTTP 500", RetryIn: time.Hour},
		lanes.Result{Head: h["o43"], Outcome: lanes.Delivered, Status: 200})

	h = heads(t, pool)
	if len(h) != 1 || h["o43"].EventType != "order.shipped" {
		t.Fatalf("after failure, heads = %+v; want only o43's shipped", h)
	}
	var attempts int
	var lastErr string
	if err := pool.QueryRow(context.Background(), `SELECT attempts, last_error FROM lanes WHERE partition_key = 'o42'`).Scan(&attempts, &lastErr); err != nil {
		t.Fatal(err)
	}
	if attempts != 1 || lastErr != "HTTP 500" {
		t.Fatalf("o42 attempts=%d last_error=%q", attempts, lastErr)
	}
}

func TestThrottledLeavesLaneUntouched(t *testing.T) {
	pool := setup(t)
	accept(t, pool, [2]string{"o1", "order.paid"})
	h := heads(t, pool)["o1"]
	commit(t, pool, 1, lanes.Result{Head: h, Outcome: lanes.Throttled, Status: 429})
	again := heads(t, pool)["o1"]
	if again.Seq != 1 || again.Attempts != 0 {
		t.Fatalf("after 429, head = %+v; want seq 1 with no attempt counted", again)
	}
}

// Parking moves the head and everything after it, including events that arrive later, to
// the DLQ. Replay delivers them in their original order.
func TestParkedLaneHoldsLaterArrivalsAndReplaysInOrder(t *testing.T) {
	pool := setup(t)
	ctx := context.Background()
	accept(t, pool, [2]string{"o42", "order.paid"}, [2]string{"o42", "order.shipped"}, [2]string{"o43", "order.paid"})

	h := heads(t, pool)
	commit(t, pool, 1, lanes.Result{Head: h["o42"], Outcome: lanes.Failed, Status: 500, Error: "HTTP 500", Park: true})
	accept(t, pool, [2]string{"o42", "order.delivered"})

	if h := heads(t, pool); len(h) != 1 || h["o43"].Seq != 1 {
		t.Fatalf("heads while parked = %+v; want only o43", h)
	}
	dlq, err := lanes.DLQ(ctx, pool, "acme", "", 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(dlq) != 1 || dlq[0].PartitionKey != "o42" || dlq[0].HeadSeq != 1 || dlq[0].NextSeq != 4 {
		t.Fatalf("dlq = %+v; want o42 seqs [1,4)", dlq)
	}

	n, err := lanes.Replay(ctx, pool, "ep", nil)
	if err != nil || n != 1 {
		t.Fatalf("replay = %d, %v", n, err)
	}
	var got []string
	for range 3 {
		h := heads(t, pool)["o42"]
		got = append(got, h.EventType)
		commit(t, pool, 1, lanes.Result{Head: h, Outcome: lanes.Delivered, Status: 200})
	}
	if want := "[order.paid order.shipped order.delivered]"; fmt.Sprint(got) != want {
		t.Fatalf("replayed %v, want %s", got, want)
	}
	if dlq, _ := lanes.DLQ(ctx, pool, "", "", 10); len(dlq) != 0 {
		t.Fatalf("dlq not empty after replay: %+v", dlq)
	}
}

func TestReplaySelectedLanesOnly(t *testing.T) {
	pool := setup(t)
	accept(t, pool, [2]string{"a", "t"}, [2]string{"b", "t"})
	h := heads(t, pool)
	commit(t, pool, 1,
		lanes.Result{Head: h["a"], Outcome: lanes.Failed, Park: true},
		lanes.Result{Head: h["b"], Outcome: lanes.Failed, Park: true})
	n, err := lanes.Replay(context.Background(), pool, "ep", []int64{h["b"].LaneID})
	if err != nil || n != 1 {
		t.Fatalf("replay = %d, %v", n, err)
	}
	if got := heads(t, pool); len(got) != 1 || got["b"].Seq != 1 || got["b"].Attempts != 0 {
		t.Fatalf("heads = %+v; want only b, attempts reset", got)
	}
}

// A worker that lost its lease (another worker took over with a higher epoch) must not be
// able to move any lane, even though its request reached the partner.
func TestStaleOwnerCannotCommit(t *testing.T) {
	pool := setup(t)
	ctx := context.Background()
	accept(t, pool, [2]string{"o1", "order.paid"}, [2]string{"o1", "order.shipped"})
	h := heads(t, pool)["o1"]

	if _, err := pool.Exec(ctx, `UPDATE endpoint_leases SET owner = 'w2', epoch = 2`); err != nil {
		t.Fatal(err)
	}
	if lost := commit(t, pool, 1, lanes.Result{Head: h, Outcome: lanes.Delivered, Status: 200}); fmt.Sprint(lost) != "[ep]" {
		t.Fatalf("lost = %v; want [ep]", lost)
	}
	if again := heads(t, pool)["o1"]; again.Seq != 1 {
		t.Fatalf("stale commit moved the lane: head = %+v", again)
	}
	var n int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM attempts`).Scan(&n); err != nil || n != 0 {
		t.Fatalf("stale commit recorded %d attempts (%v)", n, err)
	}

	// The same worker with the old epoch is also rejected (it lost and re-gained the lease).
	if _, err := pool.Exec(ctx, `UPDATE endpoint_leases SET owner = $1, epoch = 3`, worker); err != nil {
		t.Fatal(err)
	}
	if lost := commit(t, pool, 1, lanes.Result{Head: h, Outcome: lanes.Delivered, Status: 200}); len(lost) != 1 {
		t.Fatalf("old epoch accepted after re-acquire: lost = %v", lost)
	}
	if lost := commit(t, pool, 3, lanes.Result{Head: h, Outcome: lanes.Delivered, Status: 200}); len(lost) != 0 {
		t.Fatalf("current epoch rejected: lost = %v", lost)
	}
	if again := heads(t, pool)["o1"]; again.EventType != "order.shipped" {
		t.Fatalf("head = %+v; want shipped", again)
	}
}

// A duplicate result (the same head reported twice, as after a redelivery) moves the lane once.
func TestDuplicateAckIsIgnored(t *testing.T) {
	pool := setup(t)
	accept(t, pool, [2]string{"o1", "a"}, [2]string{"o1", "b"}, [2]string{"o1", "c"})
	h := heads(t, pool)["o1"]
	commit(t, pool, 1, lanes.Result{Head: h, Outcome: lanes.Delivered})
	commit(t, pool, 1, lanes.Result{Head: h, Outcome: lanes.Delivered})
	if again := heads(t, pool)["o1"]; again.Seq != 2 {
		t.Fatalf("head seq = %d; want 2", again.Seq)
	}
}

func TestEndpointsWithWorkAndBackoff(t *testing.T) {
	pool := setup(t)
	ctx := context.Background()
	ids, err := lanes.EndpointsWithWork(ctx, pool, []string{"ep", "other"})
	if err != nil || len(ids) != 0 {
		t.Fatalf("idle: %v %v", ids, err)
	}
	accept(t, pool, [2]string{"o1", "a"})
	if ids, _ = lanes.EndpointsWithWork(ctx, pool, []string{"ep"}); fmt.Sprint(ids) != "[ep]" {
		t.Fatalf("with work: %v", ids)
	}
	commit(t, pool, 1, lanes.Result{Head: heads(t, pool)["o1"], Outcome: lanes.Failed, RetryIn: 300 * time.Millisecond})
	if ids, _ = lanes.EndpointsWithWork(ctx, pool, []string{"ep"}); len(ids) != 0 {
		t.Fatalf("backing off but reported as due: %v", ids)
	}
	time.Sleep(400 * time.Millisecond)
	if ids, _ = lanes.EndpointsWithWork(ctx, pool, []string{"ep"}); len(ids) != 1 {
		t.Fatalf("backoff over but not due: %v", ids)
	}
}

func TestCommitPersistsEndpointState(t *testing.T) {
	pool := setup(t)
	ctx := context.Background()
	until := time.Now().Add(30 * time.Second).Truncate(time.Millisecond)
	_, err := lanes.Commit(ctx, pool, lanes.Batch{WorkerID: worker, Fences: []lanes.Fence{{EndpointID: "ep", Epoch: 1}},
		States: []lanes.EndpointState{{EndpointID: "ep", PausedUntil: &until, Circuit: "open", CircuitUntil: &until}}})
	if err != nil {
		t.Fatal(err)
	}
	cfgs, err := admin.EndpointConfigs(ctx, pool, []string{"ep"})
	if err != nil {
		t.Fatal(err)
	}
	c := cfgs[0]
	if c.Circuit != "open" || c.PausedUntil == nil || !c.PausedUntil.Equal(until) || len(c.Keys) != 1 {
		t.Fatalf("config = %+v", c)
	}
}
