package ingest_test

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/jeyaviknan/headway/internal/admin"
	"github.com/jeyaviknan/headway/internal/db/dbtest"
	"github.com/jeyaviknan/headway/internal/ingest"
	"github.com/jeyaviknan/headway/internal/lanes"
)

func seed(t *testing.T, pool *pgxpool.Pool, tenant string, endpoints map[string][]string) {
	t.Helper()
	ctx := context.Background()
	if _, err := admin.UpsertTenant(ctx, pool, admin.Tenant{ID: tenant}); err != nil {
		t.Fatal(err)
	}
	for id, types := range endpoints {
		if _, err := admin.UpsertEndpoint(ctx, pool, admin.Endpoint{ID: id, TenantID: tenant, URL: "http://partner.test/" + id, EventTypes: types}); err != nil {
			t.Fatal(err)
		}
	}
}

func ev(key, typ, ikey string) ingest.Event {
	return ingest.Event{PartitionKey: key, Type: typ, IdempotencyKey: ikey, Payload: json.RawMessage(`{"k":"` + key + `"}`)}
}

func TestAcceptFansOutWithDenseSeqPerLane(t *testing.T) {
	pool := dbtest.New(t)
	ctx := context.Background()
	seed(t, pool, "acme", map[string][]string{"all": {"*"}, "orders": {"order.*"}, "none": {"refund.issued"}})

	got, err := ingest.Accept(ctx, pool, "acme", []ingest.Event{
		ev("o42", "order.paid", "a"),
		ev("o43", "order.paid", "b"),
		ev("o42", "payment.captured", "c"),
		ev("o42", "order.shipped", "d"),
	})
	if err != nil {
		t.Fatal(err)
	}
	type lane struct{ ep, key string }
	seqs := map[lane][]int64{}
	keys := []string{"o42", "o43", "o42", "o42"}
	for i, a := range got {
		if a.Duplicate || a.EventID == 0 {
			t.Fatalf("event %d: %+v", i, a)
		}
		for _, d := range a.Deliveries {
			l := lane{d.EndpointID, keys[i]}
			seqs[l] = append(seqs[l], d.Seq)
		}
	}
	want := map[lane][]int64{
		{"all", "o42"}: {1, 2, 3}, {"all", "o43"}: {1},
		{"orders", "o42"}: {1, 2}, {"orders", "o43"}: {1},
	}
	if fmt.Sprint(seqs) != fmt.Sprint(want) {
		t.Fatalf("seqs = %v, want %v", seqs, want)
	}

	// A second batch continues each lane where it stopped.
	got, err = ingest.Accept(ctx, pool, "acme", []ingest.Event{ev("o42", "order.refunded", "e")})
	if err != nil {
		t.Fatal(err)
	}
	for _, d := range got[0].Deliveries {
		if want := map[string]int64{"all": 4, "orders": 3}[d.EndpointID]; d.Seq != want {
			t.Fatalf("%s seq = %d, want %d", d.EndpointID, d.Seq, want)
		}
	}
}

func TestAcceptIsIdempotent(t *testing.T) {
	pool := dbtest.New(t)
	ctx := context.Background()
	seed(t, pool, "acme", map[string][]string{"all": {"*"}})

	first, err := ingest.Accept(ctx, pool, "acme", []ingest.Event{ev("o1", "order.paid", "k1"), ev("o1", "order.shipped", "k2")})
	if err != nil {
		t.Fatal(err)
	}
	// A producer retry, with the same key twice in one batch and one new event.
	again, err := ingest.Accept(ctx, pool, "acme", []ingest.Event{ev("o1", "order.shipped", "k2"), ev("o1", "order.paid", "k1"), ev("o1", "order.paid", "k1"), ev("o1", "x", "k3")})
	if err != nil {
		t.Fatal(err)
	}
	if !again[0].Duplicate || again[0].EventID != first[1].EventID || fmt.Sprint(again[0].Deliveries) != fmt.Sprint(first[1].Deliveries) {
		t.Fatalf("retry of k2 = %+v, want ids of %+v", again[0], first[1])
	}
	if !again[1].Duplicate || !again[2].Duplicate || again[2].EventID != first[0].EventID {
		t.Fatalf("retry of k1 = %+v %+v", again[1], again[2])
	}
	if again[3].Duplicate || again[3].Deliveries[0].Seq != 3 {
		t.Fatalf("new event = %+v, want seq 3", again[3])
	}
	var n int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM deliveries`).Scan(&n); err != nil || n != 3 {
		t.Fatalf("deliveries = %d (%v), want 3", n, err)
	}
}

func TestAcceptRejectsInvalidEvents(t *testing.T) {
	for _, e := range []ingest.Event{
		{Type: "t", IdempotencyKey: "i", Payload: json.RawMessage(`{}`)},
		{PartitionKey: "p", IdempotencyKey: "i", Payload: json.RawMessage(`{}`)},
		{PartitionKey: "p", Type: "t", Payload: json.RawMessage(`{}`)},
		{PartitionKey: "p", Type: "t", IdempotencyKey: "i", Payload: json.RawMessage(`{`)},
	} {
		if err := e.Validate(); err == nil {
			t.Errorf("%+v: expected an error", e)
		}
	}
}

// Many producers write the same keys at once. Every lane must get dense seqs, and the two
// endpoints must see each key's events in the same relative order (the order in which
// the accept transactions committed). Deadlocks would surface as errors here.
func TestConcurrentAcceptsAgreeOnOrderAcrossEndpoints(t *testing.T) {
	pool := dbtest.New(t)
	ctx := context.Background()
	seed(t, pool, "acme", map[string][]string{"a": {"*"}, "b": {"*"}})

	const producers, batches, perBatch = 12, 15, 20
	keys := []string{"k1", "k2", "k3", "k4", "k5"}
	var wg sync.WaitGroup
	errs := make(chan error, producers)
	for p := range producers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r := rand.New(rand.NewPCG(uint64(p), 7))
			for b := range batches {
				evs := make([]ingest.Event, perBatch)
				for i := range evs {
					evs[i] = ev(keys[r.IntN(len(keys))], "t", fmt.Sprintf("p%d-b%d-%d", p, b, i))
				}
				if _, err := ingest.Accept(ctx, pool, "acme", evs); err != nil {
					errs <- err
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}

	rows, err := pool.Query(ctx, `
		SELECT l.endpoint_id, l.partition_key, l.next_seq, array_agg(d.event_id ORDER BY d.seq), array_agg(d.seq ORDER BY d.seq)
		FROM lanes l JOIN deliveries d ON d.lane_id = l.id
		GROUP BY l.id ORDER BY l.partition_key, l.endpoint_id`)
	if err != nil {
		t.Fatal(err)
	}
	order := map[string]map[string][]int64{}
	total := 0
	for rows.Next() {
		var ep, key string
		var next int64
		var events, seqs []int64
		if err := rows.Scan(&ep, &key, &next, &events, &seqs); err != nil {
			t.Fatal(err)
		}
		for i, s := range seqs {
			if s != int64(i+1) {
				t.Fatalf("lane %s/%s: seqs not dense: %v", ep, key, seqs)
			}
		}
		if next != int64(len(seqs)+1) {
			t.Fatalf("lane %s/%s: next_seq %d after %d deliveries", ep, key, next, len(seqs))
		}
		if order[key] == nil {
			order[key] = map[string][]int64{}
		}
		order[key][ep] = events
		total += len(events)
	}
	if total != 2*producers*batches*perBatch {
		t.Fatalf("deliveries = %d, want %d", total, 2*producers*batches*perBatch)
	}
	for key, byEp := range order {
		if fmt.Sprint(byEp["a"]) != fmt.Sprint(byEp["b"]) {
			t.Fatalf("key %s: endpoints disagree on order", key)
		}
	}
}

// Producers append to a lane while a consumer delivers its head as fast as it can. Lanes
// flip between idle and ready under both writers; nothing may be skipped or repeated.
func TestAcceptRacingWithDeliveryLosesNothing(t *testing.T) {
	pool := dbtest.New(t)
	ctx := context.Background()
	seed(t, pool, "acme", map[string][]string{"ep": {"*"}})
	if _, err := pool.Exec(ctx, `UPDATE endpoint_leases SET owner = 'w', epoch = 1, expires_at = 'infinity'`); err != nil {
		t.Fatal(err)
	}

	const total = 400
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := range total {
			if _, err := ingest.Accept(ctx, pool, "acme", []ingest.Event{ev(fmt.Sprintf("k%d", i%3), "t", fmt.Sprint(i))}); err != nil {
				t.Error(err)
				return
			}
		}
	}()

	delivered := map[string][]int64{}
	count := 0
	producing := true
	for producing || count < total {
		select {
		case <-done:
			producing = false
		default:
		}
		heads, err := lanes.ReadyHeads(ctx, pool, "ep", nil, 10)
		if err != nil {
			t.Fatal(err)
		}
		if len(heads) == 0 && !producing {
			break
		}
		var results []lanes.Result
		for _, h := range heads {
			results = append(results, lanes.Result{Head: h, Outcome: lanes.Delivered})
			delivered[h.PartitionKey] = append(delivered[h.PartitionKey], h.Seq)
			count++
		}
		lost, err := lanes.Commit(ctx, pool, lanes.Batch{WorkerID: "w", Fences: []lanes.Fence{{EndpointID: "ep", Epoch: 1}}, Results: results})
		if err != nil || len(lost) > 0 {
			t.Fatalf("commit: lost=%v err=%v", lost, err)
		}
	}
	if count != total {
		t.Fatalf("delivered %d, want %d", count, total)
	}
	for key, seqs := range delivered {
		for i, s := range seqs {
			if s != int64(i+1) {
				t.Fatalf("key %s delivered out of order or twice: %v", key, seqs)
			}
		}
	}
	var notIdle int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM lanes WHERE state <> 'idle' OR head_seq <> next_seq`).Scan(&notIdle); err != nil || notIdle != 0 {
		t.Fatalf("lanes not idle at the end: %d (%v)", notIdle, err)
	}
}
