// Package ingest accepts events. One transaction stores the events, appends one delivery
// per subscribed endpoint to that endpoint's lane, and assigns each delivery its place
// (seq) in the lane. A 202 is only returned after that transaction commits.
package ingest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/jeyaviknan/headway/internal/db"
)

// Event is one event as submitted by a producer.
type Event struct {
	PartitionKey   string          `json:"partition_key"`
	Type           string          `json:"type"`
	Payload        json.RawMessage `json:"payload"`
	IdempotencyKey string          `json:"idempotency_key"`
}

// Delivery identifies one copy of an event on its way to one endpoint.
type Delivery struct {
	EndpointID string `json:"endpoint_id"`
	DeliveryID int64  `json:"delivery_id"`
	Seq        int64  `json:"seq"`
}

// Accepted is the result for one submitted event.
type Accepted struct {
	EventID    int64      `json:"event_id"`
	Duplicate  bool       `json:"duplicate,omitempty"` // the idempotency key was seen before; ids are the original ones
	Deliveries []Delivery `json:"deliveries"`
}

// ErrInvalid wraps validation errors so the API can answer 400.
var ErrInvalid = errors.New("invalid event")

// Validate checks the fields a producer must supply.
func (e Event) Validate() error {
	switch {
	case e.PartitionKey == "":
		return fmt.Errorf("%w: partition_key is required", ErrInvalid)
	case e.Type == "":
		return fmt.Errorf("%w: type is required", ErrInvalid)
	case e.IdempotencyKey == "":
		return fmt.Errorf("%w: idempotency_key is required", ErrInvalid)
	case len(e.Payload) == 0 || !json.Valid(e.Payload):
		return fmt.Errorf("%w: payload must be valid JSON", ErrInvalid)
	}
	return nil
}

// Accept stores events for one tenant and fans each one out to the tenant's subscribed
// endpoints, all in one transaction. Results are in the same order as events.
//
// Ordering: each delivery's seq comes from its lane's next_seq counter, incremented under
// the lane's row lock in this same transaction. So seq k+1 can never commit before seq k,
// and a worker that sees next_seq = n knows every seq below n is committed. Lanes are
// locked in (endpoint, partition key) order so concurrent batches cannot deadlock, and
// two events for one key get the same relative order at every endpoint.
func Accept(ctx context.Context, pool *pgxpool.Pool, tenantID string, events []Event) ([]Accepted, error) {
	for i, e := range events {
		if err := e.Validate(); err != nil {
			return nil, fmt.Errorf("event %d: %w", i, err)
		}
	}
	var out []Accepted
	err := db.InTx(ctx, pool, func(tx pgx.Tx) error {
		var err error
		out, err = accept(ctx, tx, tenantID, events)
		return err
	})
	return out, err
}

type laneKey struct{ endpoint, key string }

func accept(ctx context.Context, tx pgx.Tx, tenantID string, events []Event) ([]Accepted, error) {
	// 1. Insert events. A repeated idempotency key inserts nothing and keeps the original.
	keys := make([]string, len(events))
	pkeys := make([]string, len(events))
	types := make([]string, len(events))
	payloads := make([][]byte, len(events))
	for i, e := range events {
		keys[i], pkeys[i], types[i], payloads[i] = e.IdempotencyKey, e.PartitionKey, e.Type, e.Payload
	}
	rows, err := tx.Query(ctx, `
		INSERT INTO events (tenant_id, partition_key, type, payload, idempotency_key)
		SELECT $1, u.pkey, u.type, u.payload, u.ikey
		FROM unnest($2::text[], $3::text[], $4::bytea[], $5::text[]) WITH ORDINALITY AS u(pkey, type, payload, ikey, ord)
		ORDER BY u.ord
		ON CONFLICT (tenant_id, idempotency_key) DO NOTHING
		RETURNING id, idempotency_key`, tenantID, pkeys, types, payloads, keys)
	if err != nil {
		return nil, err
	}
	newID := map[string]int64{}
	for rows.Next() {
		var id int64
		var k string
		if err := rows.Scan(&id, &k); err != nil {
			return nil, err
		}
		newID[k] = id
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	out := make([]Accepted, len(events))
	fresh := map[int64]bool{} // event ids inserted by this call, fanned out once each
	var dupKeys []string
	for i, e := range events {
		if id, ok := newID[e.IdempotencyKey]; ok {
			out[i].EventID = id
			if fresh[id] {
				out[i].Duplicate = true // same key twice in one batch
			}
			fresh[id] = true
			continue
		}
		out[i].Duplicate = true
		dupKeys = append(dupKeys, e.IdempotencyKey)
	}
	if len(dupKeys) > 0 {
		if err := fillDuplicates(ctx, tx, tenantID, events, dupKeys, out); err != nil {
			return nil, err
		}
	}
	if len(fresh) == 0 {
		return out, nil
	}

	// 2. Work out which endpoints get each new event, grouped by lane in submission order.
	subs, err := subscriptions(ctx, tx, tenantID)
	if err != nil {
		return nil, err
	}
	type pending struct {
		index int // position in events/out
		lane  laneKey
	}
	var fanout []pending
	count := map[laneKey]int64{}
	seen := map[int64]bool{}
	for i, e := range events {
		id := out[i].EventID
		if !fresh[id] || seen[id] {
			continue
		}
		seen[id] = true
		for _, s := range subs {
			if matches(s.types, e.Type) {
				lk := laneKey{s.id, e.PartitionKey}
				fanout = append(fanout, pending{i, lk})
				count[lk]++
			}
		}
	}
	if len(fanout) == 0 {
		return out, nil
	}

	// 3. Reserve seq numbers: one upsert per lane, locked in sorted order.
	lanes := make([]laneKey, 0, len(count))
	for lk := range count {
		lanes = append(lanes, lk)
	}
	sort.Slice(lanes, func(a, b int) bool {
		if lanes[a].endpoint != lanes[b].endpoint {
			return lanes[a].endpoint < lanes[b].endpoint
		}
		return lanes[a].key < lanes[b].key
	})
	eps := make([]string, len(lanes))
	lkeys := make([]string, len(lanes))
	ns := make([]int64, len(lanes))
	for i, lk := range lanes {
		eps[i], lkeys[i], ns[i] = lk.endpoint, lk.key, count[lk]
	}
	rows, err = tx.Query(ctx, `
		INSERT INTO lanes AS l (endpoint_id, partition_key, tenant_id, state, head_seq, next_seq, ready_at)
		SELECT u.endpoint_id, u.pkey, $1, 'ready', 1, 1 + u.n, now()
		FROM unnest($2::text[], $3::text[], $4::bigint[]) AS u(endpoint_id, pkey, n)
		ORDER BY u.endpoint_id, u.pkey
		ON CONFLICT (endpoint_id, partition_key) DO UPDATE
		SET next_seq = l.next_seq + EXCLUDED.next_seq - 1,
		    state    = CASE WHEN l.state = 'idle' THEN 'ready' ELSE l.state END,
		    ready_at = CASE WHEN l.state = 'idle' THEN now() ELSE l.ready_at END
		RETURNING l.id, l.endpoint_id, l.partition_key, l.next_seq`, tenantID, eps, lkeys, ns)
	if err != nil {
		return nil, err
	}
	type reserved struct {
		laneID  int64
		nextSeq int64 // next seq to hand out within this batch
	}
	res := map[laneKey]*reserved{}
	for rows.Next() {
		var lk laneKey
		var id, next int64
		if err := rows.Scan(&id, &lk.endpoint, &lk.key, &next); err != nil {
			return nil, err
		}
		res[lk] = &reserved{laneID: id, nextSeq: next - count[lk]}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	// 4. Insert the deliveries with their seq, in submission order within each lane.
	laneIDs := make([]int64, len(fanout))
	seqs := make([]int64, len(fanout))
	eventIDs := make([]int64, len(fanout))
	for i, p := range fanout {
		r := res[p.lane]
		laneIDs[i], seqs[i], eventIDs[i] = r.laneID, r.nextSeq, out[p.index].EventID
		r.nextSeq++
	}
	rows, err = tx.Query(ctx, `
		INSERT INTO deliveries (lane_id, seq, event_id)
		SELECT * FROM unnest($1::bigint[], $2::bigint[], $3::bigint[])
		RETURNING id, lane_id, seq`, laneIDs, seqs, eventIDs)
	if err != nil {
		return nil, err
	}
	type laneSeq struct{ lane, seq int64 }
	ids := map[laneSeq]int64{}
	for rows.Next() {
		var id, lane, seq int64
		if err := rows.Scan(&id, &lane, &seq); err != nil {
			return nil, err
		}
		ids[laneSeq{lane, seq}] = id
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	for i, p := range fanout {
		out[p.index].Deliveries = append(out[p.index].Deliveries, Delivery{
			EndpointID: p.lane.endpoint,
			DeliveryID: ids[laneSeq{laneIDs[i], seqs[i]}],
			Seq:        seqs[i],
		})
	}
	// Repeats of a key inside one batch report the same ids as the first copy.
	first := map[int64]int{}
	for i := range out {
		if j, ok := first[out[i].EventID]; ok && out[i].Deliveries == nil {
			out[i].Deliveries = out[j].Deliveries
		} else if !ok {
			first[out[i].EventID] = i
		}
	}
	return out, nil
}

// fillDuplicates loads the original event and delivery ids for repeated idempotency keys,
// so a producer retry gets exactly the answer the first attempt got.
func fillDuplicates(ctx context.Context, tx pgx.Tx, tenantID string, events []Event, dupKeys []string, out []Accepted) error {
	rows, err := tx.Query(ctx, `
		SELECT e.idempotency_key, e.id, l.endpoint_id, d.id, d.seq
		FROM events e
		LEFT JOIN deliveries d ON d.event_id = e.id
		LEFT JOIN lanes l ON l.id = d.lane_id
		WHERE e.tenant_id = $1 AND e.idempotency_key = ANY($2)
		ORDER BY e.id, l.endpoint_id`, tenantID, dupKeys)
	if err != nil {
		return err
	}
	type orig struct {
		id         int64
		deliveries []Delivery
	}
	byKey := map[string]*orig{}
	for rows.Next() {
		var k string
		var id int64
		var ep *string
		var did, seq *int64
		if err := rows.Scan(&k, &id, &ep, &did, &seq); err != nil {
			return err
		}
		o := byKey[k]
		if o == nil {
			o = &orig{id: id}
			byKey[k] = o
		}
		if ep != nil {
			o.deliveries = append(o.deliveries, Delivery{EndpointID: *ep, DeliveryID: *did, Seq: *seq})
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	for i, e := range events {
		if !out[i].Duplicate || out[i].EventID != 0 {
			continue
		}
		o := byKey[e.IdempotencyKey]
		if o == nil {
			return fmt.Errorf("idempotency key %q conflicted but no event was found", e.IdempotencyKey)
		}
		out[i].EventID, out[i].Deliveries = o.id, o.deliveries
	}
	return nil
}

type subscription struct {
	id    string
	types []string
}

func subscriptions(ctx context.Context, tx pgx.Tx, tenantID string) ([]subscription, error) {
	rows, err := tx.Query(ctx,
		`SELECT id, event_types FROM endpoints WHERE tenant_id = $1 AND enabled ORDER BY id`, tenantID)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (subscription, error) {
		var s subscription
		err := r.Scan(&s.id, &s.types)
		return s, err
	})
}

// matches reports whether an event type matches any subscription pattern:
// "*" (everything), "order.*" (a prefix) or an exact type.
func matches(patterns []string, eventType string) bool {
	for _, p := range patterns {
		switch {
		case p == "*", p == eventType:
			return true
		case strings.HasSuffix(p, ".*") && strings.HasPrefix(eventType, strings.TrimSuffix(p, "*")):
			return true
		}
	}
	return false
}
