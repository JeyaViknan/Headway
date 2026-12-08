// Package lanes holds the SQL that moves events through lanes. A lane is one
// (endpoint, partition key) queue: head_seq is the next event to deliver, next_seq the
// tail. Only the worker that owns the endpoint (by lease) reads heads and writes results,
// and every write is fenced by that lease's epoch.
package lanes

import (
	"context"
	"fmt"
	"sort"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/jeyaviknan/headway/internal/db"
)

// Head is the next delivery of a lane, with everything needed to send it.
type Head struct {
	LaneID       int64
	EndpointID   string
	TenantID     string
	PartitionKey string
	Seq          int64
	Attempts     int // failed attempts so far on this head
	DeliveryID   int64
	EventID      int64
	EventType    string
	Payload      []byte
	AcceptedAt   time.Time
	ReadyAt      time.Time // when the head became due (now, or the end of its backoff)
}

// ReadyHeads returns up to limit heads of an endpoint's lanes that are due now, the
// longest-waiting first, skipping lanes the caller already has in flight.
func ReadyHeads(ctx context.Context, q db.Querier, endpointID string, exclude []int64, limit int) ([]Head, error) {
	if exclude == nil {
		exclude = []int64{}
	}
	rows, err := q.Query(ctx, `
		SELECT l.id, l.endpoint_id, l.tenant_id, l.partition_key, l.head_seq, l.attempts,
		       d.id, e.id, e.type, e.payload, e.accepted_at, l.ready_at
		FROM lanes l
		JOIN deliveries d ON d.lane_id = l.id AND d.seq = l.head_seq
		JOIN events e ON e.id = d.event_id
		WHERE l.endpoint_id = $1 AND l.state = 'ready' AND l.ready_at <= now()
		  AND NOT (l.id = ANY($2))
		ORDER BY l.ready_at, l.id
		LIMIT $3`, endpointID, exclude, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (Head, error) {
		var h Head
		err := r.Scan(&h.LaneID, &h.EndpointID, &h.TenantID, &h.PartitionKey, &h.Seq, &h.Attempts,
			&h.DeliveryID, &h.EventID, &h.EventType, &h.Payload, &h.AcceptedAt, &h.ReadyAt)
		return h, err
	})
}

// EndpointsWithWork returns which of the given endpoints have a lane head due now.
// It is the cheap poll that tells a worker an idle endpoint has new work.
func EndpointsWithWork(ctx context.Context, q db.Querier, endpointIDs []string) ([]string, error) {
	rows, err := q.Query(ctx, `
		SELECT e.id FROM unnest($1::text[]) AS e(id)
		WHERE EXISTS (SELECT 1 FROM lanes l
		              WHERE l.endpoint_id = e.id AND l.state = 'ready' AND l.ready_at <= now())`, endpointIDs)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[string])
}

// Outcome is what happened to one delivery attempt.
type Outcome int

const (
	// Delivered: the partner answered 2xx. The lane advances.
	Delivered Outcome = iota
	// Failed: an error, timeout or non-2xx. The head stays and is retried later, or the lane is parked.
	Failed
	// Throttled: the partner answered 429. The lane is untouched; the endpoint pauses.
	Throttled
)

func (o Outcome) String() string {
	switch o {
	case Delivered:
		return "delivered"
	case Failed:
		return "failed"
	default:
		return "throttled"
	}
}

// Result is one finished attempt, ready to be recorded.
type Result struct {
	Head      Head
	Epoch     int64 // lease epoch the head was read under; the commit is fenced on it
	Outcome   Outcome
	Status    int    // HTTP status, 0 on a transport error
	Error     string // short description for failures
	StartedAt time.Time
	Duration  time.Duration
	RetryIn   time.Duration // Failed only: backoff before the next attempt
	Park      bool          // Failed only: attempts are used up, park the lane (DLQ)
}

// EndpointState is endpoint-level gate state that must survive a change of owner.
type EndpointState struct {
	EndpointID   string
	Epoch        int64
	PausedUntil  *time.Time // Retry-After
	Circuit      string     // closed | open | half_open
	CircuitUntil *time.Time
}

// Fence is the lease a worker believes it holds on an endpoint.
type Fence struct {
	EndpointID string
	Epoch      int64
}

// Batch is everything a worker records in one transaction.
type Batch struct {
	WorkerID string
	Results  []Result
	States   []EndpointState
}

func (b Batch) fences() []Fence {
	seen := map[Fence]bool{}
	var out []Fence
	add := func(f Fence) {
		if !seen[f] {
			seen[f] = true
			out = append(out, f)
		}
	}
	for _, r := range b.Results {
		add(Fence{r.Head.EndpointID, r.Epoch})
	}
	for _, s := range b.States {
		add(Fence{s.EndpointID, s.Epoch})
	}
	return out
}

// Commit records a batch in one transaction, but only for endpoints whose lease is still
// held by this worker with the epoch each result was read under. The lease rows are locked
// FOR SHARE first, so a takeover (which updates the lease row) waits until this commit is
// done, and then resumes from the heads written here. Results whose fence failed are
// discarded and their fences returned as lost: those deliveries will be sent again by the
// new owner, with the same delivery ids.
func Commit(ctx context.Context, pool *pgxpool.Pool, b Batch) (lost []Fence, err error) {
	fences := b.fences()
	err = db.InTx(ctx, pool, func(tx pgx.Tx) error {
		lost = lost[:0]
		valid, err := checkFences(ctx, tx, b.WorkerID, fences)
		if err != nil {
			return err
		}
		for _, f := range fences {
			if !valid[f] {
				lost = append(lost, f)
			}
		}

		results := make([]Result, 0, len(b.Results))
		for _, r := range b.Results {
			if valid[Fence{r.Head.EndpointID, r.Epoch}] {
				results = append(results, r)
			}
		}
		// Same lock order as ingest (endpoint, partition key) so the two cannot deadlock.
		sort.Slice(results, func(i, j int) bool {
			a, c := results[i].Head, results[j].Head
			if a.EndpointID != c.EndpointID {
				return a.EndpointID < c.EndpointID
			}
			return a.PartitionKey < c.PartitionKey
		})

		batch := &pgx.Batch{}
		for _, r := range results {
			h := r.Head
			switch r.Outcome {
			case Delivered:
				batch.Queue(`
					UPDATE lanes SET head_seq = head_seq + 1,
					       state = CASE WHEN head_seq + 1 = next_seq THEN 'idle' ELSE 'ready' END,
					       attempts = 0, last_error = NULL, ready_at = now()
					WHERE id = $1 AND head_seq = $2 AND state = 'ready'`, h.LaneID, h.Seq)
				batch.Queue(`UPDATE deliveries SET delivered_at = coalesce(delivered_at, now()) WHERE id = $1`, h.DeliveryID)
			case Failed:
				batch.Queue(`
					UPDATE lanes SET attempts = attempts + 1, last_error = $3,
					       state = CASE WHEN $4::boolean THEN 'parked' ELSE 'ready' END,
					       parked_at = CASE WHEN $4::boolean THEN now() END,
					       ready_at = now() + $5::bigint * interval '1 millisecond'
					WHERE id = $1 AND head_seq = $2 AND state = 'ready'`,
					h.LaneID, h.Seq, r.Error, r.Park, r.RetryIn.Milliseconds())
			}
		}
		for _, s := range b.States {
			if valid[Fence{s.EndpointID, s.Epoch}] {
				batch.Queue(`UPDATE endpoints SET paused_until = $2, circuit_state = $3, circuit_until = $4 WHERE id = $1`,
					s.EndpointID, s.PausedUntil, s.Circuit, s.CircuitUntil)
			}
		}
		if batch.Len() > 0 {
			if err := tx.SendBatch(ctx, batch).Close(); err != nil {
				return err
			}
		}

		if len(results) > 0 {
			_, err = tx.CopyFrom(ctx, pgx.Identifier{"attempts"},
				[]string{"delivery_id", "attempt", "worker_id", "started_at", "duration_ms", "status", "outcome", "error"},
				pgx.CopyFromSlice(len(results), func(i int) ([]any, error) {
					r := results[i]
					var status *int
					if r.Status != 0 {
						status = &r.Status
					}
					var msg *string
					if r.Error != "" {
						msg = &r.Error
					}
					return []any{r.Head.DeliveryID, r.Head.Attempts + 1, b.WorkerID, r.StartedAt,
						int(r.Duration.Milliseconds()), status, r.Outcome.String(), msg}, nil
				}))
			if err != nil {
				return fmt.Errorf("record attempts: %w", err)
			}
		}
		return nil
	})
	return lost, err
}

func checkFences(ctx context.Context, tx pgx.Tx, workerID string, fences []Fence) (map[Fence]bool, error) {
	valid := map[Fence]bool{}
	if len(fences) == 0 {
		return valid, nil
	}
	eps := make([]string, len(fences))
	epochs := make([]int64, len(fences))
	for i, f := range fences {
		eps[i], epochs[i] = f.EndpointID, f.Epoch
	}
	rows, err := tx.Query(ctx, `
		SELECT l.endpoint_id, l.epoch
		FROM endpoint_leases l
		JOIN unnest($1::text[], $2::bigint[]) AS f(endpoint_id, epoch)
		  ON f.endpoint_id = l.endpoint_id AND f.epoch = l.epoch
		WHERE l.owner = $3
		ORDER BY l.endpoint_id
		FOR SHARE OF l`, eps, epochs, workerID)
	if err != nil {
		return nil, err
	}
	var f Fence
	_, err = pgx.ForEachRow(rows, []any{&f.EndpointID, &f.Epoch}, func() error {
		valid[f] = true
		return nil
	})
	return valid, err
}

// ParkedLane is one lane in the DLQ: its head and every later event.
type ParkedLane struct {
	LaneID       int64     `json:"lane_id"`
	TenantID     string    `json:"tenant_id"`
	EndpointID   string    `json:"endpoint_id"`
	PartitionKey string    `json:"partition_key"`
	HeadSeq      int64     `json:"head_seq"` // first seq in the DLQ
	NextSeq      int64     `json:"next_seq"` // seqs [head_seq, next_seq) are in the DLQ
	Attempts     int       `json:"attempts"`
	LastError    string    `json:"last_error"`
	ParkedAt     time.Time `json:"parked_at"`
}

// DLQ lists parked lanes, optionally for one tenant or one endpoint.
func DLQ(ctx context.Context, q db.Querier, tenantID, endpointID string, limit int) ([]ParkedLane, error) {
	rows, err := q.Query(ctx, `
		SELECT id, tenant_id, endpoint_id, partition_key, head_seq, next_seq, attempts,
		       coalesce(last_error, ''), parked_at
		FROM lanes
		WHERE state = 'parked' AND ($1 = '' OR tenant_id = $1) AND ($2 = '' OR endpoint_id = $2)
		ORDER BY parked_at, id
		LIMIT $3`, tenantID, endpointID, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (ParkedLane, error) {
		var p ParkedLane
		err := r.Scan(&p.LaneID, &p.TenantID, &p.EndpointID, &p.PartitionKey, &p.HeadSeq, &p.NextSeq,
			&p.Attempts, &p.LastError, &p.ParkedAt)
		return p, err
	})
}

// Replay un-parks lanes of an endpoint (all of them, or just laneIDs). Each lane then
// delivers its backlog in seq order, ahead of anything newer, because it is the same lane.
// Attempts restart from zero. Returns how many lanes were un-parked.
func Replay(ctx context.Context, q db.Querier, endpointID string, laneIDs []int64) (int64, error) {
	tag, err := q.Exec(ctx, `
		UPDATE lanes SET state = 'ready', attempts = 0, ready_at = now(), parked_at = NULL
		WHERE state = 'parked' AND endpoint_id = $1 AND ($2::bigint[] IS NULL OR id = ANY($2))`,
		endpointID, laneIDs)
	return tag.RowsAffected(), err
}
