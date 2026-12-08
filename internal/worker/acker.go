package worker

import (
	"context"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/jeyaviknan/headway/internal/lanes"
)

// ackItem is one thing to record: an attempt result or a gate state change.
type ackItem struct {
	result *lanes.Result
	state  *lanes.EndpointState
}

// ackDone reports a committed (or abandoned) batch back to the scheduler.
type ackDone struct {
	results []lanes.Result
	lost    []lanes.Fence
	err     error // non-nil: nothing in the batch was recorded
}

// acker records results in batches. It commits whatever has queued up while the previous
// commit ran (natural group commit): one result per transaction when traffic is light,
// up to maxBatch under load.
type acker struct {
	pool     *pgxpool.Pool
	workerID string
	log      *slog.Logger
	in       chan ackItem
	out      chan<- ackDone
	maxBatch int
	giveUp   time.Duration // stop retrying a commit after this long (the lease is gone by then)
}

func (a *acker) run(ctx context.Context) {
	for {
		first, ok := <-a.in
		if !ok {
			return
		}
		b := lanes.Batch{WorkerID: a.workerID}
		add := func(it ackItem) {
			if it.result != nil {
				b.Results = append(b.Results, *it.result)
			}
			if it.state != nil {
				b.States = append(b.States, *it.state)
			}
		}
		add(first)
	more:
		for len(b.Results) < a.maxBatch {
			select {
			case it, ok := <-a.in:
				if !ok {
					break more
				}
				add(it)
			default:
				break more
			}
		}
		lost, err := a.commit(ctx, b)
		a.out <- ackDone{results: b.Results, lost: lost, err: err}
	}
}

func (a *acker) commit(ctx context.Context, b lanes.Batch) ([]lanes.Fence, error) {
	start := time.Now()
	wait := 50 * time.Millisecond
	for {
		lost, err := lanes.Commit(ctx, a.pool, b)
		if err == nil {
			mAckBatch.Observe(float64(len(b.Results)))
			mAckSeconds.Observe(time.Since(start).Seconds())
			return lost, nil
		}
		// Retrying is safe: every update is guarded by the head seq it expects.
		if ctx.Err() != nil || time.Since(start) > a.giveUp {
			a.log.Error("could not record results; their deliveries will be sent again", "results", len(b.Results), "err", err)
			return nil, err
		}
		a.log.Warn("ack commit failed, retrying", "err", err, "results", len(b.Results))
		select {
		case <-time.After(wait):
		case <-ctx.Done():
		}
		wait = min(wait*2, 2*time.Second)
	}
}
