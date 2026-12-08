package worker

import (
	"context"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/jeyaviknan/headway/internal/admin"
	"github.com/jeyaviknan/headway/internal/config"
	"github.com/jeyaviknan/headway/internal/lanes"
)

type leaseEventKind int

const (
	evAcquired leaseEventKind = iota // the worker now owns these endpoints
	evRenewed                        // these leases were extended
	evLost                           // these leases are gone (taken over, or expired)
	evRelease                        // please hand these endpoints back once they are idle
)

type leaseEvent struct {
	kind     leaseEventKind
	fences   []lanes.Fence
	tenants  map[string]string // endpoint -> tenant, for evAcquired
	deadline time.Time         // local deadline for evAcquired and evRenewed
}

// leaseManager keeps this worker's membership row fresh, works out which endpoints the
// worker should own, and acquires, renews and releases endpoint leases accordingly. It
// tells the scheduler about every change; the scheduler tells it when an endpoint it was
// asked to give back is idle.
//
// The local deadline of a lease is measured from when the renewal was sent, minus a
// margin, so it always falls before the expiry the database recorded. A worker that cannot
// renew (database unreachable, process paused) stops sending before anyone else can take
// its endpoints over.
type leaseManager struct {
	pool    *pgxpool.Pool
	cfg     config.Config
	log     *slog.Logger
	id      string
	name    string
	version string

	owned     map[string]int64 // endpoint -> epoch
	asked     map[string]bool  // release requested, waiting for the scheduler
	draining  bool
	lastRenew time.Time
	healthy   func(bool)

	events   chan<- leaseEvent
	releases <-chan lanes.Fence
	drain    <-chan struct{}
}

const leaseTick = 500 * time.Millisecond

// run loops until loop is cancelled. Database calls use ctx, which outlives the loop so
// a stop never interrupts a statement halfway.
func (lm *leaseManager) run(loop, ctx context.Context) {
	t := time.NewTicker(leaseTick)
	defer t.Stop()
	lm.tick(ctx)
	for {
		select {
		case <-loop.Done():
			return
		case <-lm.drain:
			lm.drain = nil
			lm.draining = true
			lm.tick(ctx)
		case f := <-lm.releases:
			lm.release(ctx, f)
		case <-t.C:
			lm.tick(ctx)
		}
	}
}

func (lm *leaseManager) emit(ctx context.Context, ev leaseEvent) {
	select {
	case lm.events <- ev:
	case <-ctx.Done():
	}
}

func (lm *leaseManager) tick(ctx context.Context) {
	if err := lm.heartbeat(ctx); err != nil {
		lm.log.Warn("heartbeat failed", "err", err)
		lm.healthy(false)
	} else {
		lm.healthy(!lm.draining)
	}
	if len(lm.owned) > 0 && time.Since(lm.lastRenew) >= lm.cfg.LeaseRenewEvery {
		lm.renew(ctx)
	}
	byTenant, desired, err := lm.desired(ctx)
	if err != nil {
		lm.log.Warn("membership query failed", "err", err)
		return
	}
	var rel []lanes.Fence
	for ep, epoch := range lm.owned {
		if !desired[ep] && !lm.asked[ep] {
			lm.asked[ep] = true
			rel = append(rel, lanes.Fence{EndpointID: ep, Epoch: epoch})
		}
	}
	if len(rel) > 0 {
		lm.emit(ctx, leaseEvent{kind: evRelease, fences: rel})
	}
	if lm.draining {
		return
	}
	var want []string
	for ep := range desired {
		if _, ok := lm.owned[ep]; !ok {
			want = append(want, ep)
		}
	}
	if len(want) > 0 {
		tenantOf := map[string]string{}
		for t, eps := range byTenant {
			for _, ep := range eps {
				tenantOf[ep] = t
			}
		}
		lm.acquire(ctx, want, tenantOf)
	}
}

func (lm *leaseManager) heartbeat(ctx context.Context) error {
	_, err := lm.pool.Exec(ctx, `
		INSERT INTO workers (id, name, version, draining) VALUES ($1, $2, $3, $4)
		ON CONFLICT (id) DO UPDATE SET heartbeat_at = now(), draining = EXCLUDED.draining`,
		lm.id, lm.name, lm.version, lm.draining)
	if err != nil {
		return err
	}
	// Forget workers that died without saying goodbye.
	_, err = lm.pool.Exec(ctx, `DELETE FROM workers WHERE heartbeat_at < now() - interval '10 minutes'`)
	return err
}

// desired returns every endpoint by tenant and the set this worker should own.
func (lm *leaseManager) desired(ctx context.Context) (map[string][]string, map[string]bool, error) {
	rows, err := lm.pool.Query(ctx, `
		SELECT id FROM workers
		WHERE NOT draining AND heartbeat_at > now() - $1::bigint * interval '1 millisecond'
		ORDER BY id`, lm.cfg.LeaseTTL.Milliseconds())
	if err != nil {
		return nil, nil, err
	}
	live, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, nil, err
	}
	byTenant, err := admin.EndpointIDs(ctx, lm.pool)
	if err != nil {
		return nil, nil, err
	}
	if lm.draining {
		return byTenant, map[string]bool{}, nil
	}
	return byTenant, assign(byTenant, live, lm.id), nil
}

func (lm *leaseManager) renew(ctx context.Context) {
	sent := time.Now()
	eps := make([]string, 0, len(lm.owned))
	epochs := make([]int64, 0, len(lm.owned))
	for ep, epoch := range lm.owned {
		eps, epochs = append(eps, ep), append(epochs, epoch)
	}
	// Rows are locked in endpoint order, the same order acks use, so they cannot deadlock.
	rows, err := lm.pool.Query(ctx, `
		WITH mine AS (
		    SELECT l.endpoint_id FROM endpoint_leases l
		    JOIN unnest($1::text[], $2::bigint[]) AS f(endpoint_id, epoch)
		      ON f.endpoint_id = l.endpoint_id AND f.epoch = l.epoch
		    WHERE l.owner = $3
		    ORDER BY l.endpoint_id
		    FOR UPDATE OF l
		)
		UPDATE endpoint_leases l SET expires_at = now() + $4::bigint * interval '1 millisecond'
		FROM mine WHERE l.endpoint_id = mine.endpoint_id
		RETURNING l.endpoint_id, l.epoch`, eps, epochs, lm.id, lm.cfg.LeaseTTL.Milliseconds())
	if err != nil {
		lm.log.Warn("lease renewal failed", "err", err, "owned", len(lm.owned))
		return
	}
	renewed, err := collectFences(rows)
	if err != nil {
		lm.log.Warn("lease renewal failed", "err", err)
		return
	}
	lm.lastRenew = sent
	still := map[string]bool{}
	for _, f := range renewed {
		still[f.EndpointID] = true
	}
	var lost []lanes.Fence
	for ep, epoch := range lm.owned {
		if !still[ep] {
			lost = append(lost, lanes.Fence{EndpointID: ep, Epoch: epoch})
			delete(lm.owned, ep)
			delete(lm.asked, ep)
		}
	}
	if len(lost) > 0 {
		lm.log.Warn("leases lost", "endpoints", len(lost))
		mLeaseLost.Add(float64(len(lost)))
		lm.emit(ctx, leaseEvent{kind: evLost, fences: lost})
	}
	lm.emit(ctx, leaseEvent{kind: evRenewed, fences: renewed, deadline: sent.Add(lm.cfg.LeaseTTL - lm.cfg.LeaseMargin)})
	mLeasesOwned.Set(float64(len(lm.owned)))
}

// acquire takes over endpoints that are free or whose lease expired. Rows locked by an
// in-progress ack of the previous owner are skipped and retried on the next tick, so a
// takeover never overlaps with the old owner's last commit; the epoch bump then makes any
// later commit by the old owner fail its fence.
func (lm *leaseManager) acquire(ctx context.Context, want []string, tenantOf map[string]string) {
	sent := time.Now()
	rows, err := lm.pool.Query(ctx, `
		WITH free AS (
		    SELECT endpoint_id FROM endpoint_leases
		    WHERE endpoint_id = ANY($1) AND (owner IS NULL OR expires_at < now())
		    ORDER BY endpoint_id
		    FOR UPDATE SKIP LOCKED
		)
		UPDATE endpoint_leases l
		SET owner = $2, epoch = l.epoch + 1, expires_at = now() + $3::bigint * interval '1 millisecond'
		FROM free WHERE l.endpoint_id = free.endpoint_id
		RETURNING l.endpoint_id, l.epoch`, want, lm.id, lm.cfg.LeaseTTL.Milliseconds())
	if err != nil {
		lm.log.Warn("lease acquire failed", "err", err)
		return
	}
	got, err := collectFences(rows)
	if err != nil || len(got) == 0 {
		return
	}
	tenants := map[string]string{}
	for _, f := range got {
		lm.owned[f.EndpointID] = f.Epoch
		tenants[f.EndpointID] = tenantOf[f.EndpointID]
	}
	if lm.lastRenew.IsZero() {
		lm.lastRenew = sent
	}
	lm.log.Info("leases acquired", "endpoints", len(got), "owned", len(lm.owned))
	mLeasesOwned.Set(float64(len(lm.owned)))
	lm.emit(ctx, leaseEvent{kind: evAcquired, fences: got, tenants: tenants, deadline: sent.Add(lm.cfg.LeaseTTL - lm.cfg.LeaseMargin)})
}

// release hands an endpoint back. The scheduler only asks once nothing is in flight and
// every result is committed, so the next owner starts exactly where this one stopped.
func (lm *leaseManager) release(ctx context.Context, f lanes.Fence) {
	if lm.owned[f.EndpointID] != f.Epoch {
		return
	}
	delete(lm.owned, f.EndpointID)
	delete(lm.asked, f.EndpointID)
	mLeasesOwned.Set(float64(len(lm.owned)))
	if _, err := lm.pool.Exec(ctx, `
		UPDATE endpoint_leases SET owner = NULL, expires_at = now()
		WHERE endpoint_id = $1 AND owner = $2 AND epoch = $3`, f.EndpointID, lm.id, f.Epoch); err != nil {
		lm.log.Warn("lease release failed; it will expire instead", "endpoint", f.EndpointID, "err", err)
	}
}

// shutdown releases whatever is still owned and removes the worker from the membership.
func (lm *leaseManager) shutdown(ctx context.Context) {
	if _, err := lm.pool.Exec(ctx, `UPDATE endpoint_leases SET owner = NULL, expires_at = now() WHERE owner = $1`, lm.id); err != nil {
		lm.log.Warn("final lease release failed", "err", err)
	}
	if _, err := lm.pool.Exec(ctx, `DELETE FROM workers WHERE id = $1`, lm.id); err != nil {
		lm.log.Warn("could not remove worker row", "err", err)
	}
	lm.owned = map[string]int64{}
	mLeasesOwned.Set(0)
}

func collectFences(rows pgx.Rows) ([]lanes.Fence, error) {
	var out []lanes.Fence
	var f lanes.Fence
	_, err := pgx.ForEachRow(rows, []any{&f.EndpointID, &f.Epoch}, func() error {
		out = append(out, f)
		return nil
	})
	return out, err
}
