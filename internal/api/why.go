package api

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// A reason is one thing currently slowing a tenant down, with how many events it holds up.
type reason struct {
	Code     string `json:"code"`
	Endpoint string `json:"endpoint,omitempty"`
	Events   int64  `json:"events_affected"`
	Detail   string `json:"detail"`
}

type endpointWhy struct {
	ID              string     `json:"id"`
	Enabled         bool       `json:"enabled"`
	Owner           *string    `json:"owner"`
	LeaseValid      bool       `json:"lease_valid"`
	PausedUntil     *time.Time `json:"paused_until,omitempty"`
	Circuit         string     `json:"circuit"`
	CircuitUntil    *time.Time `json:"circuit_until,omitempty"`
	RatePerSec      float64    `json:"rate_per_sec"`
	MaxInFlight     int        `json:"max_in_flight"`
	DueLanes        int64      `json:"due_lanes"`
	DueEvents       int64      `json:"due_events"`
	BackoffLanes    int64      `json:"backing_off_lanes"`
	BackoffEvents   int64      `json:"backing_off_events"`
	ParkedLanes     int64      `json:"parked_lanes"`
	ParkedEvents    int64      `json:"parked_events"`
	OldestDueSec    float64    `json:"oldest_due_age_seconds"`
	LastError       string     `json:"last_error,omitempty"`
	Delivered1m     int64      `json:"delivered_last_minute"`
	Failed1m        int64      `json:"failed_last_minute"`
	Throttled1m     int64      `json:"throttled_last_minute"`
	AttemptP95MS    float64    `json:"attempt_p95_ms"`
	DeliveredPerSec float64    `json:"delivered_per_second"`
}

type whyReport struct {
	Tenant     string        `json:"tenant"`
	Weight     int           `json:"weight"`
	Verdict    string        `json:"verdict"`
	Reasons    []reason      `json:"reasons"`
	Latency    latency       `json:"latency_last_5m"`
	FairShare  fairShare     `json:"fair_share"`
	Endpoints  []endpointWhy `json:"endpoints"`
	ObservedAt time.Time     `json:"observed_at"`
}

type latency struct {
	Delivered int64   `json:"delivered"`
	P50MS     float64 `json:"p50_ms"`
	P95MS     float64 `json:"p95_ms"`
	P99MS     float64 `json:"p99_ms"`
}

type fairShare struct {
	BusyTenants int     `json:"busy_tenants"`      // tenants with due work right now, this one included
	WeightTotal int     `json:"busy_weight_total"` // their summed weights
	Share       float64 `json:"share_of_dispatch"` // this tenant's guaranteed fraction of dispatch slots
}

// why answers "why is tenant X slow right now?" from the database alone: lane backlog,
// endpoint gates (pause, breaker), leases, recent attempts and recent latency. It returns
// reasons ranked by how many events each one holds up, plus a one-line verdict.
func (s *Server) why(w http.ResponseWriter, r *http.Request) {
	rep, err := whyTenant(r.Context(), s.pool, r.PathValue("id"))
	if err != nil {
		s.fail(w, r, err)
		return
	}
	if rep == nil {
		writeError(w, http.StatusNotFound, "no such tenant")
		return
	}
	writeJSON(w, http.StatusOK, rep)
}

func whyTenant(ctx context.Context, pool *pgxpool.Pool, tenant string) (*whyReport, error) {
	rep := &whyReport{Tenant: tenant, ObservedAt: time.Now().UTC(), Reasons: []reason{}}
	err := pool.QueryRow(ctx, `SELECT weight FROM tenants WHERE id = $1`, tenant).Scan(&rep.Weight)
	if err == pgx.ErrNoRows {
		return nil, nil
	} else if err != nil {
		return nil, err
	}

	rows, err := pool.Query(ctx, `
		SELECT e.id, e.enabled, l.owner, coalesce(l.expires_at > now(), false), e.paused_until, e.circuit_state, e.circuit_until,
		       e.rate_per_sec, e.max_in_flight,
		       count(*) FILTER (WHERE ln.state = 'ready' AND ln.ready_at <= now()),
		       coalesce(sum(ln.next_seq - ln.head_seq) FILTER (WHERE ln.state = 'ready' AND ln.ready_at <= now()), 0),
		       count(*) FILTER (WHERE ln.state = 'ready' AND ln.ready_at > now()),
		       coalesce(sum(ln.next_seq - ln.head_seq) FILTER (WHERE ln.state = 'ready' AND ln.ready_at > now()), 0),
		       count(*) FILTER (WHERE ln.state = 'parked'),
		       coalesce(sum(ln.next_seq - ln.head_seq) FILTER (WHERE ln.state = 'parked'), 0),
		       coalesce(extract(epoch FROM now() - min(ln.ready_at) FILTER (WHERE ln.state = 'ready' AND ln.ready_at <= now())), 0),
		       coalesce((array_agg(ln.last_error ORDER BY ln.ready_at DESC) FILTER (WHERE ln.last_error IS NOT NULL))[1], '')
		FROM endpoints e
		LEFT JOIN endpoint_leases l ON l.endpoint_id = e.id
		LEFT JOIN lanes ln ON ln.endpoint_id = e.id AND ln.state <> 'idle'
		WHERE e.tenant_id = $1
		GROUP BY e.id, e.enabled, l.owner, l.expires_at
		ORDER BY e.id`, tenant)
	if err != nil {
		return nil, err
	}
	byID := map[string]*endpointWhy{}
	for rows.Next() {
		var e endpointWhy
		if err := rows.Scan(&e.ID, &e.Enabled, &e.Owner, &e.LeaseValid, &e.PausedUntil, &e.Circuit, &e.CircuitUntil, &e.RatePerSec, &e.MaxInFlight,
			&e.DueLanes, &e.DueEvents, &e.BackoffLanes, &e.BackoffEvents, &e.ParkedLanes, &e.ParkedEvents, &e.OldestDueSec, &e.LastError); err != nil {
			return nil, err
		}
		rep.Endpoints = append(rep.Endpoints, e)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	for i := range rep.Endpoints {
		byID[rep.Endpoints[i].ID] = &rep.Endpoints[i]
	}

	// Attempts in the last minute, per endpoint.
	rows, err = pool.Query(ctx, `
		SELECT l.endpoint_id,
		       count(*) FILTER (WHERE a.outcome = 'delivered'),
		       count(*) FILTER (WHERE a.outcome = 'failed'),
		       count(*) FILTER (WHERE a.outcome = 'throttled'),
		       coalesce(percentile_cont(0.95) WITHIN GROUP (ORDER BY a.duration_ms), 0)
		FROM attempts a
		JOIN deliveries d ON d.id = a.delivery_id
		JOIN lanes l ON l.id = d.lane_id
		WHERE a.started_at > now() - interval '1 minute' AND l.tenant_id = $1
		GROUP BY l.endpoint_id`, tenant)
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		var id string
		var dl, fl, th int64
		var p95 float64
		if err := rows.Scan(&id, &dl, &fl, &th, &p95); err != nil {
			return nil, err
		}
		if e := byID[id]; e != nil {
			e.Delivered1m, e.Failed1m, e.Throttled1m, e.AttemptP95MS = dl, fl, th, p95
			e.DeliveredPerSec = float64(dl) / 60
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	// Accept-to-delivery latency over the last five minutes.
	err = pool.QueryRow(ctx, `
		SELECT count(*),
		       coalesce(percentile_cont(0.5) WITHIN GROUP (ORDER BY ms), 0),
		       coalesce(percentile_cont(0.95) WITHIN GROUP (ORDER BY ms), 0),
		       coalesce(percentile_cont(0.99) WITHIN GROUP (ORDER BY ms), 0)
		FROM (
		    SELECT extract(epoch FROM a.started_at + a.duration_ms * interval '1 millisecond' - e.accepted_at) * 1000 AS ms
		    FROM attempts a
		    JOIN deliveries d ON d.id = a.delivery_id
		    JOIN events e ON e.id = d.event_id
		    WHERE a.started_at > now() - interval '5 minutes' AND a.outcome = 'delivered' AND e.tenant_id = $1
		) x`, tenant).Scan(&rep.Latency.Delivered, &rep.Latency.P50MS, &rep.Latency.P95MS, &rep.Latency.P99MS)
	if err != nil {
		return nil, err
	}

	// Fair share: which tenants are competing for dispatch slots right now, i.e. have due
	// work on an endpoint that can take it (enabled, not paused, circuit closed).
	rows, err = pool.Query(ctx, `
		SELECT t.id, t.weight FROM tenants t
		WHERE EXISTS (
		    SELECT 1 FROM lanes l JOIN endpoints e ON e.id = l.endpoint_id
		    WHERE l.tenant_id = t.id AND l.state = 'ready' AND l.ready_at <= now()
		      AND e.enabled AND e.circuit_state = 'closed' AND (e.paused_until IS NULL OR e.paused_until <= now()))`)
	if err != nil {
		return nil, err
	}
	busySelf := false
	for rows.Next() {
		var id string
		var wgt int
		if err := rows.Scan(&id, &wgt); err != nil {
			return nil, err
		}
		rep.FairShare.BusyTenants++
		rep.FairShare.WeightTotal += wgt
		busySelf = busySelf || id == tenant
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if rep.FairShare.WeightTotal > 0 && busySelf {
		rep.FairShare.Share = float64(rep.Weight) / float64(rep.FairShare.WeightTotal)
	}

	rep.Reasons = diagnose(rep, time.Now())
	rep.Verdict = verdict(rep)
	return rep, nil
}

// diagnose turns the raw numbers into ranked reasons.
func diagnose(rep *whyReport, now time.Time) []reason {
	var out []reason
	for _, e := range rep.Endpoints {
		held := e.DueEvents + e.BackoffEvents
		if !e.Enabled {
			if held+e.ParkedEvents > 0 {
				out = append(out, reason{"endpoint_disabled", e.ID, held + e.ParkedEvents,
					"the endpoint is disabled; its events are kept and are delivered in order once it is enabled again"})
			}
			continue
		}
		if e.Owner == nil || !e.LeaseValid {
			if held > 0 {
				out = append(out, reason{"no_owner", e.ID, held,
					"no worker currently holds this endpoint's lease (a worker died or endpoints are being rebalanced); a live worker takes it over within the lease TTL"})
			}
		}
		if e.PausedUntil != nil && e.PausedUntil.After(now) {
			out = append(out, reason{"partner_rate_limited", e.ID, held,
				fmt.Sprintf("the partner answered 429; honouring Retry-After until %s (%.0fs from now)", e.PausedUntil.UTC().Format(time.RFC3339), e.PausedUntil.Sub(now).Seconds())})
		}
		if e.Circuit != "closed" {
			d := "the circuit breaker is open after repeated failures"
			if e.CircuitUntil != nil && e.CircuitUntil.After(now) {
				d += fmt.Sprintf("; one probe will be sent at %s", e.CircuitUntil.UTC().Format(time.RFC3339))
			} else {
				d += "; a probe is due or in flight"
			}
			if e.LastError != "" {
				d += "; last error: " + e.LastError
			}
			out = append(out, reason{"circuit_open", e.ID, held, d})
		}
		if e.ParkedEvents > 0 {
			out = append(out, reason{"dlq", e.ID, e.ParkedEvents,
				fmt.Sprintf("%d keys are parked in the DLQ after exhausting retries (%d events, in order); they wait for a replay (POST /v1/dlq/replay)", e.ParkedLanes, e.ParkedEvents)})
		}
		if e.BackoffLanes > 0 && e.Circuit == "closed" {
			d := fmt.Sprintf("%d keys are waiting to retry a failed delivery (exponential backoff); later events of those keys wait behind them", e.BackoffLanes)
			if e.LastError != "" {
				d += "; last error: " + e.LastError
			}
			out = append(out, reason{"retrying", e.ID, e.BackoffEvents, d})
		}
		if e.AttemptP95MS >= 1000 && e.DueEvents > 0 {
			out = append(out, reason{"partner_slow", e.ID, e.DueEvents,
				fmt.Sprintf("the partner is slow: p95 response %.1fs, and at most %d requests are in flight to it at once", e.AttemptP95MS/1000, e.MaxInFlight)})
		}
		if e.DueEvents > 0 && e.DeliveredPerSec >= 0.8*e.RatePerSec {
			out = append(out, reason{"endpoint_rate_limit", e.ID, e.DueEvents,
				fmt.Sprintf("delivering at the endpoint's configured rate limit (%.0f/s); %d events are queued behind it", e.RatePerSec, e.DueEvents)})
		}
	}
	// Due work on endpoints that could take it now: anything else is already explained by
	// the endpoint's own reason above.
	var due int64
	var oldest float64
	for _, e := range rep.Endpoints {
		if !e.Enabled || e.Circuit != "closed" || (e.PausedUntil != nil && e.PausedUntil.After(now)) {
			continue
		}
		due += e.DueEvents
		oldest = max(oldest, e.OldestDueSec)
	}
	if due > 0 && rep.FairShare.BusyTenants > 1 {
		out = append(out, reason{"fair_share", "", due,
			fmt.Sprintf("%d tenants have due work; this tenant (weight %d of %d) is guaranteed %.0f%% of dispatch slots; oldest due event has waited %.1fs",
				rep.FairShare.BusyTenants, rep.Weight, rep.FairShare.WeightTotal, rep.FairShare.Share*100, oldest)})
	} else if due > 0 {
		out = append(out, reason{"backlog", "", due, fmt.Sprintf("%d events are due; the oldest has waited %.1fs", due, oldest)})
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].Events > out[j].Events })
	if out == nil {
		out = []reason{}
	}
	return out
}

func verdict(rep *whyReport) string {
	if len(rep.Reasons) == 0 {
		if rep.Latency.Delivered == 0 {
			return "Nothing queued and nothing delivered in the last 5 minutes."
		}
		return fmt.Sprintf("Not slow: nothing is queued; p95 accept-to-delivery over the last 5 minutes is %.0f ms.", rep.Latency.P95MS)
	}
	top := rep.Reasons[0]
	where := ""
	if top.Endpoint != "" {
		where = " at " + top.Endpoint
	}
	var also []string
	for _, r := range rep.Reasons[1:min(len(rep.Reasons), 3)] {
		also = append(also, strings.ReplaceAll(r.Code, "_", " "))
	}
	v := fmt.Sprintf("Mainly %s%s (%d events): %s.", strings.ReplaceAll(top.Code, "_", " "), where, top.Events, top.Detail)
	if len(also) > 0 {
		v += " Also: " + strings.Join(also, ", ") + "."
	}
	return v
}

var (
	gBacklogEvents = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "headway_backlog_events",
		Help: "Undelivered events by tenant and state: due (waiting for a slot), backoff (waiting to retry), parked (DLQ).",
	}, []string{"tenant", "state"})
	gBacklogLanes = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "headway_backlog_lanes",
		Help: "Lanes (endpoint, key) with undelivered events, by tenant and state.",
	}, []string{"tenant", "state"})
	gOldestDue = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "headway_oldest_due_seconds",
		Help: "Age of the longest-waiting due lane head, per tenant.",
	}, []string{"tenant"})
	gEndpointPaused = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "headway_endpoint_paused_seconds",
		Help: "Seconds left on a Retry-After pause, per endpoint.",
	}, []string{"tenant", "endpoint"})
)

// exportBacklog publishes database-derived gauges every 5 s. Only the API does this, so
// the numbers are not duplicated across workers.
func exportBacklog(ctx context.Context, pool *pgxpool.Pool, log *slog.Logger) {
	t := time.NewTicker(5 * time.Second)
	defer t.Stop()
	for {
		if err := exportOnce(ctx, pool); err != nil && ctx.Err() == nil {
			log.Warn("backlog export failed", "err", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

func exportOnce(ctx context.Context, pool *pgxpool.Pool) error {
	rows, err := pool.Query(ctx, `
		SELECT tenant_id,
		       CASE WHEN state = 'parked' THEN 'parked' WHEN ready_at > now() THEN 'backoff' ELSE 'due' END AS s,
		       count(*), sum(next_seq - head_seq),
		       coalesce(extract(epoch FROM now() - min(ready_at)), 0)
		FROM lanes WHERE state <> 'idle'
		GROUP BY 1, 2`)
	if err != nil {
		return err
	}
	type row struct {
		tenant, state string
		lanes, events int64
		age           float64
	}
	var all []row
	for rows.Next() {
		var r row
		if err := rows.Scan(&r.tenant, &r.state, &r.lanes, &r.events, &r.age); err != nil {
			return err
		}
		all = append(all, r)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	tenants, err := pool.Query(ctx, `SELECT id FROM tenants`)
	if err != nil {
		return err
	}
	ids, err := pgx.CollectRows(tenants, pgx.RowTo[string])
	if err != nil {
		return err
	}
	gBacklogEvents.Reset()
	gBacklogLanes.Reset()
	gOldestDue.Reset()
	for _, id := range ids {
		for _, s := range []string{"due", "backoff", "parked"} {
			gBacklogEvents.WithLabelValues(id, s).Set(0)
			gBacklogLanes.WithLabelValues(id, s).Set(0)
		}
		gOldestDue.WithLabelValues(id).Set(0)
	}
	for _, r := range all {
		gBacklogEvents.WithLabelValues(r.tenant, r.state).Set(float64(r.events))
		gBacklogLanes.WithLabelValues(r.tenant, r.state).Set(float64(r.lanes))
		if r.state == "due" {
			gOldestDue.WithLabelValues(r.tenant).Set(r.age)
		}
	}

	paused, err := pool.Query(ctx, `
		SELECT tenant_id, id, greatest(extract(epoch FROM paused_until - now()), 0)
		FROM endpoints WHERE paused_until > now()`)
	if err != nil {
		return err
	}
	gEndpointPaused.Reset()
	var ten, ep string
	var secs float64
	_, err = pgx.ForEachRow(paused, []any{&ten, &ep, &secs}, func() error {
		gEndpointPaused.WithLabelValues(ten, ep).Set(secs)
		return nil
	})
	return err
}
