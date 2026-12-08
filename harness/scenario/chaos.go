package scenario

import (
	"context"
	"fmt"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/jeyaviknan/headway/harness/api"
	"github.com/jeyaviknan/headway/harness/load"
	"github.com/jeyaviknan/headway/harness/partner"
)

// The compose stack runs workers with the default lease: 10 s, renewed every 2 s.
const leaseTTL = 10 * time.Second

func init() {
	register(Scenario{Name: "kill-worker", Level: "chaos", Title: "SIGKILL a worker mid-traffic: its endpoints move to the survivor when the lease expires; nothing lost, order kept", Fn: killWorker})
	register(Scenario{Name: "zombie-worker", Level: "chaos", Title: "freeze a worker for longer than its lease, then wake it: the survivor takes over and the zombie's stale lease is fenced", Fn: zombieWorker})
	register(Scenario{Name: "postgres-restart", Level: "chaos", Title: "crash and restart Postgres mid-traffic: producers retry, workers pause and resume; nothing lost, order kept", Fn: postgresRestart})
}

func killWorker(ctx context.Context, e *Env, t *T) {
	tn := e.id("kill", "t")
	key := e.tenant(ctx, t, tn, 1)
	for i := range 6 {
		e.endpoint(ctx, t, api.Endpoint{ID: e.id("kill", fmt.Sprint("e", i)), TenantID: tn, MaxInFlight: 8}, partner.Behaviour{Mode: "healthy", DelayMS: 100})
	}
	e.waitOwned(ctx, t, tn)
	victim, victimID, moved := e.victim(ctx, t, tn)
	t.Logf("%s (%s) owns %d of 6 endpoints: %s", victim, victimID, len(moved), strings.Join(moved, ", "))

	led := &load.Ledger{}
	loaded := e.background(ctx, load.Plan{Tenant: tn, APIKey: key, Run: e.Run, KeyPrefix: "o", Orders: 120, Events: 25, Rate: 60, Batch: 6}, led)
	time.Sleep(10 * time.Second)
	e.compose(ctx, t, "kill", "-s", "SIGKILL", victim)
	killed := time.Now()
	t.Logf("SIGKILL %s at %s: no drain, no lease release, requests cut mid-flight", victim, killed.Format("15:04:05.000"))

	took, by := e.waitTakeover(ctx, t, tn, moved, victimID, 2*leaseTTL+10*time.Second)
	t.Check("survivor takes over", took > 0 && took <= leaseTTL+5*time.Second,
		"%d endpoints owned by %s %s after the kill (lease %s: takeover is bounded by lease expiry, not by a timeout of the dead process)", len(moved), by, took.Round(100*time.Millisecond), leaseTTL)

	e.compose(ctx, t, "start", victim)
	e.waitHealthy(ctx, t, victim)
	t.Logf("%s restarted", victim)
	if err := <-loaded; err != nil {
		t.Fatal("load", err)
	}
	e.waitDrained(ctx, t, 2*time.Minute, tn)
	r := e.verify(ctx, t, led, e.Run+"-kill-", tn)
	t.Logf("%d duplicates: requests the killed worker had sent but not recorded, sent again with their original delivery id", r.Duplicates)

	// The restarted worker gets its share back once its heartbeat is seen.
	owners := e.owners(ctx, t, tn, 30*time.Second, func(o map[string]string) bool { return len(distinct(o)) == 2 })
	t.Check("restarted worker rejoins", len(distinct(owners)) == 2, "endpoints shared across %d workers after the restart: %v", len(distinct(owners)), distinct(owners))
}

func zombieWorker(ctx context.Context, e *Env, t *T) {
	tn := e.id("zombie", "t")
	key := e.tenant(ctx, t, tn, 1)
	// Slow responses, so the frozen worker has requests in flight whose answers it reads
	// only after waking, with a lease it no longer holds.
	for i := range 6 {
		e.endpoint(ctx, t, api.Endpoint{ID: e.id("zombie", fmt.Sprint("e", i)), TenantID: tn, MaxInFlight: 8}, partner.Behaviour{Mode: "healthy", DelayMS: 400})
	}
	e.waitOwned(ctx, t, tn)
	victim, victimID, moved := e.victim(ctx, t, tn)
	lostBefore := e.metric(ctx, t, victim, "headway_leases_lost_total")

	led := &load.Ledger{}
	loaded := e.background(ctx, load.Plan{Tenant: tn, APIKey: key, Run: e.Run, KeyPrefix: "o", Orders: 120, Events: 20, Rate: 60, Batch: 6}, led)
	time.Sleep(10 * time.Second)
	e.compose(ctx, t, "pause", victim)
	paused := time.Now()
	t.Logf("froze %s (%s) at %s with %d endpoints and requests in flight (a long GC pause or a network partition)", victim, victimID, paused.Format("15:04:05.000"), len(moved))
	took, by := e.waitTakeover(ctx, t, tn, moved, victimID, 2*leaseTTL+10*time.Second)
	t.Check("survivor takes over from the frozen worker", took > 0 && took <= leaseTTL+5*time.Second, "%s owned all %d endpoints %s after the freeze", by, len(moved), took.Round(100*time.Millisecond))
	time.Sleep(time.Until(paused.Add(leaseTTL + 5*time.Second)))
	e.compose(ctx, t, "unpause", victim)
	woke := time.Now()
	t.Logf("woke %s at %s, %s after freezing: it still believes it holds its leases until it checks", victim, woke.Format("15:04:05.000"), woke.Sub(paused).Round(time.Second))

	// When does the woken worker legitimately own each endpoint again (new epoch)?
	back := map[string]time.Time{}
	for deadline := time.Now().Add(30 * time.Second); len(back) < len(moved) && time.Now().Before(deadline); {
		if w, err := e.API.Why(ctx, tn); err == nil {
			for _, ep := range w.Endpoints {
				if ep.Owner == victimID && ep.LeaseValid && back[ep.ID].IsZero() && slices.Contains(moved, ep.ID) {
					back[ep.ID] = time.Now()
				}
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	if err := <-loaded; err != nil {
		t.Fatal("load", err)
	}
	e.waitDrained(ctx, t, 2*time.Minute, tn)
	r := e.verify(ctx, t, led, e.Run+"-zombie-", tn)

	stale, first := 0, time.Time{}
	for _, rc := range e.receipts(ctx, t, e.Run+"-zombie-") {
		if !strings.Contains(rc.Sender, victimID) || !rc.Arrived.After(woke) || !slices.Contains(moved, rc.Endpoint) {
			continue
		}
		if b, ok := back[rc.Endpoint]; !ok || rc.Arrived.Before(b.Add(-time.Second)) {
			stale++ // sent after waking, before it owned the endpoint again (1 s for polling lag)
		}
		if first.IsZero() || rc.Arrived.Before(first) {
			first = rc.Arrived
		}
	}
	gap := "it sent nothing to those endpoints afterwards"
	if !first.IsZero() {
		gap = fmt.Sprintf("its first request to them came %s after waking, under a new lease", first.Sub(woke).Round(10*time.Millisecond))
	}
	t.Check("zombie sends nothing on a stale lease", stale == 0, "%d requests sent by the woken worker before it re-acquired a lease; %s", stale, gap)
	lost := e.metric(ctx, t, victim, "headway_leases_lost_total") - lostBefore
	t.Check("zombie's results are fenced", lost >= 1, "the woken worker found %0.f lease(s) taken over and dropped what it had in flight (results it read after waking were not recorded; %d duplicates, all with their original delivery id)", lost, r.Duplicates)
}

func postgresRestart(ctx context.Context, e *Env, t *T) {
	tn := e.id("pg", "t")
	key := e.tenant(ctx, t, tn, 1)
	for i := range 4 {
		e.endpoint(ctx, t, api.Endpoint{ID: e.id("pg", fmt.Sprint("e", i)), TenantID: tn, MaxInFlight: 8}, partner.Behaviour{Mode: "healthy", DelayMS: 20})
	}
	e.waitOwned(ctx, t, tn)

	led := &load.Ledger{}
	var st load.Stats
	loaded := make(chan error, 1)
	go func() {
		var err error
		st, err = load.Run(ctx, e.API, load.Plan{Tenant: tn, APIKey: key, Run: e.Run, KeyPrefix: "o", Orders: 100, Events: 30, Rate: 50, Batch: 5}, led)
		loaded <- err
	}()
	time.Sleep(15 * time.Second)
	e.compose(ctx, t, "kill", "-s", "SIGKILL", "postgres")
	down := time.Now()
	t.Logf("SIGKILL postgres at %s (crash, not a clean shutdown); restarting it in 8 s", down.Format("15:04:05.000"))
	time.Sleep(8 * time.Second)
	e.compose(ctx, t, "start", "postgres")
	var ready time.Time
	for deadline := time.Now().Add(90 * time.Second); time.Now().Before(deadline); time.Sleep(250 * time.Millisecond) {
		if code, _, err := e.API.Get(ctx, e.Ops[0]+"/readyz"); err == nil && code == 200 {
			ready = time.Now()
			break
		}
	}
	t.Check("API ready again", !ready.IsZero(), "API /readyz back %s after the crash (%s after Postgres was started again)", ready.Sub(down).Round(100*time.Millisecond), ready.Sub(down.Add(8*time.Second)).Round(100*time.Millisecond))
	if err := <-loaded; err != nil {
		t.Fatal("load", err)
	}
	t.Logf("producer: %d events accepted, %d retried batches (same idempotency keys, so no event was accepted twice)", st.Accepted, st.Retries)
	e.waitDrained(ctx, t, 2*time.Minute, tn)
	e.verify(ctx, t, led, e.Run+"-pg-", tn)

	var resumed time.Time
	for _, rc := range e.receipts(ctx, t, e.Run+"-pg-") {
		if rc.Arrived.After(ready) && (resumed.IsZero() || rc.Arrived.Before(resumed)) {
			resumed = rc.Arrived
		}
	}
	t.Check("delivery resumes", !resumed.IsZero() && resumed.Sub(ready) < 30*time.Second, "first delivery %s after the API was ready again; %d retried producer batches",
		resumed.Sub(ready).Round(100*time.Millisecond), st.Retries)
}

// ---- helpers ----

// background runs a load plan and reports its error on the returned channel.
func (e *Env) background(ctx context.Context, p load.Plan, led *load.Ledger) <-chan error {
	ch := make(chan error, 1)
	go func() {
		_, err := load.Run(ctx, e.API, p, led)
		ch <- err
	}()
	return ch
}

// victim picks the worker that owns the most endpoints of the tenant and returns its
// compose service name, worker id and the endpoints it owns.
func (e *Env) victim(ctx context.Context, t *T, tenant string) (service, id string, eps []string) {
	owners := e.owners(ctx, t, tenant, 10*time.Second, func(o map[string]string) bool { return len(distinct(o)) == 2 })
	count := map[string]int{}
	for _, o := range owners {
		count[o]++
	}
	for o, n := range count {
		if id == "" || n > count[id] || (n == count[id] && o < id) {
			id = o
		}
	}
	if id == "" {
		t.Fatal("setup", fmt.Errorf("no owned endpoints for %s", tenant))
	}
	for ep, o := range owners {
		if o == id {
			eps = append(eps, ep)
		}
	}
	sort.Strings(eps)
	return id[:strings.LastIndex(id, "-")], id, eps // worker ids are "<name>-<6 hex>"
}

// owners returns endpoint -> owning worker id, waiting up to timeout for ok to hold.
func (e *Env) owners(ctx context.Context, t *T, tenant string, timeout time.Duration, ok func(map[string]string) bool) map[string]string {
	deadline := time.Now().Add(timeout)
	for {
		out := map[string]string{}
		if w, err := e.API.Why(ctx, tenant); err == nil {
			for _, ep := range w.Endpoints {
				if ep.LeaseValid && ep.Owner != "" {
					out[ep.ID] = ep.Owner
				}
			}
		}
		if ok(out) || time.Now().After(deadline) {
			return out
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// waitTakeover waits until every endpoint in eps is validly owned by a worker other than
// gone, and returns how long that took and who took over.
func (e *Env) waitTakeover(ctx context.Context, t *T, tenant string, eps []string, gone string, timeout time.Duration) (time.Duration, string) {
	start := time.Now()
	o := e.owners(ctx, t, tenant, timeout, func(o map[string]string) bool {
		for _, ep := range eps {
			if o[ep] == "" || o[ep] == gone {
				return false
			}
		}
		return true
	})
	var by []string
	for _, ep := range eps {
		if o[ep] == "" || o[ep] == gone {
			return 0, "nobody"
		}
		if !slices.Contains(by, o[ep]) {
			by = append(by, o[ep])
		}
	}
	return time.Since(start), strings.Join(by, ", ")
}

// waitHealthy waits for a compose service's /healthz.
func (e *Env) waitHealthy(ctx context.Context, t *T, service string) {
	base := ""
	for _, u := range e.Ops {
		if host(u) == service {
			base = u
		}
	}
	for deadline := time.Now().Add(60 * time.Second); time.Now().Before(deadline); time.Sleep(250 * time.Millisecond) {
		if code, _, err := e.API.Get(ctx, base+"/healthz"); err == nil && code == 200 {
			return
		}
	}
	t.Fatal("restart", fmt.Errorf("%s not healthy 60 s after restart", service))
}

// metric reads one metric (summed over labels) from a compose service.
func (e *Env) metric(ctx context.Context, t *T, service, name string) float64 {
	for _, u := range e.Ops {
		if host(u) == service {
			if _, body, err := e.API.Get(ctx, u+"/metrics"); err == nil {
				return metricValue(body, name)
			}
		}
	}
	return 0
}

func distinct(m map[string]string) []string {
	var out []string
	for _, v := range m {
		if !slices.Contains(out, v) {
			out = append(out, v)
		}
	}
	sort.Strings(out)
	return out
}
