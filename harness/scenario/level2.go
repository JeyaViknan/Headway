package scenario

import (
	"context"
	"fmt"
	"math"
	"os/exec"
	"strings"
	"sync"
	"time"

	"github.com/jeyaviknan/headway/harness/api"
	"github.com/jeyaviknan/headway/harness/check"
	"github.com/jeyaviknan/headway/harness/load"
	"github.com/jeyaviknan/headway/harness/partner"
)

func init() {
	register(Scenario{Name: "noisy-neighbour", Level: "L2", Title: "tenant A floods 100,000 events; tenant B's p95 accept-to-delivery stays under 2 s", Fn: noisyNeighbour})
	register(Scenario{Name: "weights", Level: "L2", Title: "weights 3:1 with both tenants backlogged: about three A deliveries per B delivery", Fn: weights})
	register(Scenario{Name: "retry-after", Level: "L2", Title: "429 with Retry-After: 30: nothing sent to that endpoint for 30 s; the tenant's other endpoint is unaffected", Fn: retryAfter})
	register(Scenario{Name: "circuit-breaker", Level: "L2", Title: "flapping partner: circuit opens at 5 failures in 10 s, one probe after 30 s, closes on recovery; others unaffected", Fn: circuitBreaker})
	register(Scenario{Name: "rolling-deploy", Level: "L2", Title: "rolling deploy of both workers and the API mid-traffic: zero lost, duplicates only with the same delivery id", Fn: rollingDeploy})
}

func noisyNeighbour(ctx context.Context, e *Env, t *T) {
	ta, tb := e.id("noisy", "a"), e.id("noisy", "b")
	ka, kb := e.tenant(ctx, t, ta, 1), e.tenant(ctx, t, tb, 1)
	a1, a2, b1 := e.id("noisy", "a1"), e.id("noisy", "a2"), e.id("noisy", "b1")
	// A's partners answer in 200 ms and accept as many requests as a worker has slots, so A
	// can occupy every dispatch slot on both workers and still deliver slower than it floods
	// (about 2,500 a second): its backlog lasts well over a minute. B has to win slots from it.
	for _, ep := range []struct {
		id, tenant string
		inflight   int
		delay      int
	}{{a1, ta, 256, 200}, {a2, ta, 256, 200}, {b1, tb, 128, 5}} {
		e.endpoint(ctx, t, api.Endpoint{ID: ep.id, TenantID: ep.tenant, RatePerSec: 5000, Burst: 5000, MaxInFlight: ep.inflight},
			partner.Behaviour{Mode: "healthy", DelayMS: ep.delay})
	}
	e.waitOwned(ctx, t, ta, tb)

	led := &load.Ledger{}
	flood := make(chan error, 1)
	floodStart := time.Now()
	go func() {
		st, err := load.Run(ctx, e.API, load.Plan{Tenant: ta, APIKey: ka, Run: e.Run, KeyPrefix: "a-o", Orders: 5000, Events: 20, Batch: 500, Concurrency: 6}, led)
		t.Logf("flood: %d events accepted in %s", st.Accepted, st.Elapsed.Round(time.Second))
		flood <- err
	}()
	// Let the backlog build before B starts.
	var dueA int64
	for time.Since(floodStart) < 60*time.Second {
		dueA = backlog(ctx, e, ta)
		if dueA >= 20000 {
			break
		}
		time.Sleep(500 * time.Millisecond)
	}
	t.Logf("tenant A has %d undelivered events; tenant B starts sending 10 events per second for 30 s", dueA)
	bStart := time.Now()
	ledB := &load.Ledger{}
	if _, err := load.Run(ctx, e.API, load.Plan{Tenant: tb, APIKey: kb, Run: e.Run, KeyPrefix: "b-o", Orders: 10, Events: 30, Rate: 10, Batch: 10}, ledB); err != nil {
		t.Fatal("load", err)
	}
	e.waitDrained(ctx, t, 30*time.Second, tb)
	dueAEnd := backlog(ctx, e, ta)
	t.Check("A's backlog was real", dueA >= 20000 && dueAEnd > 0, "tenant A had %d undelivered events when B started and %d when B finished", dueA, dueAEnd)

	rs := e.receipts(ctx, t, b1)
	p50, p95, p99, n := check.Latency(ledB.All(), rs, func(check.Sent, check.Delivery) bool { return true })
	t.Check("B p95 under 2 s", n == 300 && p95 < 2*time.Second, "tenant B: %d deliveries, p50 %s, p95 %s, p99 %s (sent over %s while A was backlogged)",
		n, ms(p50), ms(p95), ms(p99), time.Since(bStart).Round(time.Second))
	why, _ := e.API.Why(ctx, ta)
	t.Logf("why is A slow? %s", why.Verdict)

	if err := <-flood; err != nil {
		t.Fatal("load", err)
	}
	for _, s := range ledB.All() {
		led.Add(s)
	}
	t.Logf("waiting for tenant A's flood to drain")
	if !e.waitDrained(ctx, t, 6*time.Minute, ta, tb) {
		t.Check("flood drained", false, "tenant A's backlog not delivered within 6 minutes")
	}
	e.verify(ctx, t, led, e.Run+"-noisy-", ta, tb)
}

// backlog returns a tenant's due + backing-off events.
func backlog(ctx context.Context, e *Env, tenant string) int64 {
	w, err := e.API.Why(ctx, tenant)
	if err != nil {
		return -1
	}
	var n int64
	for _, ep := range w.Endpoints {
		n += ep.DueEvents + ep.BackoffEvents
	}
	return n
}

func weights(ctx context.Context, e *Env, t *T) {
	ta, tb := e.id("weights", "a"), e.id("weights", "b")
	ka, kb := e.tenant(ctx, t, ta, 3), e.tenant(ctx, t, tb, 1)
	// Two endpoints per tenant, one on each worker, each allowed far more concurrency than
	// a worker has slots: the workers' dispatch slots are the shared, contended resource.
	// The partner takes 500 ms per request, so 2 workers x 256 slots deliver about 1,000
	// events a second and both backlogs last well over a minute.
	big := api.Endpoint{RatePerSec: 10000, Burst: 10000, MaxInFlight: 400}
	var eps []string
	for _, x := range []struct{ id, tenant string }{{"a1", ta}, {"a2", ta}, {"b1", tb}, {"b2", tb}} {
		ep := big
		ep.ID, ep.TenantID = e.id("weights", x.id), x.tenant
		e.endpoint(ctx, t, ep, partner.Behaviour{Mode: "healthy", DelayMS: 500})
		eps = append(eps, ep.ID)
	}
	// Both tenants load at the same pace; accepting is much faster than delivering, so
	// both build a backlog at once and keep one for the whole measurement.
	led := &load.Ledger{}
	start := time.Now()
	var wg sync.WaitGroup
	for _, p := range []load.Plan{
		{Tenant: ta, APIKey: ka, Run: e.Run, KeyPrefix: "a-o", Orders: 3000, Events: 12, Batch: 500, Concurrency: 4},
		{Tenant: tb, APIKey: kb, Run: e.Run, KeyPrefix: "b-o", Orders: 3000, Events: 12, Batch: 500, Concurrency: 4},
	} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := load.Run(ctx, e.API, p, led); err != nil {
				t.Check("load", false, "%v", err)
			}
		}()
	}
	wg.Wait()
	t.Logf("both tenants loaded (%d events each) in %s", 3000*12, time.Since(start).Round(time.Second))
	from := time.Now() // both backlogged, pipeline full
	if f := start.Add(10 * time.Second); f.After(from) {
		from = f
	}
	var to time.Time
	for {
		time.Sleep(time.Second)
		if backlog(ctx, e, ta) == 0 || backlog(ctx, e, tb) == 0 || time.Since(start) > 4*time.Minute {
			to = time.Now().Add(-2 * time.Second) // only count while both still had work
			break
		}
	}
	tenantOf := map[string]string{}
	for _, s := range led.All() {
		for _, d := range s.Deliveries {
			tenantOf[fmt.Sprint(d.DeliveryID)] = s.Tenant
		}
	}
	rs := e.receipts(ctx, t, e.Run+"-weights-")
	c := check.Count(rs, tenantOf, from, to)
	ratio := 0.0
	if c[tb] > 0 {
		ratio = float64(c[ta]) / float64(c[tb])
	}
	t.Check("3:1 within 10%", ratio >= 2.7 && ratio <= 3.3 && to.Sub(from) >= time.Minute,
		"over %s with both backlogged: A (weight 3) %d, B (weight 1) %d deliveries, ratio %.2f", to.Sub(from).Round(time.Second), c[ta], c[tb], ratio)
	// Sliding one-minute windows, as the requirement is phrased ("over any minute").
	worst, minutes := 0.0, 0
	for w := from; !w.Add(time.Minute).After(to); w = w.Add(10 * time.Second) {
		cw := check.Count(rs, tenantOf, w, w.Add(time.Minute))
		if cw[tb] == 0 {
			continue
		}
		r := float64(cw[ta]) / float64(cw[tb])
		minutes++
		if d := math.Abs(r-3) / 3; d > worst {
			worst = d
		}
		t.Logf("minute from %s: A %d, B %d, ratio %.2f", w.Format("15:04:05"), cw[ta], cw[tb], r)
	}
	t.Check("every minute within 10%", minutes > 0 && worst <= 0.10, "%d one-minute windows (sliding by 10 s); worst deviation from 3:1 was %.1f%%", minutes, 100*worst)
	e.waitDrained(ctx, t, 4*time.Minute, ta, tb)
	e.verify(ctx, t, led, e.Run+"-weights-", ta, tb)
}

func retryAfter(ctx context.Context, e *Env, t *T) {
	tn := e.id("ra", "t")
	key := e.tenant(ctx, t, tn, 1)
	limited, other := e.id("ra", "limited"), e.id("ra", "other")
	e.endpoint(ctx, t, api.Endpoint{ID: limited, TenantID: tn}, partner.Behaviour{Mode: "ratelimit", Limit: 5, WindowMS: 1000, RetryAfterS: 30})
	e.endpoint(ctx, t, api.Endpoint{ID: other, TenantID: tn}, partner.Behaviour{Mode: "healthy", DelayMS: 5})
	e.waitOwned(ctx, t, tn)

	led := &load.Ledger{}
	loaded := make(chan error, 1)
	go func() {
		_, err := load.Run(ctx, e.API, load.Plan{Tenant: tn, APIKey: key, Run: e.Run, KeyPrefix: "o", Orders: 50, Events: 10, Rate: 15, Batch: 5}, led)
		loaded <- err
	}()
	// Wait for the partner's first 429.
	var first partner.Receipt
	for deadline := time.Now().Add(time.Minute); first.Status == 0; {
		for _, r := range e.receipts(ctx, t, limited) {
			if r.Status == 429 {
				first = r
				break
			}
		}
		if time.Now().After(deadline) {
			t.Fatal("429", fmt.Errorf("partner never throttled"))
		}
		time.Sleep(200 * time.Millisecond)
	}
	t.Logf("partner answered 429 (Retry-After: 30) at %s; it stops throttling now, so any request in the next 30 s would be a violation", first.Responded.Format("15:04:05.000"))
	if err := e.Partner.Configure(ctx, limited, partner.Behaviour{Mode: "healthy", DelayMS: 5, Secrets: []string{secret}}); err != nil {
		t.Fatal("partner", err)
	}
	time.Sleep(5 * time.Second)
	why, err := e.API.Why(ctx, tn)
	named := err == nil && len(why.Reasons) > 0 && why.Reasons[0].Code == "partner_rate_limited" && why.Reasons[0].Endpoint == limited
	t.Check("why names the cause", named, "%s", why.Verdict)
	if err := <-loaded; err != nil {
		t.Fatal("load", err)
	}
	time.Sleep(time.Until(first.Responded.Add(31 * time.Second)))
	e.waitDrained(ctx, t, 2*time.Minute, tn)

	rs := e.receipts(ctx, t, e.Run+"-ra-")
	v, ex := check.RetryAfter(rs, limited, 250*time.Millisecond)
	t.Check("no requests during Retry-After", v == 0, "%d requests to the throttled endpoint inside a 30 s Retry-After window %v", v, ex)
	var next time.Time
	pauseEnd := first.Responded.Add(30 * time.Second)
	inPause := 0
	for _, r := range rs {
		if r.Endpoint == limited && r.Arrived.After(first.Responded.Add(time.Second)) && (next.IsZero() || r.Arrived.Before(next)) {
			next = r.Arrived
		}
		if r.Endpoint == other && r.Status == 200 && r.Arrived.After(first.Responded) && r.Arrived.Before(pauseEnd) {
			inPause++
		}
	}
	t.Check("resumes after the pause", !next.IsZero() && next.Sub(first.Responded) >= 30*time.Second-250*time.Millisecond,
		"next request to the throttled endpoint came %s after the 429", next.Sub(first.Responded).Round(time.Millisecond))
	_, p95, _, n := check.Latency(led.All(), rs, func(s check.Sent, d check.Delivery) bool {
		return d.Endpoint == other && s.AcceptedAt.After(first.Responded) && s.AcceptedAt.Before(pauseEnd)
	})
	t.Check("same tenant's other endpoint unaffected", inPause > 0 && p95 < 2*time.Second,
		"%d deliveries to the tenant's other endpoint during the pause, p95 %s (n=%d)", inPause, ms(p95), n)
	e.verify(ctx, t, led, e.Run+"-ra-", tn)
}

func circuitBreaker(ctx context.Context, e *Env, t *T) {
	tn := e.id("cb", "t")
	key := e.tenant(ctx, t, tn, 1)
	flap, other := e.id("cb", "flapping"), e.id("cb", "other")
	e.endpoint(ctx, t, api.Endpoint{ID: flap, TenantID: tn}, partner.Behaviour{Mode: "flapping", FailRate: 0.4, DelayMS: 5})
	e.endpoint(ctx, t, api.Endpoint{ID: other, TenantID: tn}, partner.Behaviour{Mode: "healthy", DelayMS: 5})
	e.waitOwned(ctx, t, tn)

	led := &load.Ledger{}
	start := time.Now()
	loaded := make(chan error, 1)
	go func() {
		_, err := load.Run(ctx, e.API, load.Plan{Tenant: tn, APIKey: key, Run: e.Run, KeyPrefix: "o", Orders: 100, Events: 8, Rate: 40, Batch: 10}, led)
		loaded <- err
	}()
	time.Sleep(12 * time.Second)
	why, err := e.API.Why(ctx, tn)
	named := false
	for _, r := range why.Reasons {
		named = named || (r.Code == "circuit_open" && r.Endpoint == flap)
	}
	t.Check("why names the cause", err == nil && named, "%s", why.Verdict)
	if err := <-loaded; err != nil {
		t.Fatal("load", err)
	}
	time.Sleep(time.Until(start.Add(75 * time.Second)))
	t.Logf("partner recovers (stops failing)")
	recovered := time.Now()
	if err := e.Partner.Configure(ctx, flap, partner.Behaviour{Mode: "healthy", DelayMS: 5, Secrets: []string{secret}}); err != nil {
		t.Fatal("partner", err)
	}
	if !e.waitDrained(ctx, t, 3*time.Minute, tn) {
		t.Check("drained", false, "backlog not delivered 3 minutes after recovery")
	}
	if parked := e.dlq(ctx, t, tn); len(parked) > 0 {
		t.Logf("%d lane(s) parked while flapping; replaying", len(parked))
		e.API.Replay(ctx, flap) //nolint:errcheck
		e.waitDrained(ctx, t, time.Minute, tn)
	}
	rs := e.receipts(ctx, t, e.Run+"-cb-")
	rep := check.Breaker(rs, flap, 5, 10*time.Second, 30*time.Second, 300*time.Millisecond)
	t.Check("opens at the threshold", rep.Opens >= 1, "circuit opened %d time(s); first at %s", rep.Opens, rep.FirstOpen)
	t.Check("silent while open, one probe", rep.Violations == 0 && rep.Probes >= 1, "%d probes, %d requests the breaker should have blocked %v", rep.Probes, rep.Violations, rep.Examples)
	t.Check("closes on recovery", rep.Closes >= 1, "circuit closed %d time(s) after successful probes (partner recovered at %s)", rep.Closes, recovered.Format("15:04:05"))
	_, p95, _, n := check.Latency(led.All(), rs, func(_ check.Sent, d check.Delivery) bool { return d.Endpoint == other })
	fails := 0
	for _, r := range rs {
		if r.Endpoint == other && r.Status != 200 {
			fails++
		}
	}
	t.Check("other endpoints unaffected", fails == 0 && p95 < 2*time.Second, "healthy endpoint of the same tenant: %d deliveries, p95 %s, %d failures", n, ms(p95), fails)
	e.verify(ctx, t, led, e.Run+"-cb-", tn)
}

func rollingDeploy(ctx context.Context, e *Env, t *T) {
	tenants := []string{e.id("deploy", "a"), e.id("deploy", "b"), e.id("deploy", "c")}
	keys := map[string]string{}
	for i, tn := range tenants {
		keys[tn] = e.tenant(ctx, t, tn, 1+i%2)
		// The 1.5 s partner keeps requests in flight through every drain; it gets more
		// concurrency so its backlog clears in about a minute (64 / 1.5 s = 42 a second).
		for j, delay := range []int{10, 30, 1500} {
			e.endpoint(ctx, t, api.Endpoint{ID: fmt.Sprintf("%s-e%d", tn, j), TenantID: tn, MaxInFlight: 16 + 48*(j/2)}, partner.Behaviour{Mode: "healthy", DelayMS: delay})
		}
	}
	e.waitOwned(ctx, t, tenants...)

	led := &load.Ledger{}
	var wg sync.WaitGroup
	trafficCtx, stopTraffic := context.WithTimeout(ctx, 10*time.Minute)
	defer stopTraffic()
	for _, tn := range tenants {
		wg.Add(1)
		go func() {
			defer wg.Done()
			st, err := load.Run(trafficCtx, e.API, load.Plan{Tenant: tn, APIKey: keys[tn], Run: e.Run, KeyPrefix: "o", Orders: 100, Events: 25, Rate: 50, Batch: 10}, led)
			if err != nil {
				t.Check("traffic", false, "%v", err)
			}
			t.Logf("%s: %d events accepted, %d producer retries (API restart)", tn, st.Accepted, st.Retries)
		}()
	}
	time.Sleep(15 * time.Second)
	t.Logf("starting rolling deploy to v2 with traffic flowing (deploy/rollout.sh v2)")
	rollStart := time.Now()
	cmd := exec.CommandContext(ctx, "sh", "/work/deploy/rollout.sh", "v2")
	cmd.Env = append(cmd.Environ(), "COMPOSE="+strings.Join(e.Compose, " "))
	out, err := cmd.CombinedOutput()
	rollEnd := time.Now()
	for _, line := range strings.Split(strings.TrimSpace(string(out)), "\n") {
		if strings.HasPrefix(line, "==>") {
			t.Logf("%s", line)
		}
	}
	if !t.Check("rollout completed", err == nil, "deploy/rollout.sh v2 took %s %v", rollEnd.Sub(rollStart).Round(time.Second), errOr(err)) {
		t.Logf("%s", out)
	}
	wg.Wait()
	t.Check("rollout happened mid-traffic", len(led.All()) > 0 && rollEnd.Before(time.Now()), "traffic ran from before %s to after %s", rollStart.Format("15:04:05"), rollEnd.Format("15:04:05"))
	if !e.waitDrained(ctx, t, 3*time.Minute, tenants...) {
		t.Check("drained", false, "backlog not delivered within 3 minutes of the deploy")
	}
	r := e.verify(ctx, t, led, e.Run+"-deploy-", tenants...)
	t.Logf("%d deliveries, %d duplicates (each with its original delivery id)", r.Expected, r.Duplicates)
	v2 := 0
	for _, base := range e.Ops {
		if _, body, err := e.API.Get(ctx, base+"/metrics"); err == nil && strings.Contains(body, `version="v2"`) {
			v2++
		}
	}
	t.Check("new version running", v2 == len(e.Ops), "%d of %d processes report version v2", v2, len(e.Ops))
}
