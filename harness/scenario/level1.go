package scenario

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/jeyaviknan/headway/harness/api"
	"github.com/jeyaviknan/headway/harness/check"
	"github.com/jeyaviknan/headway/harness/load"
	"github.com/jeyaviknan/headway/harness/partner"
)

func init() {
	register(Scenario{Name: "health", Level: "L1", Title: "health checks and metrics on every process; two workers share the endpoints", Fn: health})
	register(Scenario{Name: "per-key-order", Level: "L1", Title: "worked example: paid fails for order 42, shipped waits, order 43 flows", Fn: perKeyOrder})
	register(Scenario{Name: "dlq-replay", Level: "L1", Title: "worked example: paid fails 8 times, paid+shipped go to the DLQ, replay delivers them in order", Fn: dlqReplay})
	register(Scenario{Name: "mixed-partners", Level: "L1", Title: "healthy, slow (10 s), flapping (40% 500s) and rate-limited partners on two workers: zero out-of-order", Fn: mixedPartners})
}

func health(ctx context.Context, e *Env, t *T) {
	// Register a tenant with a few endpoints so there is something to share out.
	tn := e.id("health", "t")
	e.tenant(ctx, t, tn, 1)
	for i := range 4 {
		e.endpoint(ctx, t, api.Endpoint{ID: e.id("health", fmt.Sprint("e", i)), TenantID: tn}, partner.Behaviour{Mode: "healthy"})
	}
	e.waitOwned(ctx, t, tn)
	owners := 0
	for _, base := range e.Ops {
		for _, path := range []string{"/healthz", "/readyz"} {
			code, _, err := e.API.Get(ctx, base+path)
			t.Check("health "+host(base)+path, err == nil && code == 200, "HTTP %d %v", code, errOr(err))
		}
		code, body, err := e.API.Get(ctx, base+"/metrics")
		t.Check("metrics "+host(base), err == nil && code == 200 && strings.Contains(body, "headway_build_info"),
			"HTTP %d, %d bytes of Prometheus metrics", code, len(body))
		if strings.Contains(base, "worker") {
			if v := metricValue(body, "headway_leases_owned"); v > 0 {
				owners++
			}
		}
	}
	workers := 0
	for _, b := range e.Ops {
		if strings.Contains(b, "worker") {
			workers++
		}
	}
	t.Check("endpoints spread over workers", owners == workers && workers >= 2, "%d of %d workers hold endpoint leases", owners, workers)
}

// perKeyOrder is the first worked example.
func perKeyOrder(ctx context.Context, e *Env, t *T) {
	tn := e.id("order", "t")
	key := e.tenant(ctx, t, tn, 1)
	ep := e.id("order", "partner")
	e.endpoint(ctx, t, api.Endpoint{ID: ep, TenantID: tn}, partner.Behaviour{Mode: "failing", FailKeys: []string{"o42"}, FailTypes: []string{"order.paid"}, FailTimes: 3})
	e.waitOwned(ctx, t, tn)

	led := &load.Ledger{}
	e.send(ctx, t, tn, key, led, [2]string{"o42", "order.paid"}, [2]string{"o42", "order.shipped"}, [2]string{"o43", "order.paid"}, [2]string{"o43", "order.shipped"})
	if !e.waitDrained(ctx, t, time.Minute, tn) {
		t.Fatal("drain", fmt.Errorf("events not delivered within a minute"))
	}
	e.verify(ctx, t, led, ep, tn)

	rs := e.receipts(ctx, t, ep)
	first := map[string]partner.Receipt{}
	paidFails := 0
	for _, r := range rs {
		k := r.Key + " " + r.Type
		if r.Status == 200 {
			if _, ok := first[k]; !ok {
				first[k] = r
			}
		} else if k == "o42 order.paid" {
			paidFails++
		}
	}
	paid, shipped42, shipped43 := first["o42 order.paid"], first["o42 order.shipped"], first["o43 order.shipped"]
	t.Check("paid retried", paidFails == 3, "order 42 paid answered 500 %d times, then 200", paidFails)
	t.Check("shipped held for paid", !shipped42.Arrived.IsZero() && shipped42.Arrived.After(paid.Responded),
		"order 42 shipped arrived %s after paid was accepted", shipped42.Arrived.Sub(paid.Responded).Round(time.Millisecond))
	t.Check("other keys not blocked", !shipped43.Arrived.IsZero() && shipped43.Arrived.Before(paid.Arrived),
		"order 43 was fully delivered %s before order 42 paid finally succeeded", paid.Arrived.Sub(shipped43.Arrived).Round(time.Millisecond))
}

// The demo stack's retry settings (RETRY_BASE and RETRY_CAP in docker-compose.yml).
const demoRetryBase, demoRetryCap = 250 * time.Millisecond, 30 * time.Second

// dlqReplay is the second worked example.
func dlqReplay(ctx context.Context, e *Env, t *T) {
	tn := e.id("dlq", "t")
	key := e.tenant(ctx, t, tn, 1)
	ep := e.id("dlq", "partner")
	e.endpoint(ctx, t, api.Endpoint{ID: ep, TenantID: tn}, partner.Behaviour{Mode: "failing", FailKeys: []string{"o42"}, FailTypes: []string{"order.paid"}})
	e.waitOwned(ctx, t, tn)

	led := &load.Ledger{}
	e.send(ctx, t, tn, key, led, [2]string{"o42", "order.paid"}, [2]string{"o42", "order.shipped"}, [2]string{"o43", "order.paid"})
	t.Logf("order 42 paid fails on every attempt; waiting for the lane to be parked after 8 attempts (backoff, and the breaker may open in between)")
	var parked []check.Parked
	deadline := time.Now().Add(5 * time.Minute)
	for {
		parked = e.dlq(ctx, t, tn)
		if len(parked) == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("parked", fmt.Errorf("lane not parked after 5 minutes"))
		}
		time.Sleep(time.Second)
	}
	p := parked[0]
	t.Check("paid and shipped parked together", p.Key == "o42" && p.HeadSeq == 1 && p.NextSeq == 3,
		"DLQ holds %s seqs [%d,%d): paid and everything after it", p.Key, p.HeadSeq, p.NextSeq)
	attempts, shippedSent := 0, 0
	var tries []partner.Receipt
	for _, r := range e.receipts(ctx, t, ep) {
		if r.Key == "o42" && r.Type == "order.paid" {
			attempts++
			tries = append(tries, r)
		}
		if r.Key == "o42" && r.Type == "order.shipped" {
			shippedSent++
		}
	}
	t.Check("N = 8 attempts", attempts == 8, "order 42 paid was attempted %d times before parking", attempts)
	t.Check("shipped never sent ahead", shippedSent == 0, "order 42 shipped was sent %d times while paid was failing", shippedSent)

	// Full-jitter backoff: the wait after failure n is random in [0, base*2^(n-1)]. Until the
	// fifth failure the breaker cannot be open, so those gaps show the backoff alone (plus a
	// little time to record the failure and read the lane again). Later gaps include breaker
	// cool-downs, so they are only reported.
	const slack = 750 * time.Millisecond
	var gaps []string
	over := 0
	for i := 1; i < len(tries); i++ {
		gap := tries[i].Arrived.Sub(tries[i-1].Responded)
		gaps = append(gaps, gap.Round(10*time.Millisecond).String())
		if bound := min(demoRetryCap, demoRetryBase<<(i-1)); i <= 4 && gap > bound+slack {
			over++
		}
	}
	t.Check("retries back off with jitter", len(tries) == 8 && over == 0,
		"gaps between attempts: %s (first four within their full-jitter bounds 250ms, 500ms, 1s, 2s; later ones include the breaker's 30 s cool-down)", strings.Join(gaps, ", "))

	// Later events for a parked key join it in the DLQ, behind the failed one.
	e.send(ctx, t, tn, key, led, [2]string{"o42", "order.delivered"})
	time.Sleep(2 * time.Second)
	parked = e.dlq(ctx, t, tn)
	t.Check("later events join the DLQ", len(parked) == 1 && parked[0].NextSeq == 4, "after another event for order 42, the DLQ holds seqs [%d,%d)", parked[0].HeadSeq, parked[0].NextSeq)

	// The partner is fixed; replay.
	if err := e.Partner.Configure(ctx, ep, partner.Behaviour{Mode: "healthy", Secrets: []string{secret}}); err != nil {
		t.Fatal("partner", err)
	}
	n, err := e.API.Replay(ctx, ep)
	if err != nil {
		t.Fatal("replay", err)
	}
	t.Logf("replayed %d lane(s)", n)
	if !e.waitDrained(ctx, t, time.Minute, tn) {
		t.Fatal("drain", fmt.Errorf("replayed events not delivered"))
	}
	e.verify(ctx, t, led, ep, tn)
	var got []string
	for _, r := range e.receipts(ctx, t, ep) {
		if r.Key == "o42" && r.Status == 200 {
			got = append(got, strings.TrimPrefix(r.Type, "order."))
		}
	}
	t.Check("replay preserves order", strings.Join(got, ",") == "paid,shipped,delivered", "order 42 delivered after replay: %s", strings.Join(got, " → "))
	if left := e.dlq(ctx, t, tn); len(left) != 0 {
		t.Check("DLQ empty after replay", false, "%d lanes still parked", len(left))
	}
}

// mixedPartners is the first item of the definition of done.
func mixedPartners(ctx context.Context, e *Env, t *T) {
	ta, tb := e.id("mixed", "a"), e.id("mixed", "b")
	ka, kb := e.tenant(ctx, t, ta, 1), e.tenant(ctx, t, tb, 1)
	healthy, flapping, limited := e.id("mixed", "healthy"), e.id("mixed", "flapping"), e.id("mixed", "ratelimited")
	healthyB, slow := e.id("mixed", "healthy-b"), e.id("mixed", "slow")
	e.endpoint(ctx, t, api.Endpoint{ID: healthy, TenantID: ta}, partner.Behaviour{Mode: "healthy", DelayMS: 5})
	e.endpoint(ctx, t, api.Endpoint{ID: flapping, TenantID: ta}, partner.Behaviour{Mode: "flapping", FailRate: 0.4, DelayMS: 5})
	e.endpoint(ctx, t, api.Endpoint{ID: limited, TenantID: ta}, partner.Behaviour{Mode: "ratelimit", Limit: 40, WindowMS: 1000, RetryAfterS: 2})
	e.endpoint(ctx, t, api.Endpoint{ID: healthyB, TenantID: tb}, partner.Behaviour{Mode: "healthy", DelayMS: 5})
	e.endpoint(ctx, t, api.Endpoint{ID: slow, TenantID: tb, MaxInFlight: 64}, partner.Behaviour{Mode: "slow", DelayMS: 10000})
	e.waitOwned(ctx, t, ta, tb)

	led := &load.Ledger{}
	done := make(chan error, 2)
	go func() {
		_, err := load.Run(ctx, e.API, load.Plan{Tenant: ta, APIKey: ka, Run: e.Run, KeyPrefix: "a-o", Orders: 150, Events: 6, Rate: 300, Batch: 50}, led)
		done <- err
	}()
	go func() {
		_, err := load.Run(ctx, e.API, load.Plan{Tenant: tb, APIKey: kb, Run: e.Run, KeyPrefix: "b-o", Orders: 40, Events: 4, Rate: 100, Batch: 20}, led)
		done <- err
	}()
	for range 2 {
		if err := <-done; err != nil {
			t.Fatal("load", err)
		}
	}
	t.Logf("accepted %d events; letting the flapping partner flap for 20 s more, then it recovers", len(led.All()))
	time.Sleep(20 * time.Second)
	if err := e.Partner.Configure(ctx, flapping, partner.Behaviour{Mode: "healthy", DelayMS: 5, Secrets: []string{secret}}); err != nil {
		t.Fatal("partner", err)
	}
	if !e.waitDrained(ctx, t, 4*time.Minute, ta, tb) {
		t.Check("drained", false, "events still pending after 4 minutes")
	}
	// A key that failed 8 times on the flapping partner (0.4^8 per head) sits in the DLQ;
	// replay it now the partner is healthy.
	if parked := e.dlq(ctx, t, ta, tb); len(parked) > 0 {
		t.Logf("%d lane(s) parked during flapping; replaying", len(parked))
		e.API.Replay(ctx, flapping) //nolint:errcheck
		e.waitDrained(ctx, t, time.Minute, ta, tb)
	}
	prefix := e.Run + "-mixed-"
	r := e.verify(ctx, t, led, prefix, ta, tb)
	rs := e.receipts(ctx, t, prefix)
	ids := map[string]bool{}
	for _, s := range led.All() {
		for _, d := range s.Deliveries {
			ids[fmt.Sprint(d.DeliveryID)] = true
		}
	}
	reg, ex := check.Lifecycle(rs, load.Stage, ids)
	t.Check("order lifecycle never regresses", reg == 0, "%d times a partner saw an order step backwards %v", reg, ex)
	v, _ := check.RetryAfter(rs, limited, 250*time.Millisecond)
	t.Check("Retry-After honoured", v == 0, "%d requests inside Retry-After windows", v)
	per := map[string]int{}
	for _, rc := range rs {
		if rc.Status == 200 {
			per[strings.TrimPrefix(rc.Endpoint, prefix)]++
		}
	}
	t.Logf("2xx per partner: %v; duplicates %d", per, r.Duplicates)
}

func host(base string) string {
	h := strings.TrimPrefix(strings.TrimPrefix(base, "http://"), "https://")
	return strings.SplitN(h, ":", 2)[0]
}

func errOr(err error) string {
	if err != nil {
		return err.Error()
	}
	return ""
}

// metricValue sums a metric's samples in a Prometheus text exposition.
func metricValue(body, name string) float64 {
	var total float64
	for _, line := range strings.Split(body, "\n") {
		if strings.HasPrefix(line, name+" ") || strings.HasPrefix(line, name+"{") {
			var v float64
			f := strings.Fields(line)
			fmt.Sscan(f[len(f)-1], &v) //nolint:errcheck
			total += v
		}
	}
	return total
}
