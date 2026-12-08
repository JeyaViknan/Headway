package scenario

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/jeyaviknan/headway/harness/api"
	"github.com/jeyaviknan/headway/harness/load"
	"github.com/jeyaviknan/headway/harness/partner"
)

func init() {
	register(Scenario{Name: "key-rotation", Level: "L3", Title: "rotate signing keys mid-traffic: v1 and v2 both sign, partners switch at their own pace, no failed verification", Fn: keyRotation})
	register(Scenario{Name: "why-slow", Level: "L3", Title: "\"why is tenant B slow right now?\" answered for a rate-limited, a broken, a parked and a healthy tenant", Fn: whySlow})
	register(Scenario{Name: "dashboard", Level: "L3", Title: "Prometheus scrapes every process; the per-tenant latency dashboard is provisioned and has data", Fn: dashboard})
}

func keyRotation(ctx context.Context, e *Env, t *T) {
	tn := e.id("rotate", "t")
	key := e.tenant(ctx, t, tn, 1)
	ep := e.id("rotate", "partner")
	const s1, s2 = "rotation-secret-one", "rotation-secret-two"
	e.endpoint(ctx, t, api.Endpoint{ID: ep, TenantID: tn, Secret: s1}, partner.Behaviour{Mode: "healthy", Secrets: []string{s1}})
	e.waitOwned(ctx, t, tn)

	led := &load.Ledger{}
	loaded := make(chan error, 1)
	go func() {
		_, err := load.Run(ctx, e.API, load.Plan{Tenant: tn, APIKey: key, Run: e.Run, KeyPrefix: "o", Orders: 30, Events: 40, Rate: 30, Batch: 3}, led)
		loaded <- err
	}()
	time.Sleep(8 * time.Second)
	rotated := time.Now()
	v, err := e.API.Rotate(ctx, ep, s2)
	if err != nil || v != 2 {
		t.Fatal("rotate", fmt.Errorf("rotate: version %d, %v", v, err))
	}
	t.Logf("rotated: v2 is active, v1 is retiring and still signs")
	time.Sleep(8 * time.Second)
	switched := time.Now()
	if err := e.Partner.Configure(ctx, ep, partner.Behaviour{Mode: "healthy", Secrets: []string{s2}}); err != nil {
		t.Fatal("partner", err)
	}
	t.Logf("partner switched to the new secret only")
	time.Sleep(8 * time.Second)
	retired := time.Now()
	if err := e.API.Retire(ctx, ep, 1); err != nil {
		t.Fatal("retire", err)
	}
	t.Logf("v1 retired")
	if err := <-loaded; err != nil {
		t.Fatal("load", err)
	}
	e.waitDrained(ctx, t, time.Minute, tn)
	e.verify(ctx, t, led, ep, tn)

	// Workers pick up key changes within their 2 s config refresh; allow 3 s.
	const settle = 3 * time.Second
	var before, during, after, bad int
	for _, r := range e.receipts(ctx, t, ep) {
		vs := strings.Join(r.SigVersions, ",")
		switch {
		case r.Arrived.Before(rotated):
			if vs != "v1" {
				bad++
			}
			before++
		case r.Arrived.After(rotated.Add(settle)) && r.Arrived.Before(retired):
			if vs != "v1,v2" {
				bad++
			}
			during++
		case r.Arrived.After(retired.Add(settle)):
			if vs != "v2" {
				bad++
			}
			after++
		}
	}
	t.Check("both signatures during rotation", bad == 0 && before > 0 && during > 0 && after > 0,
		"before rotation %d requests signed v1; during rotation %d signed v1 and v2; after retiring v1 %d signed v2 only; %d unexpected", before, during, after, bad)
	// The partner switched secrets while both versions were signing: neither side of the switch
	// may see a failed verification.
	var oldOK, oldBad, newOK, newBad int
	for _, r := range e.receipts(ctx, t, ep) {
		switch {
		case r.Arrived.After(rotated) && r.Arrived.Before(switched):
			oldOK, oldBad = oldOK+b2i(r.SigValid), oldBad+b2i(!r.SigValid)
		case r.Arrived.After(switched) && r.Arrived.Before(retired):
			newOK, newBad = newOK+b2i(r.SigValid), newBad+b2i(!r.SigValid)
		}
	}
	t.Check("partner switches secrets without downtime", oldOK > 0 && newOK > 0 && oldBad+newBad == 0,
		"while it still knew only the old secret: %d verified, %d failed; after switching to the new one at %s: %d verified, %d failed",
		oldOK, oldBad, switched.Format("15:04:05"), newOK, newBad)
}

func whySlow(ctx context.Context, e *Env, t *T) {
	limited, broken, parked, fine := e.id("why", "limited"), e.id("why", "broken"), e.id("why", "parked"), e.id("why", "fine")
	keys := map[string]string{}
	for _, tn := range []string{limited, broken, parked, fine} {
		keys[tn] = e.tenant(ctx, t, tn, 1)
	}
	e.endpoint(ctx, t, api.Endpoint{ID: limited + "-ep", TenantID: limited}, partner.Behaviour{Mode: "ratelimit", Limit: 5, WindowMS: 1000, RetryAfterS: 60})
	e.endpoint(ctx, t, api.Endpoint{ID: broken + "-ep", TenantID: broken}, partner.Behaviour{Mode: "failing", FailStatus: 503})
	e.endpoint(ctx, t, api.Endpoint{ID: parked + "-ep", TenantID: parked}, partner.Behaviour{Mode: "failing", FailStatus: 422, FailKeys: []string{"o0"}})
	e.endpoint(ctx, t, api.Endpoint{ID: fine + "-ep", TenantID: fine}, partner.Behaviour{Mode: "healthy"})
	e.waitOwned(ctx, t, limited, broken, parked, fine)

	led := &load.Ledger{}
	for _, tn := range []string{limited, broken, parked, fine} {
		if _, err := load.Run(ctx, e.API, load.Plan{Tenant: tn, APIKey: keys[tn], Run: e.Run, KeyPrefix: "o", Orders: 20, Events: 3, Batch: 20}, led); err != nil {
			t.Fatal("load", err)
		}
	}
	// 422 is not retried by the breaker logic, so the "parked" tenant's poison key reaches
	// 8 attempts within about half a minute of backoff.
	deadline := time.Now().Add(2 * time.Minute)
	want := map[string]string{limited: "partner_rate_limited", broken: "circuit_open", parked: "dlq"}
	got := map[string]string{}
	verdicts := map[string]string{}
	for time.Now().Before(deadline) && len(got) < len(want) {
		for tn, code := range want {
			if got[tn] == code {
				continue
			}
			w, err := e.API.Why(ctx, tn)
			if err == nil && len(w.Reasons) > 0 {
				got[tn], verdicts[tn] = w.Reasons[0].Code, w.Verdict
			}
			if got[tn] != code {
				delete(got, tn)
			}
		}
		time.Sleep(time.Second)
	}
	for tn, code := range want {
		short := strings.TrimPrefix(tn, e.Run+"-why-")
		t.Check("why: "+short, got[tn] == code, "top reason %q (want %q): %s", got[tn], code, verdicts[tn])
	}
	e.waitDrained(ctx, t, 30*time.Second, fine)
	w, err := e.API.Why(ctx, fine)
	t.Check("why: healthy tenant", err == nil && strings.HasPrefix(w.Verdict, "Not slow"), "%s", w.Verdict)
}

func dashboard(ctx context.Context, e *Env, t *T) {
	// Some traffic, so the per-tenant series exist even when this scenario runs alone.
	tn := e.id("dash", "t")
	key := e.tenant(ctx, t, tn, 1)
	e.endpoint(ctx, t, api.Endpoint{ID: e.id("dash", "ep"), TenantID: tn}, partner.Behaviour{Mode: "healthy", DelayMS: 20})
	e.waitOwned(ctx, t, tn)
	led := &load.Ledger{}
	if _, err := load.Run(ctx, e.API, load.Plan{Tenant: tn, APIKey: key, Run: e.Run, KeyPrefix: "o", Orders: 50, Events: 4, Rate: 50, Batch: 10}, led); err != nil {
		t.Fatal("load", err)
	}
	e.waitDrained(ctx, t, time.Minute, tn)
	time.Sleep(12 * time.Second) // two scrapes

	var targets struct {
		Data struct {
			ActiveTargets []struct {
				ScrapeURL string `json:"scrapeUrl"`
				Health    string `json:"health"`
			} `json:"activeTargets"`
		} `json:"data"`
	}
	getJSON(ctx, e, t, e.Prometheus+"/api/v1/targets", &targets)
	up := 0
	for _, tg := range targets.Data.ActiveTargets {
		if tg.Health == "up" {
			up++
		}
	}
	t.Check("prometheus scrapes every process", up == len(targets.Data.ActiveTargets) && up >= 3, "%d of %d targets up", up, len(targets.Data.ActiveTargets))

	q := `histogram_quantile(0.95, sum by (tenant, le) (rate(headway_delivery_latency_seconds_bucket[5m])))`
	var res struct {
		Data struct {
			Result []struct {
				Metric map[string]string `json:"metric"`
				Value  []any             `json:"value"`
			} `json:"result"`
		} `json:"data"`
	}
	getJSON(ctx, e, t, e.Prometheus+"/api/v1/query?query="+url.QueryEscape(q), &res)
	var tenants []string
	for _, r := range res.Data.Result {
		tenants = append(tenants, r.Metric["tenant"])
	}
	t.Check("per-tenant latency series", slices.Contains(tenants, tn), "p95 accept-to-delivery is available for %d tenants, including %s", len(tenants), tn)

	var rules struct {
		Data struct {
			Groups []struct {
				Rules []struct {
					Name string `json:"name"`
				} `json:"rules"`
			} `json:"groups"`
		} `json:"data"`
	}
	getJSON(ctx, e, t, e.Prometheus+"/api/v1/rules", &rules)
	n := 0
	for _, g := range rules.Data.Groups {
		n += len(g.Rules)
	}
	t.Check("alert rules loaded", n >= 5, "%d alert rules loaded", n)

	var dash struct {
		Dashboard struct {
			Title  string `json:"title"`
			Panels []struct {
				Title string `json:"title"`
			} `json:"panels"`
		} `json:"dashboard"`
	}
	getJSON(ctx, e, t, e.Grafana+"/api/dashboards/uid/headway", &dash)
	t.Check("grafana dashboard provisioned", len(dash.Dashboard.Panels) > 10, "%q with %d panels at %s/d/headway (port 13000 on the host)",
		dash.Dashboard.Title, len(dash.Dashboard.Panels), "http://localhost:13000")
	var proxied struct {
		Status string `json:"status"`
	}
	getJSON(ctx, e, t, e.Grafana+"/api/datasources/proxy/uid/prometheus/api/v1/query?query="+url.QueryEscape(q), &proxied)
	t.Check("grafana reads prometheus", proxied.Status == "success", "Grafana's Prometheus datasource answered the latency query: %s", proxied.Status)
}

func getJSON(ctx context.Context, e *Env, t *T, u string, v any) {
	code, body, err := e.API.Get(ctx, u)
	if err != nil || code != 200 {
		t.Fatal("http", fmt.Errorf("GET %s: %d %v %s", u, code, err, body))
	}
	if err := json.Unmarshal([]byte(body), v); err != nil {
		t.Fatal("http", fmt.Errorf("GET %s: %v", u, err))
	}
}

func b2i(b bool) int {
	if b {
		return 1
	}
	return 0
}
