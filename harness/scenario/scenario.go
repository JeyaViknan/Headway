// Package scenario runs end-to-end scenarios against a running Headway stack and turns
// the results into a scorecard.
package scenario

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"sort"
	"strings"
	"sync"
	"text/tabwriter"
	"time"

	"github.com/jeyaviknan/headway/harness/api"
	"github.com/jeyaviknan/headway/harness/check"
	"github.com/jeyaviknan/headway/harness/load"
	"github.com/jeyaviknan/headway/harness/partner"
)

// Env is what every scenario gets.
type Env struct {
	API        *api.Client
	Partner    *api.Partner
	Run        string   // unique per harness run; prefixes ids
	Ops        []string // base URLs of api and workers, for health and metrics checks
	Prometheus string
	Grafana    string
	Compose    []string // command prefix that runs docker compose for this stack
	Out        io.Writer
}

// Check is one line of the scorecard.
type Check struct {
	Level    string `json:"level"`
	Scenario string `json:"scenario"`
	Name     string `json:"check"`
	Pass     bool   `json:"pass"`
	Detail   string `json:"detail"`
}

// Scenario is one end-to-end test.
type Scenario struct {
	Name  string
	Level string // L1, L2, L3, chaos
	Title string
	Fn    func(ctx context.Context, e *Env, s *T)
}

// T collects a scenario's checks and logs.
type T struct {
	e      *Env
	name   string
	level  string
	mu     sync.Mutex
	checks []Check
	eps    []api.Endpoint // created by this scenario; disabled when it ends
}

// Logf prints progress.
func (t *T) Logf(format string, a ...any) {
	fmt.Fprintf(t.e.Out, "  [%s %s] %s\n", time.Now().Format("15:04:05"), t.name, fmt.Sprintf(format, a...))
}

// Check records a result.
func (t *T) Check(name string, pass bool, format string, a ...any) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	c := Check{Level: t.level, Scenario: t.name, Name: name, Pass: pass, Detail: fmt.Sprintf(format, a...)}
	t.checks = append(t.checks, c)
	mark := "PASS"
	if !pass {
		mark = "FAIL"
	}
	fmt.Fprintf(t.e.Out, "  [%s %s] %s  %s: %s\n", time.Now().Format("15:04:05"), t.name, mark, name, c.Detail)
	return pass
}

// Fatal records a failed check and stops the scenario.
func (t *T) Fatal(name string, err error) {
	t.Check(name, false, "%v", err)
	panic(stop{})
}

type stop struct{}

// All is every scenario in run order.
var All []Scenario

// register adds a scenario, keeping All in level order (L1, L2, L3, then chaos) whatever
// order the files' init functions run in.
func register(s Scenario) {
	rank := map[string]int{"L1": 0, "L2": 1, "L3": 2, "chaos": 3}
	All = append(All, s)
	sort.SliceStable(All, func(i, j int) bool { return rank[All[i].Level] < rank[All[j].Level] })
}

// Select resolves names ("all", "level1", "l2", "chaos" or scenario names).
func Select(names []string) ([]Scenario, error) {
	var out []Scenario
	seen := map[string]bool{}
	add := func(s Scenario) {
		if !seen[s.Name] {
			seen[s.Name] = true
			out = append(out, s)
		}
	}
	for _, n := range names {
		n = strings.ToLower(n)
		level := map[string]string{"level1": "L1", "l1": "L1", "level2": "L2", "l2": "L2", "level3": "L3", "l3": "L3", "chaos": "chaos"}[n]
		found := false
		for _, s := range All {
			if n == "all" || n == s.Name || (level != "" && s.Level == level) {
				add(s)
				found = true
			}
		}
		if !found {
			return nil, fmt.Errorf("unknown scenario %q", n)
		}
	}
	return out, nil
}

// RunAll runs scenarios one after another and returns every check.
func RunAll(ctx context.Context, e *Env, list []Scenario) []Check {
	var all []Check
	for _, s := range list {
		fmt.Fprintf(e.Out, "\n=== %s (%s): %s\n", s.Name, s.Level, s.Title)
		t := &T{e: e, name: s.Name, level: s.Level}
		start := time.Now()
		func() {
			defer func() {
				if r := recover(); r != nil {
					if _, ok := r.(stop); !ok {
						t.Check("scenario", false, "panic: %v", r)
					}
				}
			}()
			s.Fn(ctx, e, t)
		}()
		if len(t.checks) == 0 {
			t.Check("scenario", false, "scenario recorded no checks")
		}
		e.cleanup(ctx, t)
		fmt.Fprintf(e.Out, "  (%s in %s)\n", s.Name, time.Since(start).Round(time.Second))
		all = append(all, t.checks...)
	}
	return all
}

// Scorecard prints the results table and returns whether everything passed.
func Scorecard(w io.Writer, checks []Check) bool {
	fmt.Fprintln(w, "\n================================ SCORECARD ================================")
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "LEVEL\tSCENARIO\tCHECK\tRESULT\tDETAIL")
	type tally struct{ pass, total int }
	levels := map[string]*tally{}
	ok := true
	for _, c := range checks {
		res := "PASS"
		if !c.Pass {
			res, ok = "FAIL", false
		}
		d := c.Detail
		if len(d) > 110 {
			d = d[:110] + "…"
		}
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\n", c.Level, c.Scenario, c.Name, res, d)
		if levels[c.Level] == nil {
			levels[c.Level] = &tally{}
		}
		levels[c.Level].total++
		if c.Pass {
			levels[c.Level].pass++
		}
	}
	tw.Flush()
	var names []string
	for l := range levels {
		names = append(names, l)
	}
	sort.Strings(names)
	fmt.Fprintln(w)
	for _, l := range names {
		fmt.Fprintf(w, "%-6s %d/%d checks passed\n", l, levels[l].pass, levels[l].total)
	}
	if ok {
		fmt.Fprintln(w, "\nRESULT: ALL CHECKS PASSED")
	} else {
		fmt.Fprintln(w, "\nRESULT: SOME CHECKS FAILED")
	}
	return ok
}

// WriteJSON saves the checks for CI artifacts.
func WriteJSON(path string, checks []Check) error {
	b, err := json.MarshalIndent(checks, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, b, 0o644)
}

// ---- helpers shared by scenarios ----

func (e *Env) id(scenario, name string) string { return e.Run + "-" + scenario + "-" + name }

// tenant creates a tenant and returns its API key.
func (e *Env) tenant(ctx context.Context, t *T, id string, weight int) string {
	key := "key-" + id
	if err := e.API.PutTenant(ctx, id, key, weight); err != nil {
		t.Fatal("setup", fmt.Errorf("create tenant %s: %w", id, err))
	}
	return key
}

const secret = "partner-secret-v1"

// endpoint registers an endpoint with the API and its behaviour with the mock partner.
func (e *Env) endpoint(ctx context.Context, t *T, ep api.Endpoint, b partner.Behaviour) {
	if b.Secrets == nil {
		b.Secrets = []string{secret}
	}
	if err := e.Partner.Configure(ctx, ep.ID, b); err != nil {
		t.Fatal("setup", fmt.Errorf("configure partner %s: %w", ep.ID, err))
	}
	ep.URL = e.Partner.URL(ep.ID)
	if ep.Secret == "" {
		ep.Secret = secret
	}
	if err := e.API.PutEndpoint(ctx, ep); err != nil {
		t.Fatal("setup", fmt.Errorf("create endpoint %s: %w", ep.ID, err))
	}
	t.eps = append(t.eps, ep)
}

// cleanup disables a scenario's endpoints so later scenarios share the workers only with
// their own traffic.
func (e *Env) cleanup(ctx context.Context, t *T) {
	f := false
	for _, ep := range t.eps {
		ep.Enabled = &f
		e.API.PutEndpoint(ctx, ep) //nolint:errcheck
	}
}

// waitOwned waits until a worker holds the lease of every endpoint of the tenants.
func (e *Env) waitOwned(ctx context.Context, t *T, tenants ...string) {
	deadline := time.Now().Add(30 * time.Second)
	for {
		all := true
		for _, tn := range tenants {
			w, err := e.API.Why(ctx, tn)
			if err != nil {
				all = false
				break
			}
			for _, ep := range w.Endpoints {
				all = all && ep.LeaseValid
			}
		}
		if all {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("setup", fmt.Errorf("endpoints of %v not owned by a worker after 30s", tenants))
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// waitDrained waits until the tenants have nothing due or backing off (parked lanes are
// allowed: they wait for a replay). It returns false on timeout.
func (e *Env) waitDrained(ctx context.Context, t *T, timeout time.Duration, tenants ...string) bool {
	deadline := time.Now().Add(timeout)
	last := time.Now()
	for {
		var pending int64
		for _, tn := range tenants {
			w, err := e.API.Why(ctx, tn)
			if err != nil {
				pending = -1
				break
			}
			for _, ep := range w.Endpoints {
				pending += ep.DueEvents + ep.BackoffEvents
			}
		}
		if pending == 0 {
			return true
		}
		if time.Now().After(deadline) {
			t.Logf("still %d events pending after %s", pending, timeout)
			return false
		}
		if time.Since(last) > 10*time.Second {
			t.Logf("waiting for delivery: %d events pending", pending)
			last = time.Now()
		}
		select {
		case <-ctx.Done():
			return false
		case <-time.After(250 * time.Millisecond):
		}
	}
}

// dlq returns the parked lanes of the tenants.
func (e *Env) dlq(ctx context.Context, t *T, tenants ...string) []check.Parked {
	var out []check.Parked
	for _, tn := range tenants {
		p, err := e.API.DLQ(ctx, tn)
		if err != nil {
			t.Fatal("dlq", err)
		}
		out = append(out, p...)
	}
	return out
}

func (e *Env) receipts(ctx context.Context, t *T, prefix string) []partner.Receipt {
	r, err := e.Partner.Receipts(ctx, prefix)
	if err != nil {
		t.Fatal("receipts", err)
	}
	return r
}

// verify runs the delivery checker and records the standard checks.
func (e *Env) verify(ctx context.Context, t *T, led *load.Ledger, prefix string, tenants ...string) check.Result {
	r := check.Deliveries(led.All(), e.receipts(ctx, t, prefix), e.dlq(ctx, t, tenants...), true)
	ex := ""
	if len(r.Examples) > 0 {
		ex = "; e.g. " + r.Examples[0]
	}
	t.Check("no loss", r.Missing == 0, "%d deliveries expected, %d delivered, %d held in DLQ, %d lost%s", r.Expected, r.Delivered, r.InDLQ, r.Missing, ex)
	t.Check("per-key order", r.OutOfOrder == 0, "%d requests sent before their predecessor was delivered", r.OutOfOrder)
	t.Check("duplicates keep their delivery id", r.DupMismatch == 0, "%d duplicates (same delivery id), %d with a mismatched id", r.Duplicates, r.DupMismatch)
	t.Check("signatures verify", r.BadSigs == 0, "%d requests failed the partner's HMAC check", r.BadSigs)
	return r
}

// send submits explicit events (for worked examples) and records them.
func (e *Env) send(ctx context.Context, t *T, tenant, key string, led *load.Ledger, evs ...[2]string) {
	var batch []api.Event
	for _, ev := range evs {
		batch = append(batch, api.Event{PartitionKey: ev[0], Type: ev[1], IdempotencyKey: e.Run + "/" + tenant + "/" + ev[0] + "/" + ev[1],
			Payload: json.RawMessage(`{"order_id":"` + ev[0] + `"}`)})
	}
	res, err := e.API.Send(ctx, key, batch)
	if err != nil {
		t.Fatal("send", err)
	}
	now := time.Now()
	for i, a := range res {
		led.Add(check.Sent{Tenant: tenant, Key: batch[i].PartitionKey, Type: batch[i].Type, EventID: a.EventID, AcceptedAt: now, Deliveries: a.Deliveries})
	}
}

// compose runs docker compose against this stack.
func (e *Env) compose(ctx context.Context, t *T, args ...string) string {
	cmd := exec.CommandContext(ctx, e.Compose[0], append(e.Compose[1:], args...)...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatal("docker", fmt.Errorf("%s: %v\n%s", strings.Join(args, " "), err, out))
	}
	return string(out)
}

// docker runs a plain docker command.
func (e *Env) docker(ctx context.Context, t *T, args ...string) string {
	out, err := exec.CommandContext(ctx, "docker", args...).CombinedOutput()
	if err != nil {
		t.Fatal("docker", fmt.Errorf("docker %s: %v\n%s", strings.Join(args, " "), err, out))
	}
	return strings.TrimSpace(string(out))
}

func ms(d time.Duration) string { return fmt.Sprintf("%dms", d.Milliseconds()) }
