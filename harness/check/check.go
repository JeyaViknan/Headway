// Package check judges a run from the partner's side. It joins the producer's ledger (what
// was accepted, with the delivery ids and seqs the API returned) with the partner's
// receipts (what arrived, when, and what it was answered), and the DLQ.
//
// Definitions used throughout:
//
//   - delivered: some request for the delivery got a 2xx.
//   - out of order: a request for seq s of a lane arrived before seq s-1 of that lane had
//     been delivered (answered 2xx). This is exactly "shipped arrived before paid was
//     accepted"; a late duplicate of an already-delivered event is not out of order.
//   - lost: in the ledger, never delivered, and not held in the DLQ.
//   - duplicate: a second 2xx for the same delivery id.
package check

import (
	"fmt"
	"sort"
	"time"

	"github.com/jeyaviknan/headway/harness/partner"
)

// Delivery is one (event, endpoint) the API reported at accept time.
type Delivery struct {
	Endpoint   string `json:"endpoint_id"`
	DeliveryID int64  `json:"delivery_id"`
	Seq        int64  `json:"seq"`
}

// Sent is one accepted event in the producer's ledger.
type Sent struct {
	Tenant     string     `json:"tenant"`
	Key        string     `json:"key"`
	Type       string     `json:"type"`
	EventID    int64      `json:"event_id"`
	AcceptedAt time.Time  `json:"accepted_at"` // when the 202 came back
	Deliveries []Delivery `json:"deliveries"`
}

// Parked is a lane in the DLQ: seqs [HeadSeq, NextSeq) are held there.
type Parked struct {
	Endpoint string `json:"endpoint_id"`
	Key      string `json:"partition_key"`
	HeadSeq  int64  `json:"head_seq"`
	NextSeq  int64  `json:"next_seq"`
}

// Result is the outcome of Deliveries.
type Result struct {
	Expected    int      `json:"expected"`
	Delivered   int      `json:"delivered"`
	InDLQ       int      `json:"in_dlq"`
	Missing     int      `json:"missing"`
	Duplicates  int      `json:"duplicates"`
	DupMismatch int      `json:"duplicate_id_mismatch"`
	OutOfOrder  int      `json:"out_of_order"`
	BadSigs     int      `json:"bad_signatures"`
	Examples    []string `json:"examples,omitempty"`
}

func (r *Result) example(format string, a ...any) {
	if len(r.Examples) < 10 {
		r.Examples = append(r.Examples, fmt.Sprintf(format, a...))
	}
}

// OK reports whether nothing was lost, reordered, mislabelled or badly signed.
func (r Result) OK() bool {
	return r.Missing == 0 && r.OutOfOrder == 0 && r.DupMismatch == 0 && r.BadSigs == 0
}

type lane struct{ endpoint, key string }

type expect struct {
	lane lane
	seq  int64
}

// Deliveries checks loss, order, duplicates and signatures. Receipts for delivery ids not
// in the ledger are ignored (they belong to other runs).
func Deliveries(ledger []Sent, receipts []partner.Receipt, dlq []Parked, checkSigs bool) Result {
	var res Result
	want := map[string]expect{}
	minSeq := map[lane]int64{}
	for _, s := range ledger {
		for _, d := range s.Deliveries {
			l := lane{d.Endpoint, s.Key}
			want[fmt.Sprint(d.DeliveryID)] = expect{l, d.Seq}
			if m, ok := minSeq[l]; !ok || d.Seq < m {
				minSeq[l] = d.Seq
			}
			res.Expected++
		}
	}

	firstOK := map[lane]map[int64]time.Time{} // lane -> seq -> time of first 2xx
	okCount := map[string]int{}
	var mine []partner.Receipt
	for _, rc := range receipts {
		w, ok := want[rc.DeliveryID]
		if !ok {
			continue
		}
		if rc.Endpoint != w.lane.endpoint || rc.Key != w.lane.key || rc.Seq != w.seq {
			res.DupMismatch++
			res.example("delivery %s arrived as %s/%s seq %d; accepted as %s/%s seq %d",
				rc.DeliveryID, rc.Endpoint, rc.Key, rc.Seq, w.lane.endpoint, w.lane.key, w.seq)
			continue
		}
		if checkSigs && !rc.SigValid {
			res.BadSigs++
			res.example("delivery %s attempt %d: signature did not verify (versions %v)", rc.DeliveryID, rc.Attempt, rc.SigVersions)
		}
		mine = append(mine, rc)
		if rc.Status >= 200 && rc.Status < 300 && !rc.Aborted {
			okCount[rc.DeliveryID]++
			m := firstOK[w.lane]
			if m == nil {
				m = map[int64]time.Time{}
				firstOK[w.lane] = m
			}
			if t, seen := m[w.seq]; !seen || rc.Responded.Before(t) {
				m[w.seq] = rc.Responded
			}
		}
	}

	for _, rc := range mine {
		w := want[rc.DeliveryID]
		if w.seq <= minSeq[w.lane] {
			continue // the lane's first event in this run has no predecessor to wait for
		}
		prev, ok := firstOK[w.lane][w.seq-1]
		if !ok || prev.After(rc.Arrived) {
			res.OutOfOrder++
			res.example("%s/%s: seq %d arrived at %s before seq %d was delivered",
				w.lane.endpoint, w.lane.key, w.seq, rc.Arrived.Format("15:04:05.000"), w.seq-1)
		}
	}

	parked := map[lane]Parked{}
	for _, p := range dlq {
		parked[lane{p.Endpoint, p.Key}] = p
	}
	for id, w := range want {
		n := okCount[id]
		switch {
		case n > 0:
			res.Delivered++
			res.Duplicates += n - 1
		case inDLQ(parked, w):
			res.InDLQ++
		default:
			res.Missing++
			res.example("lost: delivery %s (%s/%s seq %d) never delivered and not in the DLQ", id, w.lane.endpoint, w.lane.key, w.seq)
		}
	}
	return res
}

func inDLQ(parked map[lane]Parked, w expect) bool {
	p, ok := parked[w.lane]
	return ok && w.seq >= p.HeadSeq && w.seq < p.NextSeq
}

// Latency returns accept-to-delivery percentiles (p50, p95, p99) and the count, for the
// deliveries selected by keep. Delivery time is when the partner received the first
// request that it answered 2xx.
func Latency(ledger []Sent, receipts []partner.Receipt, keep func(Sent, Delivery) bool) (p50, p95, p99 time.Duration, n int) {
	first := map[string]time.Time{}
	for _, rc := range receipts {
		if rc.Status >= 200 && rc.Status < 300 && !rc.Aborted {
			if t, ok := first[rc.DeliveryID]; !ok || rc.Arrived.Before(t) {
				first[rc.DeliveryID] = rc.Arrived
			}
		}
	}
	var lat []time.Duration
	for _, s := range ledger {
		for _, d := range s.Deliveries {
			if !keep(s, d) {
				continue
			}
			if t, ok := first[fmt.Sprint(d.DeliveryID)]; ok {
				lat = append(lat, max(t.Sub(s.AcceptedAt), 0))
			}
		}
	}
	if len(lat) == 0 {
		return 0, 0, 0, 0
	}
	sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
	pct := func(p float64) time.Duration { return lat[min(len(lat)-1, int(p*float64(len(lat))))] }
	return pct(0.50), pct(0.95), pct(0.99), len(lat)
}

// RetryAfter returns requests to an endpoint that arrived while a Retry-After it had sent
// was still running. grace allows for requests already in flight when the 429 went out.
func RetryAfter(receipts []partner.Receipt, endpoint string, grace time.Duration) (violations int, examples []string) {
	type win struct{ from, to time.Time }
	var wins []win
	var mine []partner.Receipt
	for _, rc := range receipts {
		if rc.Endpoint != endpoint {
			continue
		}
		mine = append(mine, rc)
		if rc.Status == 429 && rc.RetryAfterS > 0 {
			wins = append(wins, win{rc.Responded.Add(grace), rc.Responded.Add(time.Duration(rc.RetryAfterS) * time.Second).Add(-grace)})
		}
	}
	for _, rc := range mine {
		for _, w := range wins {
			if rc.Arrived.After(w.from) && rc.Arrived.Before(w.to) {
				violations++
				if len(examples) < 5 {
					examples = append(examples, fmt.Sprintf("request at %s inside a Retry-After window ending %s",
						rc.Arrived.Format("15:04:05.000"), w.to.Add(grace).Format("15:04:05.000")))
				}
				break
			}
		}
	}
	return violations, examples
}

// BreakerReport describes how a circuit breaker behaved, reconstructed from receipts.
type BreakerReport struct {
	Opens      int      `json:"opens"`
	Closes     int      `json:"closes"`
	Probes     int      `json:"probes"`
	Violations int      `json:"violations"`
	FirstOpen  string   `json:"first_open,omitempty"`
	Examples   []string `json:"examples,omitempty"`
}

// Breaker replays an endpoint's receipts through the breaker rules (threshold failures
// within window open the circuit for cooldown, then exactly one probe; a good probe
// closes it, a failed one re-opens it) and reports any request the rules forbid. A
// failure is a 5xx, a 408 or a request the worker abandoned. tol absorbs timer jitter and
// requests already in flight when the circuit opened.
func Breaker(receipts []partner.Receipt, endpoint string, threshold int, window, cooldown, tol time.Duration) BreakerReport {
	var rep BreakerReport
	var mine []partner.Receipt
	for _, rc := range receipts {
		if rc.Endpoint == endpoint {
			mine = append(mine, rc)
		}
	}
	// Events in time order: arrivals and responses.
	type ev struct {
		t       time.Time
		arrival bool
		rc      partner.Receipt
		idx     int
	}
	var evs []ev
	for i, rc := range mine {
		evs = append(evs, ev{rc.Arrived, true, rc, i}, ev{rc.Responded, false, rc, i})
	}
	sort.SliceStable(evs, func(i, j int) bool { return evs[i].t.Before(evs[j].t) })

	failed := func(rc partner.Receipt) bool { return rc.Status >= 500 || rc.Status == 408 || rc.Aborted }
	state := "closed"
	var failures []time.Time
	var openedAt, until time.Time
	arrivedWhile := map[int]string{} // state at arrival, by receipt index
	probe := -1
	bad := func(format string, a ...any) {
		rep.Violations++
		if len(rep.Examples) < 5 {
			rep.Examples = append(rep.Examples, fmt.Sprintf(format, a...))
		}
	}
	for _, e := range evs {
		if e.arrival {
			switch state {
			case "closed":
				arrivedWhile[e.idx] = "closed"
			case "open":
				switch {
				case e.t.Before(openedAt.Add(tol)):
					arrivedWhile[e.idx] = "inflight" // sent before the worker saw the failure
				case e.t.Before(until.Add(-tol)):
					bad("request at %s while the circuit was open (until %s)", e.t.Format("15:04:05.000"), until.Format("15:04:05.000"))
					arrivedWhile[e.idx] = "violation"
				case probe == -1:
					probe = e.idx
					rep.Probes++
					arrivedWhile[e.idx] = "probe"
				default:
					bad("second request at %s while the half-open probe was in flight", e.t.Format("15:04:05.000"))
					arrivedWhile[e.idx] = "violation"
				}
			}
			continue
		}
		switch arrivedWhile[e.idx] {
		case "probe":
			probe = -1
			if failed(e.rc) {
				openedAt, until = e.t, e.t.Add(cooldown)
				rep.Opens++
			} else {
				state = "closed"
				failures = failures[:0]
				rep.Closes++
			}
		case "closed":
			if state != "closed" || !failed(e.rc) {
				continue
			}
			cut := e.t.Add(-window)
			i := 0
			for i < len(failures) && !failures[i].After(cut) {
				i++
			}
			failures = append(failures[i:], e.t)
			if len(failures) >= threshold {
				state, openedAt, until = "open", e.t, e.t.Add(cooldown)
				failures = failures[:0]
				rep.Opens++
				if rep.FirstOpen == "" {
					rep.FirstOpen = e.t.Format(time.RFC3339Nano)
				}
			}
		}
	}
	return rep
}

// Lifecycle checks the business view: at every endpoint, each order's first-delivered
// event types never go backwards in the lifecycle (no "shipped" before "paid").
func Lifecycle(receipts []partner.Receipt, stage map[string]int, ledgerIDs map[string]bool) (regressions int, examples []string) {
	type k struct{ endpoint, key string }
	first := map[string]partner.Receipt{}
	for _, rc := range receipts {
		if !ledgerIDs[rc.DeliveryID] || rc.Status < 200 || rc.Status >= 300 || rc.Aborted {
			continue
		}
		if f, ok := first[rc.DeliveryID]; !ok || rc.Arrived.Before(f.Arrived) {
			first[rc.DeliveryID] = rc
		}
	}
	byKey := map[k][]partner.Receipt{}
	for _, rc := range first {
		byKey[k{rc.Endpoint, rc.Key}] = append(byKey[k{rc.Endpoint, rc.Key}], rc)
	}
	for key, rs := range byKey {
		sort.Slice(rs, func(i, j int) bool { return rs[i].Arrived.Before(rs[j].Arrived) })
		for i := 1; i < len(rs); i++ {
			if stage[rs[i].Type] < stage[rs[i-1].Type] {
				regressions++
				if len(examples) < 5 {
					examples = append(examples, fmt.Sprintf("%s/%s: %s arrived after %s", key.endpoint, key.key, rs[i-1].Type, rs[i].Type))
				}
			}
		}
	}
	return regressions, examples
}

// Count returns first-2xx deliveries per tenant whose arrival falls in [from, to).
func Count(receipts []partner.Receipt, ledgerTenant map[string]string, from, to time.Time) map[string]int {
	first := map[string]time.Time{}
	for _, rc := range receipts {
		if _, ok := ledgerTenant[rc.DeliveryID]; !ok || rc.Status < 200 || rc.Status >= 300 || rc.Aborted {
			continue
		}
		if t, ok := first[rc.DeliveryID]; !ok || rc.Arrived.Before(t) {
			first[rc.DeliveryID] = rc.Arrived
		}
	}
	out := map[string]int{}
	for id, t := range first {
		if !t.Before(from) && t.Before(to) {
			out[ledgerTenant[id]]++
		}
	}
	return out
}
