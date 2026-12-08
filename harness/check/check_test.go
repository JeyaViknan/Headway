package check

import (
	"fmt"
	"testing"
	"time"

	"github.com/jeyaviknan/headway/harness/partner"
)

// These tests feed the checker hand-made timelines with known faults, to show it catches
// each kind of violation (and does not flag correct behaviour). A checker that cannot fail
// proves nothing.

var base = time.Date(2026, 12, 8, 10, 0, 0, 0, time.UTC)

func at(ms int) time.Time { return base.Add(time.Duration(ms) * time.Millisecond) }

func ledger(endpoint, key string, n int) []Sent {
	var out []Sent
	for i := 1; i <= n; i++ {
		out = append(out, Sent{Tenant: "t", Key: key, Type: "x", EventID: int64(i), AcceptedAt: base,
			Deliveries: []Delivery{{Endpoint: endpoint, DeliveryID: int64(100 + i), Seq: int64(i)}}})
	}
	return out
}

func rc(seq int, arrived, responded, status int) partner.Receipt {
	return partner.Receipt{Endpoint: "e", Key: "k", Seq: int64(seq), DeliveryID: fmt.Sprint(100 + seq),
		Arrived: at(arrived), Responded: at(responded), Status: status, SigValid: true}
}

func TestInOrderWithRetriesAndLateDuplicatePasses(t *testing.T) {
	r := Deliveries(ledger("e", "k", 3), []partner.Receipt{
		rc(1, 0, 10, 500),
		rc(1, 100, 110, 200),
		rc(2, 120, 130, 200),
		rc(1, 140, 150, 200), // a zombie's late copy of seq 1: a duplicate, not a reordering
		rc(3, 160, 170, 200),
	}, nil, true)
	if !r.OK() || r.Delivered != 3 || r.Duplicates != 1 || r.OutOfOrder != 0 {
		t.Fatalf("%+v", r)
	}
}

func TestCatchesSendingBeforePredecessorDelivered(t *testing.T) {
	r := Deliveries(ledger("e", "k", 2), []partner.Receipt{
		rc(1, 0, 50, 200),
		rc(2, 20, 30, 200), // arrived while seq 1 was still being answered
	}, nil, true)
	if r.OutOfOrder != 1 || r.OK() {
		t.Fatalf("%+v", r)
	}
	// Seq 2 sent while seq 1 had only failed so far.
	r = Deliveries(ledger("e", "k", 2), []partner.Receipt{
		rc(1, 0, 10, 500),
		rc(2, 20, 30, 200),
		rc(1, 40, 50, 200),
	}, nil, true)
	if r.OutOfOrder != 1 {
		t.Fatalf("%+v", r)
	}
}

func TestCatchesLossAndAcceptsDLQSuffix(t *testing.T) {
	recs := []partner.Receipt{rc(1, 0, 10, 200), rc(2, 20, 30, 500)}
	r := Deliveries(ledger("e", "k", 3), recs, nil, true)
	if r.Missing != 2 || r.OK() {
		t.Fatalf("no DLQ: %+v", r)
	}
	r = Deliveries(ledger("e", "k", 3), recs, []Parked{{Endpoint: "e", Key: "k", HeadSeq: 2, NextSeq: 4}}, true)
	if r.Missing != 0 || r.InDLQ != 2 || !r.OK() {
		t.Fatalf("with DLQ: %+v", r)
	}
	// A DLQ that starts later does not excuse an earlier gap.
	r = Deliveries(ledger("e", "k", 3), recs, []Parked{{Endpoint: "e", Key: "k", HeadSeq: 3, NextSeq: 4}}, true)
	if r.Missing != 1 {
		t.Fatalf("partial DLQ: %+v", r)
	}
}

func TestCatchesReusedDeliveryIDAndBadSignature(t *testing.T) {
	bad := rc(2, 20, 30, 200)
	bad.Seq = 5
	unsigned := rc(1, 0, 10, 200)
	unsigned.SigValid = false
	r := Deliveries(ledger("e", "k", 2), []partner.Receipt{unsigned, bad}, nil, true)
	if r.DupMismatch != 1 || r.BadSigs != 1 || r.OK() {
		t.Fatalf("%+v", r)
	}
}

func TestRetryAfter(t *testing.T) {
	recs := []partner.Receipt{
		{Endpoint: "e", Arrived: at(0), Responded: at(5), Status: 429, RetryAfterS: 30},
		{Endpoint: "e", Arrived: at(100), Responded: at(105), Status: 200},       // in flight: within grace
		{Endpoint: "e", Arrived: at(30_100), Responded: at(30_105), Status: 200}, // after the window
		{Endpoint: "other", Arrived: at(1000), Responded: at(1005), Status: 200},
	}
	if v, ex := RetryAfter(recs, "e", 250*time.Millisecond); v != 0 {
		t.Fatalf("clean run flagged: %v", ex)
	}
	recs = append(recs, partner.Receipt{Endpoint: "e", Arrived: at(10_000), Responded: at(10_005), Status: 429})
	if v, _ := RetryAfter(recs, "e", 250*time.Millisecond); v != 1 {
		t.Fatalf("violation missed: %d", v)
	}
}

func TestBreaker(t *testing.T) {
	var recs []partner.Receipt
	add := func(arr, resp, status int) {
		recs = append(recs, partner.Receipt{Endpoint: "f", Arrived: at(arr), Responded: at(resp), Status: status})
	}
	for i := range 5 {
		add(i*1000, i*1000+10, 500) // 5 failures in 4 s: opens at 4.010 s
	}
	add(4005, 4100, 500)   // already in flight when it opened
	add(34020, 34030, 200) // the probe, after 30 s: closes
	add(34040, 34050, 200)
	rep := Breaker(recs, "f", 5, 10*time.Second, 30*time.Second, 300*time.Millisecond)
	if rep.Violations != 0 || rep.Opens != 1 || rep.Closes != 1 || rep.Probes != 1 {
		t.Fatalf("clean: %+v", rep)
	}

	early := append([]partner.Receipt(nil), recs...)
	early = append(early, partner.Receipt{Endpoint: "f", Arrived: at(20_000), Responded: at(20_010), Status: 200})
	if rep := Breaker(early, "f", 5, 10*time.Second, 30*time.Second, 300*time.Millisecond); rep.Violations != 1 {
		t.Fatalf("request during open not caught: %+v", rep)
	}

	twoProbes := append([]partner.Receipt(nil), recs[:6]...)
	twoProbes = append(twoProbes,
		partner.Receipt{Endpoint: "f", Arrived: at(34020), Responded: at(34500), Status: 200},
		partner.Receipt{Endpoint: "f", Arrived: at(34030), Responded: at(34040), Status: 200})
	if rep := Breaker(twoProbes, "f", 5, 10*time.Second, 30*time.Second, 300*time.Millisecond); rep.Violations != 1 {
		t.Fatalf("second probe not caught: %+v", rep)
	}

	// Five failures spread over more than the window never open it.
	var spread []partner.Receipt
	for i := range 6 {
		spread = append(spread, partner.Receipt{Endpoint: "f", Arrived: at(i * 3000), Responded: at(i*3000 + 5), Status: 500})
	}
	if rep := Breaker(spread, "f", 5, 10*time.Second, 30*time.Second, 300*time.Millisecond); rep.Opens != 0 {
		t.Fatalf("opened on spread failures: %+v", rep)
	}
}

func TestLifecycle(t *testing.T) {
	stage := map[string]int{"order.created": 0, "order.paid": 1, "order.shipped": 2}
	mk := func(id, typ string, ms int) partner.Receipt {
		return partner.Receipt{Endpoint: "e", Key: "o42", DeliveryID: id, Type: typ, Arrived: at(ms), Responded: at(ms + 1), Status: 200}
	}
	ids := map[string]bool{"1": true, "2": true, "3": true}
	good := []partner.Receipt{mk("1", "order.created", 0), mk("2", "order.paid", 10), mk("3", "order.shipped", 20)}
	if n, _ := Lifecycle(good, stage, ids); n != 0 {
		t.Fatal("clean lifecycle flagged")
	}
	bad := []partner.Receipt{mk("1", "order.created", 0), mk("3", "order.shipped", 10), mk("2", "order.paid", 20)}
	if n, _ := Lifecycle(bad, stage, ids); n != 1 {
		t.Fatalf("shipped before paid not caught: %d", n)
	}
}

func TestLatencyAndCount(t *testing.T) {
	var led []Sent
	var recs []partner.Receipt
	tenant := map[string]string{}
	for i := 1; i <= 100; i++ {
		led = append(led, Sent{Tenant: "b", AcceptedAt: base, Deliveries: []Delivery{{Endpoint: "e", DeliveryID: int64(i), Seq: 1}}})
		recs = append(recs, partner.Receipt{DeliveryID: fmt.Sprint(i), Arrived: at(i * 10), Responded: at(i*10 + 1), Status: 200})
		tenant[fmt.Sprint(i)] = "b"
	}
	_, p95, _, n := Latency(led, recs, func(Sent, Delivery) bool { return true })
	if n != 100 || p95 != 960*time.Millisecond {
		t.Fatalf("p95=%s n=%d", p95, n)
	}
	if c := Count(recs, tenant, at(0), at(505)); c["b"] != 50 {
		t.Fatalf("count %v", c)
	}
}
