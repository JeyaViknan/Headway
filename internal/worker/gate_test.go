package worker

import (
	"testing"
	"time"
)

var t0 = time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)

func newTestGate() *gate {
	return newGate(10, 10, 5, 10*time.Second, 30*time.Second, t0)
}

func TestTokenBucketStartsEmptyAndRefills(t *testing.T) {
	g := newTestGate()
	if ok, hold, at := g.allow(t0); ok || hold != holdRateLimit || !at.Equal(t0.Add(100*time.Millisecond)) {
		t.Fatalf("fresh gate: ok=%v hold=%s at=%v", ok, hold, at)
	}
	now := t0.Add(2 * time.Second) // bucket full: 10 tokens, not 20
	sent := 0
	for {
		if ok, _, _ := g.allow(now); !ok {
			break
		}
		g.take(now)
		sent++
	}
	if sent != 10 {
		t.Fatalf("burst = %d; want 10", sent)
	}
}

// The worked example: a 429 with Retry-After: 30 stops all requests to the endpoint for 30 s.
func TestRetryAfterPausesTheEndpoint(t *testing.T) {
	g := newTestGate()
	now := t0.Add(time.Second)
	g.record(now, gateThrottled, 30*time.Second, false)
	if !g.dirty {
		t.Fatal("pause not marked for persisting")
	}
	for _, d := range []time.Duration{0, 10 * time.Second, 29999 * time.Millisecond} {
		if ok, hold, _ := g.allow(now.Add(d)); ok || hold != holdPaused {
			t.Fatalf("+%s: ok=%v hold=%s", d, ok, hold)
		}
	}
	if ok, _, _ := g.allow(now.Add(30 * time.Second)); !ok {
		t.Fatal("still paused after 30 s")
	}
	// A shorter Retry-After does not shorten an existing pause.
	g.record(now, gateThrottled, 60*time.Second, false)
	g.record(now, gateThrottled, 5*time.Second, false)
	if ok, _, _ := g.allow(now.Add(10 * time.Second)); ok {
		t.Fatal("pause shortened")
	}
}

// The worked example: five failures in 10 s open the circuit for 30 s, then one probe;
// success closes it.
func TestBreakerOpensProbesAndCloses(t *testing.T) {
	g := newTestGate()
	now := t0.Add(5 * time.Second)
	for i := range 4 {
		g.record(now.Add(time.Duration(i)*time.Second), gateFailure, 0, false)
	}
	if g.circuit != circuitClosed {
		t.Fatal("opened after 4 failures")
	}
	g.record(now.Add(4*time.Second), gateFailure, 0, false)
	if g.circuit != circuitOpen || !g.circuitUntil.Equal(now.Add(34*time.Second)) {
		t.Fatalf("after 5 failures: %s until %v", g.circuit, g.circuitUntil)
	}
	opened := now.Add(4 * time.Second)
	if ok, hold, at := g.allow(opened.Add(29 * time.Second)); ok || hold != holdCircuitOpen || !at.Equal(opened.Add(30*time.Second)) {
		t.Fatalf("during open: ok=%v hold=%s", ok, hold)
	}
	probeAt := opened.Add(30 * time.Second)
	if ok, _, _ := g.allow(probeAt); !ok {
		t.Fatal("no probe after the open period")
	}
	if !g.take(probeAt) {
		t.Fatal("first request after open is not the probe")
	}
	if ok, hold, _ := g.allow(probeAt.Add(time.Second)); ok || hold != holdProbing {
		t.Fatalf("second request allowed while probing: hold=%s", hold)
	}
	g.record(probeAt.Add(time.Second), gateSuccess, 0, true)
	if g.circuit != circuitClosed {
		t.Fatal("probe success did not close the circuit")
	}
	if ok, _, _ := g.allow(probeAt.Add(2 * time.Second)); !ok {
		t.Fatal("closed circuit still holding")
	}
}

func TestBreakerFailedProbeReopens(t *testing.T) {
	g := newTestGate()
	for i := range 5 {
		g.record(t0.Add(time.Duration(i)*time.Second), gateFailure, 0, false)
	}
	at := t0.Add(4*time.Second + 30*time.Second)
	g.allow(at)
	g.take(at)
	g.record(at.Add(time.Second), gateFailure, 0, true)
	if g.circuit != circuitOpen || !g.circuitUntil.Equal(at.Add(31*time.Second)) {
		t.Fatalf("failed probe: %s until %v", g.circuit, g.circuitUntil)
	}
}

func TestBreakerWindowSlides(t *testing.T) {
	g := newTestGate()
	// Five failures spread over 20 s never put five inside one 10 s window.
	for i := range 5 {
		g.record(t0.Add(time.Duration(i)*5*time.Second), gateFailure, 0, false)
	}
	if g.circuit != circuitClosed {
		t.Fatal("opened on failures outside the window")
	}
	// Throttling and success do not count.
	for i := range 10 {
		g.record(t0.Add(30*time.Second+time.Duration(i)*time.Millisecond), gateThrottled, 0, false)
		g.record(t0.Add(30*time.Second+time.Duration(i)*time.Millisecond), gateSuccess, 0, false)
	}
	if g.circuit != circuitClosed {
		t.Fatal("opened on 429s or successes")
	}
}

func TestLateAnswersDoNotMoveAnOpenCircuit(t *testing.T) {
	g := newTestGate()
	for i := range 5 {
		g.record(t0, gateFailure, 0, false)
		_ = i
	}
	until := g.circuitUntil
	g.record(t0.Add(time.Second), gateSuccess, 0, false)
	g.record(t0.Add(2*time.Second), gateFailure, 0, false)
	if g.circuit != circuitOpen || !g.circuitUntil.Equal(until) {
		t.Fatal("late answers changed the open circuit")
	}
}

func TestRestoreHonoursThePreviousOwner(t *testing.T) {
	g := newTestGate()
	pause := t0.Add(20 * time.Second)
	open := t0.Add(10 * time.Second)
	g.restore(&pause, circuitHalfOpen, &open)
	if ok, hold, _ := g.allow(t0.Add(15 * time.Second)); ok || hold != holdPaused {
		t.Fatalf("restored pause ignored: %s", hold)
	}
	g2 := newTestGate()
	g2.restore(nil, circuitOpen, &open)
	if ok, hold, _ := g2.allow(t0.Add(5 * time.Second)); ok || hold != holdCircuitOpen {
		t.Fatalf("restored circuit ignored: %s", hold)
	}
}
