package worker

import "time"

// Circuit breaker states, stored in endpoints.circuit_state.
const (
	circuitClosed   = "closed"
	circuitOpen     = "open"
	circuitHalfOpen = "half_open"
)

// Reasons a gate holds an endpoint back. They label metrics and the "why" report.
const (
	holdPaused      = "paused_retry_after"
	holdCircuitOpen = "circuit_open"
	holdProbing     = "circuit_probe_in_flight"
	holdRateLimit   = "rate_limit"
)

// gate decides whether one more request may go to an endpoint now. It combines the
// endpoint's token bucket, any Retry-After pause and the circuit breaker. It lives in the
// memory of the endpoint's owner; pause and breaker state are also written to the database
// when they change, so a new owner honours them. Time is passed in, so tests can drive it.
type gate struct {
	rate   float64 // tokens per second
	burst  float64
	tokens float64
	last   time.Time

	pausedUntil time.Time

	circuit      string
	circuitUntil time.Time
	failures     []time.Time // breaker failures inside the window, oldest first
	probing      bool

	threshold int
	window    time.Duration
	cooldown  time.Duration

	dirty bool // pause or breaker state changed and should be persisted
}

func newGate(rate float64, burst int, threshold int, window, cooldown time.Duration, now time.Time) *gate {
	// A new owner starts with an empty bucket, so a handover can never burst past the rate.
	return &gate{rate: rate, burst: float64(burst), last: now, circuit: circuitClosed,
		threshold: threshold, window: window, cooldown: cooldown}
}

// configure applies a new rate limit without resetting the bucket.
func (g *gate) configure(rate float64, burst int) {
	g.rate, g.burst = rate, float64(burst)
	if g.tokens > g.burst {
		g.tokens = g.burst
	}
}

// restore applies state persisted by a previous owner.
func (g *gate) restore(pausedUntil *time.Time, circuit string, circuitUntil *time.Time) {
	if pausedUntil != nil {
		g.pausedUntil = *pausedUntil
	}
	if circuit == circuitOpen || circuit == circuitHalfOpen {
		// A probe may have been in flight at the old owner; start a fresh open period
		// from the stored deadline, after which this owner sends its own probe.
		g.circuit = circuitOpen
		if circuitUntil != nil {
			g.circuitUntil = *circuitUntil
		}
	}
}

func (g *gate) refill(now time.Time) {
	if now.After(g.last) {
		g.tokens += now.Sub(g.last).Seconds() * g.rate
		if g.tokens > g.burst {
			g.tokens = g.burst
		}
		g.last = now
	}
}

// allow reports whether a request may be sent now. If not, it says why and when to look
// again. It does not consume anything.
func (g *gate) allow(now time.Time) (ok bool, hold string, retryAt time.Time) {
	if now.Before(g.pausedUntil) {
		return false, holdPaused, g.pausedUntil
	}
	switch g.circuit {
	case circuitOpen:
		if now.Before(g.circuitUntil) {
			return false, holdCircuitOpen, g.circuitUntil
		}
		g.circuit = circuitHalfOpen
		g.probing = false
		fallthrough
	case circuitHalfOpen:
		if g.probing {
			return false, holdProbing, time.Time{}
		}
	}
	g.refill(now)
	if g.tokens < 1 {
		wait := time.Duration((1 - g.tokens) / g.rate * float64(time.Second))
		return false, holdRateLimit, now.Add(wait)
	}
	return true, "", time.Time{}
}

// take consumes one request. It returns true if that request is the half-open probe.
func (g *gate) take(now time.Time) (probe bool) {
	g.refill(now)
	g.tokens--
	if g.circuit == circuitHalfOpen {
		g.probing = true
		return true
	}
	return false
}

// outcome kinds as the gate sees them.
type gateOutcome int

const (
	gateSuccess   gateOutcome = iota // 2xx, or any answer that shows the endpoint is up
	gateFailure                      // 5xx, 408, timeout, connection error: counts toward the breaker
	gateThrottled                    // 429
)

// record feeds a finished request back. pause is the Retry-After for throttled requests.
func (g *gate) record(now time.Time, o gateOutcome, pause time.Duration, probe bool) {
	if o == gateThrottled {
		until := now.Add(pause)
		if until.After(g.pausedUntil) {
			g.pausedUntil = until
			g.dirty = true
		}
	}
	if probe {
		g.probing = false
		if o == gateFailure {
			g.open(now)
		} else {
			g.circuit = circuitClosed
			g.failures = g.failures[:0]
			g.dirty = true
		}
		return
	}
	if g.circuit != circuitClosed || o != gateFailure {
		// Answers to requests sent before the circuit opened do not move it.
		return
	}
	cut := now.Add(-g.window)
	i := 0
	for i < len(g.failures) && !g.failures[i].After(cut) {
		i++
	}
	g.failures = append(g.failures[i:], now)
	if len(g.failures) >= g.threshold {
		g.open(now)
	}
}

func (g *gate) open(now time.Time) {
	g.circuit = circuitOpen
	g.circuitUntil = now.Add(g.cooldown)
	g.failures = g.failures[:0]
	g.dirty = true
}

// state returns what is persisted for the endpoint.
func (g *gate) state() (pausedUntil *time.Time, circuit string, circuitUntil *time.Time) {
	if !g.pausedUntil.IsZero() {
		p := g.pausedUntil
		pausedUntil = &p
	}
	if g.circuit != circuitClosed {
		c := g.circuitUntil
		circuitUntil = &c
	}
	return pausedUntil, g.circuit, circuitUntil
}
