// Package load generates realistic order traffic and keeps the ledger of what Headway
// accepted.
package load

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/jeyaviknan/headway/harness/api"
	"github.com/jeyaviknan/headway/harness/check"
)

// Lifecycle is the order of event types for one order. Events past the end repeat
// "order.updated", which is allowed at any stage after the last.
var Lifecycle = []string{"order.created", "payment.authorized", "order.paid", "order.packed", "order.shipped", "order.delivered"}

// Stage maps an event type to its place in the lifecycle.
var Stage = func() map[string]int {
	m := map[string]int{"order.updated": len(Lifecycle)}
	for i, t := range Lifecycle {
		m[t] = i
	}
	return m
}()

// TypeAt is the event type of the n-th event (0-based) of an order.
func TypeAt(n int) string {
	if n < len(Lifecycle) {
		return Lifecycle[n]
	}
	return "order.updated"
}

// Ledger records accepted events. It is safe for concurrent use.
type Ledger struct {
	mu   sync.Mutex
	sent []check.Sent
	seen map[int64]bool
}

// Add records an accepted event once, however many times the producer retried it.
func (l *Ledger) Add(s check.Sent) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.seen == nil {
		l.seen = map[int64]bool{}
	}
	if l.seen[s.EventID] {
		return
	}
	l.seen[s.EventID] = true
	l.sent = append(l.sent, s)
}

// All returns a copy of the ledger.
func (l *Ledger) All() []check.Sent {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]check.Sent(nil), l.sent...)
}

// Plan describes traffic for one tenant.
type Plan struct {
	Tenant      string
	APIKey      string
	Run         string  // makes keys and idempotency keys unique per run
	KeyPrefix   string  // order ids are KeyPrefix + number
	Orders      int     // distinct partition keys
	Events      int     // events per order, sent in lifecycle order
	Rate        float64 // events per second overall; 0 = as fast as the API takes them
	Batch       int     // events per request
	Concurrency int     // requests in flight
	PadBytes    int     // extra payload bytes
}

// Stats summarises a load run.
type Stats struct {
	Accepted int
	Retries  int
	Elapsed  time.Duration
}

// Run sends the plan's traffic and records every accepted event in the ledger. Events of
// one order go out in rounds (every order's event n is accepted before any order's event
// n+1 is sent), so each order's events are accepted in lifecycle order. Failed requests
// are retried with the same idempotency keys until ctx ends, so an API restart loses
// nothing and duplicates nothing.
func Run(ctx context.Context, c *api.Client, p Plan, led *Ledger) (Stats, error) {
	if p.Batch <= 0 {
		p.Batch = 200
	}
	if p.Concurrency <= 0 {
		p.Concurrency = 4
	}
	start := time.Now()
	var st Stats
	var mu sync.Mutex
	pad := make([]byte, p.PadBytes)
	for i := range pad {
		pad[i] = 'x'
	}
	var tick *time.Ticker
	if p.Rate > 0 {
		perBatch := time.Duration(float64(time.Second) * float64(p.Batch) / p.Rate)
		tick = time.NewTicker(max(perBatch, time.Millisecond))
		defer tick.Stop()
	}
	for round := range p.Events {
		typ := TypeAt(round)
		sem := make(chan struct{}, p.Concurrency)
		var wg sync.WaitGroup
		var firstErr error
		for from := 0; from < p.Orders; from += p.Batch {
			if tick != nil {
				select {
				case <-tick.C:
				case <-ctx.Done():
					return st, ctx.Err()
				}
			}
			to := min(from+p.Batch, p.Orders)
			evs := make([]api.Event, 0, to-from)
			for o := from; o < to; o++ {
				key := fmt.Sprintf("%s%d", p.KeyPrefix, o)
				payload, _ := json.Marshal(map[string]any{"order_id": key, "stage": typ, "n": round, "run": p.Run, "pad": string(pad)})
				evs = append(evs, api.Event{PartitionKey: key, Type: typ, IdempotencyKey: fmt.Sprintf("%s/%s/%d", p.Run, key, round), Payload: payload})
			}
			sem <- struct{}{}
			wg.Add(1)
			go func() {
				defer wg.Done()
				defer func() { <-sem }()
				n, retries, err := sendWithRetry(ctx, c, p, evs, led)
				mu.Lock()
				st.Accepted += n
				st.Retries += retries
				if err != nil && firstErr == nil {
					firstErr = err
				}
				mu.Unlock()
			}()
		}
		wg.Wait()
		if firstErr != nil {
			st.Elapsed = time.Since(start)
			return st, firstErr
		}
	}
	st.Elapsed = time.Since(start)
	return st, nil
}

func sendWithRetry(ctx context.Context, c *api.Client, p Plan, evs []api.Event, led *Ledger) (int, int, error) {
	wait := 100 * time.Millisecond
	for retries := 0; ; retries++ {
		res, err := c.Send(ctx, p.APIKey, evs)
		if err == nil {
			now := time.Now()
			fresh := 0
			for i, a := range res {
				led.Add(check.Sent{Tenant: p.Tenant, Key: evs[i].PartitionKey, Type: evs[i].Type, EventID: a.EventID, AcceptedAt: now, Deliveries: a.Deliveries})
				if !a.Duplicate {
					fresh++
				}
			}
			return len(res), retries, nil
		}
		var se *api.StatusError
		if errors.As(err, &se) && se.Code >= 400 && se.Code < 500 {
			return 0, retries, err // our mistake; retrying will not help
		}
		select {
		case <-ctx.Done():
			return 0, retries, fmt.Errorf("gave up: %w (last error: %v)", ctx.Err(), err)
		case <-time.After(wait):
		}
		wait = min(wait*2, 2*time.Second)
	}
}
