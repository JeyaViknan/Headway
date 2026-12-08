package worker

import (
	"fmt"
	"math/rand/v2"
	"testing"
	"time"
)

func TestAssignCoversEveryEndpointExactlyOnce(t *testing.T) {
	eps := map[string][]string{}
	n := 0
	for ten := range 30 {
		for e := range 1 + ten%13 {
			eps[fmt.Sprint("t", ten)] = append(eps[fmt.Sprint("t", ten)], fmt.Sprintf("t%d-e%d", ten, e))
			n++
		}
	}
	for _, workers := range [][]string{{"w1"}, {"w1", "w2"}, {"w2", "w1", "w3"}} {
		owner := map[string]string{}
		for _, w := range workers {
			for ep := range assign(eps, workers, w) {
				if prev, dup := owner[ep]; dup {
					t.Fatalf("%s assigned to %s and %s", ep, prev, w)
				}
				owner[ep] = w
			}
		}
		if len(owner) != n {
			t.Fatalf("%v: %d of %d endpoints assigned", workers, len(owner), n)
		}
		// Each tenant with at least as many endpoints as workers uses every worker.
		for ten, list := range eps {
			if len(list) < len(workers) {
				continue
			}
			used := map[string]bool{}
			for _, ep := range list {
				used[owner[ep]] = true
			}
			if len(used) != len(workers) {
				t.Fatalf("tenant %s uses %d of %d workers", ten, len(used), len(workers))
			}
		}
	}
	if got := assign(eps, nil, "w1"); len(got) != 0 {
		t.Fatal("no workers but endpoints assigned")
	}
}

func TestBackoffIsBoundedFullJitter(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 1))
	for attempt := 1; attempt <= 12; attempt++ {
		ceiling := min(time.Second<<(attempt-1), time.Minute)
		var maxSeen time.Duration
		for range 2000 {
			d := backoff(attempt, time.Second, time.Minute, r)
			if d < 0 || d > ceiling {
				t.Fatalf("attempt %d: %s outside [0, %s]", attempt, d, ceiling)
			}
			maxSeen = max(maxSeen, d)
		}
		if maxSeen < ceiling*9/10 {
			t.Fatalf("attempt %d: jitter never came near the ceiling %s (max %s)", attempt, ceiling, maxSeen)
		}
	}
}
