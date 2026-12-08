package worker

import (
	"hash/fnv"
	"math/rand/v2"
	"sort"
	"time"
)

// assign decides which endpoints a worker should own, given every endpoint (by tenant)
// and the live, non-draining workers. Every worker computes the same answer from the same
// inputs, so no coordinator is needed; leases settle any disagreement while membership is
// changing.
//
// Each tenant's endpoints are dealt round-robin across workers, starting at an offset
// derived from the tenant id. So a tenant's endpoints are spread over all workers (no
// tenant depends on one worker), and different tenants start on different workers.
func assign(endpoints map[string][]string, workers []string, me string) map[string]bool {
	out := map[string]bool{}
	if len(workers) == 0 {
		return out
	}
	ws := append([]string(nil), workers...)
	sort.Strings(ws)
	for tenant, eps := range endpoints {
		sorted := append([]string(nil), eps...)
		sort.Strings(sorted)
		off := int(hash(tenant) % uint32(len(ws)))
		for i, ep := range sorted {
			if ws[(i+off)%len(ws)] == me {
				out[ep] = true
			}
		}
	}
	return out
}

func hash(s string) uint32 {
	h := fnv.New32a()
	h.Write([]byte(s))
	return h.Sum32()
}

// backoff is "full jitter": a random wait in [0, min(cap, base*2^(attempt-1))]. Spreading
// retries randomly stops a recovering partner from being hit by every retry at once.
func backoff(attempt int, base, max time.Duration, r *rand.Rand) time.Duration {
	ceiling := base
	for i := 1; i < attempt && ceiling < max; i++ {
		ceiling *= 2
	}
	if ceiling > max {
		ceiling = max
	}
	return time.Duration(r.Int64N(int64(ceiling) + 1))
}
