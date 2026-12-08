package worker

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// Latency buckets from 5 ms to 10 minutes: tenants care about seconds, but backoff and
// open circuits push some deliveries into minutes, and those must stay visible.
var latencyBuckets = []float64{.005, .01, .025, .05, .1, .25, .5, 1, 2, 5, 10, 30, 60, 120, 300, 600}

var (
	mAttempts = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "headway_delivery_attempts_total",
		Help: "Delivery attempts by outcome (delivered, failed, throttled) and HTTP status class.",
	}, []string{"tenant", "endpoint", "outcome", "code"})

	mAttemptSeconds = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "headway_attempt_duration_seconds",
		Help:    "Time the partner took to answer one attempt.",
		Buckets: latencyBuckets,
	}, []string{"tenant", "endpoint"})

	mDeliveryLatency = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "headway_delivery_latency_seconds",
		Help:    "Accept-to-delivery time: from the 202 to the partner's 2xx being recorded.",
		Buckets: latencyBuckets,
	}, []string{"tenant"})

	mDispatchWait = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "headway_dispatch_wait_seconds",
		Help:    "Time a due lane head waited for a dispatch slot (scheduling delay: fair share, rate limits, pauses).",
		Buckets: latencyBuckets,
	}, []string{"tenant"})

	mInFlight = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "headway_inflight",
		Help: "Deliveries sent and not yet recorded, per tenant, on this worker.",
	}, []string{"tenant"})

	mHeld = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "headway_endpoint_held",
		Help: "1 while an endpoint with due work is held back, labelled with the reason.",
	}, []string{"tenant", "endpoint", "reason"})

	mCircuit = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "headway_endpoint_circuit_open",
		Help: "1 while the endpoint's circuit breaker is open or half-open.",
	}, []string{"tenant", "endpoint"})

	mParked = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "headway_lanes_parked_total",
		Help: "Lanes moved to the DLQ after exhausting their attempts.",
	}, []string{"tenant", "endpoint"})

	mLeasesOwned = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "headway_leases_owned",
		Help: "Endpoint leases this worker holds.",
	})

	mLeaseLost = promauto.NewCounter(prometheus.CounterOpts{
		Name: "headway_leases_lost_total",
		Help: "Leases lost without being released (taken over or expired).",
	})

	mAckBatch = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "headway_ack_batch_size",
		Help:    "Results recorded per ack transaction.",
		Buckets: []float64{1, 2, 4, 8, 16, 32, 64, 128, 256},
	})

	mAckSeconds = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "headway_ack_commit_seconds",
		Help:    "Time to record one batch of results.",
		Buckets: prometheus.ExponentialBuckets(0.0005, 2, 14),
	})

	mUnacked = promauto.NewCounter(prometheus.CounterOpts{
		Name: "headway_deliveries_abandoned_total",
		Help: "Attempts whose result was not recorded (cancelled at shutdown or lease loss); they are sent again.",
	})
)

func codeClass(status int) string {
	switch {
	case status == 0:
		return "error"
	case status == 429:
		return "429"
	default:
		return string('0'+byte(status/100)) + "xx"
	}
}
