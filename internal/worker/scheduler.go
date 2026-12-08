package worker

import (
	"context"
	"log/slog"
	"math/rand/v2"
	"sort"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/jeyaviknan/headway/internal/admin"
	"github.com/jeyaviknan/headway/internal/config"
	"github.com/jeyaviknan/headway/internal/lanes"
	"github.com/jeyaviknan/headway/internal/signing"
)

// endpoint is the scheduler's view of an endpoint this worker owns (or is letting go of).
type endpoint struct {
	id, tenant string
	epoch      int64
	owned      bool // lease held; false once lost or released (in-flight sends may still finish)
	releasing  bool // asked to hand it back once idle
	expired    bool // local lease deadline passed without renewal
	deadline   time.Time

	cfg  *admin.EndpointConfig // nil until loaded after acquiring
	keys []signing.Key
	gate *gate

	buffer      []lanes.Head // due heads read from the database, oldest-ready first
	hasWork     bool         // the database may have more due heads
	refilling   bool
	refillToken int
	refillAfter time.Time // back off refills after an error

	inflight map[int64]*flight // by lane id: sent or waiting to be recorded

	ctx    context.Context // cancelled when the lease is lost or expires, or at the drain deadline
	cancel context.CancelFunc
	hold   string // why due work is held back right now (metrics)
}

type flight struct {
	head  lanes.Head
	epoch int64
	probe bool
}

type tenantState struct {
	endpoints []string // sorted
	rr        int
}

type sendDone struct {
	endpoint string
	flight   *flight
	r        sendResult
	canceled bool
}

type refillDone struct {
	endpoint string
	token    int
	epoch    int64
	limit    int
	heads    []lanes.Head
	err      error
}

type pollDone struct {
	ids []string
	err error
}

type configDone struct {
	cfgs []admin.EndpointConfig
	err  error
}

// scheduler is the single goroutine that owns all dispatch state. Everything else
// (sends, refills, polls, config loads, acks, lease changes) reports back over channels,
// so none of this state needs locks.
type scheduler struct {
	cfg      config.Config
	log      *slog.Logger
	pool     *pgxpool.Pool
	workerID string
	send     *sender
	now      func() time.Time
	rand     *rand.Rand

	bg         context.Context // database work; outlives the drain
	sendCtx    context.Context // parent of every endpoint context
	cancelSend context.CancelFunc
	quit       chan struct{}

	eps      map[string]*endpoint
	tenants  map[string]*tenantState
	drr      *drr
	inflight int
	draining bool
	polling  bool
	loading  bool

	leaseEv  <-chan leaseEvent
	releases chan<- lanes.Fence
	ackIn    chan<- ackItem
	acked    <-chan ackDone
	results  chan sendDone
	refilled chan refillDone
	polled   chan pollDone
	configs  chan configDone
}

func (s *scheduler) run(stop <-chan struct{}) {
	poll := time.NewTicker(s.cfg.PollEvery)
	house := time.NewTicker(250 * time.Millisecond)
	reload := time.NewTicker(2 * time.Second)
	wake := time.NewTimer(time.Hour)
	defer func() {
		poll.Stop()
		house.Stop()
		reload.Stop()
		wake.Stop()
		close(s.quit)
	}()
	var drainDeadline <-chan time.Time
	for {
		select {
		case <-stop:
			stop = nil
			s.startDrain()
			drainDeadline = time.After(s.cfg.DrainTimeout)
		case <-drainDeadline:
			s.log.Warn("drain deadline reached; abandoning in-flight deliveries (they will be sent again)", "inflight", s.inflight)
			s.cancelSend()
		case ev := <-s.leaseEv:
			s.onLease(ev)
		case d := <-s.results:
			s.onResult(d)
		case d := <-s.acked:
			s.onAcked(d)
		case d := <-s.refilled:
			s.onRefill(d)
		case d := <-s.polled:
			s.onPoll(d)
		case d := <-s.configs:
			s.onConfig(d)
		case <-poll.C:
			s.poll()
		case <-house.C:
			s.housekeeping()
		case <-reload.C:
			s.loadConfig(nil)
		case <-wake.C:
		}
		if s.draining && len(s.eps) == 0 && s.inflight == 0 {
			s.log.Info("drained")
			return
		}
		next := s.dispatch()
		if !wake.Stop() {
			select {
			case <-wake.C:
			default:
			}
		}
		if next.IsZero() {
			wake.Reset(time.Hour)
		} else {
			wake.Reset(max(next.Sub(s.now()), time.Millisecond))
		}
	}
}

// ---- lease changes ----

func (s *scheduler) onLease(ev leaseEvent) {
	switch ev.kind {
	case evAcquired:
		var ids []string
		for _, f := range ev.fences {
			ep := s.eps[f.EndpointID]
			if ep == nil {
				ep = &endpoint{id: f.EndpointID, tenant: ev.tenants[f.EndpointID], inflight: map[int64]*flight{}}
				s.eps[ep.id] = ep
				s.addToTenant(ep)
			}
			if ep.cancel != nil {
				ep.cancel()
			}
			ep.epoch, ep.owned, ep.releasing, ep.expired = f.Epoch, true, false, false
			ep.deadline = ev.deadline
			ep.ctx, ep.cancel = context.WithCancel(s.sendCtx)
			ep.cfg, ep.buffer, ep.hasWork = nil, nil, true
			ep.gate = newGate(1, 1, s.cfg.BreakerFailures, s.cfg.BreakerWindow, s.cfg.BreakerCooldown, s.now())
			if s.draining {
				// Acquired just before the drain began: give it straight back.
				ep.releasing = true
				s.maybeRelease(ep)
				continue
			}
			ids = append(ids, ep.id)
		}
		s.loadConfig(ids)
	case evRenewed:
		for _, f := range ev.fences {
			ep := s.eps[f.EndpointID]
			if ep == nil || !ep.owned || ep.epoch != f.Epoch {
				continue
			}
			ep.deadline = ev.deadline
			if ep.expired {
				ep.expired = false
				ep.ctx, ep.cancel = context.WithCancel(s.sendCtx)
				ep.hasWork = true
			}
		}
	case evLost:
		for _, f := range ev.fences {
			if ep := s.eps[f.EndpointID]; ep != nil && ep.owned && ep.epoch == f.Epoch {
				s.lose(ep, "lease lost")
			}
		}
	case evRelease:
		for _, f := range ev.fences {
			if ep := s.eps[f.EndpointID]; ep != nil && ep.owned && ep.epoch == f.Epoch {
				ep.releasing, ep.buffer = true, nil
				s.maybeRelease(ep)
			}
		}
	}
}

func (s *scheduler) addToTenant(ep *endpoint) {
	t := s.tenants[ep.tenant]
	if t == nil {
		t = &tenantState{}
		s.tenants[ep.tenant] = t
		s.drr.set(ep.tenant, 1)
	}
	t.endpoints = append(t.endpoints, ep.id)
	sort.Strings(t.endpoints)
}

// lose stops using an endpoint whose lease is gone. In-flight sends are cancelled: the
// new owner will send those deliveries again.
func (s *scheduler) lose(ep *endpoint, why string) {
	s.log.Warn(why, "endpoint", ep.id, "epoch", ep.epoch, "inflight", len(ep.inflight))
	ep.owned, ep.buffer = false, nil
	ep.cancel()
	s.maybeForget(ep)
}

// maybeRelease hands an endpoint back once nothing is in flight and every result is
// recorded, so the next owner continues from exactly the right place in every lane.
func (s *scheduler) maybeRelease(ep *endpoint) {
	if !ep.owned || !ep.releasing || len(ep.inflight) > 0 {
		return
	}
	ep.owned = false
	ep.cancel()
	s.releases <- lanes.Fence{EndpointID: ep.id, Epoch: ep.epoch}
	s.log.Info("endpoint released", "endpoint", ep.id, "epoch", ep.epoch)
	s.maybeForget(ep)
}

func (s *scheduler) maybeForget(ep *endpoint) {
	if ep.owned || len(ep.inflight) > 0 {
		return
	}
	delete(s.eps, ep.id)
	for _, reason := range []string{holdPaused, holdCircuitOpen, holdProbing, holdRateLimit, "concurrency"} {
		mHeld.DeleteLabelValues(ep.tenant, ep.id, reason)
	}
	mCircuit.DeleteLabelValues(ep.tenant, ep.id)
	t := s.tenants[ep.tenant]
	if t == nil {
		return
	}
	for i, id := range t.endpoints {
		if id == ep.id {
			t.endpoints = append(t.endpoints[:i], t.endpoints[i+1:]...)
			break
		}
	}
	if len(t.endpoints) == 0 {
		delete(s.tenants, ep.tenant)
		s.drr.remove(ep.tenant)
	}
}

func (s *scheduler) startDrain() {
	s.log.Info("draining", "inflight", s.inflight, "endpoints", len(s.eps))
	s.draining = true
	for _, ep := range s.eps {
		ep.releasing, ep.buffer = true, nil
		s.maybeRelease(ep)
	}
}

// ---- configuration ----

func (s *scheduler) loadConfig(ids []string) {
	if ids == nil {
		if s.loading {
			return
		}
		for id, ep := range s.eps {
			if ep.owned {
				ids = append(ids, id)
			}
		}
		s.loading = true
	}
	if len(ids) == 0 {
		s.loading = false
		return
	}
	go func() {
		cfgs, err := admin.EndpointConfigs(s.bg, s.pool, ids)
		select {
		case s.configs <- configDone{cfgs: cfgs, err: err}:
		case <-s.quit:
		}
	}()
}

func (s *scheduler) onConfig(d configDone) {
	s.loading = false
	if d.err != nil {
		s.log.Warn("loading endpoint config failed", "err", d.err)
		return
	}
	for _, c := range d.cfgs {
		ep := s.eps[c.ID]
		if ep == nil || !ep.owned {
			continue
		}
		if ep.cfg == nil {
			// First config since acquiring: honour the pause and breaker state the
			// previous owner recorded.
			ep.gate.restore(c.PausedUntil, c.Circuit, c.CircuitUntil)
		}
		ep.gate.configure(c.RatePerSec, c.Burst)
		cfg := c
		ep.cfg = &cfg
		ep.keys = ep.keys[:0]
		for _, k := range c.Keys {
			ep.keys = append(ep.keys, signing.Key{Version: k.Version, Secret: k.Secret})
		}
		s.drr.set(ep.tenant, c.TenantWeight)
	}
}

// ---- finding work ----

func (s *scheduler) poll() {
	if s.polling || s.draining {
		return
	}
	var ids []string
	for id, ep := range s.eps {
		if ep.owned && !ep.releasing && !ep.expired && ep.cfg != nil && !ep.hasWork && !ep.refilling && len(ep.buffer) < ep.cfg.MaxInFlight {
			ids = append(ids, id)
		}
	}
	if len(ids) == 0 {
		return
	}
	s.polling = true
	go func() {
		got, err := lanes.EndpointsWithWork(s.bg, s.pool, ids)
		select {
		case s.polled <- pollDone{ids: got, err: err}:
		case <-s.quit:
		}
	}()
}

func (s *scheduler) onPoll(d pollDone) {
	s.polling = false
	if d.err != nil {
		s.log.Warn("poll failed", "err", d.err)
		return
	}
	for _, id := range d.ids {
		if ep := s.eps[id]; ep != nil {
			ep.hasWork = true
		}
	}
}

// maybeRefill tops up an endpoint's buffer of due heads. Lanes already buffered or in
// flight are excluded, so a lane is never sent twice at once; the next head of a lane is
// only read after the previous one's result is recorded.
func (s *scheduler) maybeRefill(ep *endpoint, now time.Time) {
	if !ep.owned || ep.releasing || ep.expired || s.draining || ep.cfg == nil || ep.refilling || !ep.hasWork ||
		now.Before(ep.refillAfter) || len(ep.buffer) >= ep.cfg.MaxInFlight {
		return
	}
	exclude := make([]int64, 0, len(ep.inflight)+len(ep.buffer))
	for id := range ep.inflight {
		exclude = append(exclude, id)
	}
	for _, h := range ep.buffer {
		exclude = append(exclude, h.LaneID)
	}
	limit := max(2*ep.cfg.MaxInFlight, 16) - len(ep.buffer)
	ep.refilling, ep.hasWork = true, false
	ep.refillToken++
	d := refillDone{endpoint: ep.id, token: ep.refillToken, epoch: ep.epoch, limit: limit}
	go func() {
		d.heads, d.err = lanes.ReadyHeads(s.bg, s.pool, d.endpoint, exclude, d.limit)
		select {
		case s.refilled <- d:
		case <-s.quit:
		}
	}()
}

func (s *scheduler) onRefill(d refillDone) {
	ep := s.eps[d.endpoint]
	if ep == nil || d.token != ep.refillToken {
		return
	}
	ep.refilling = false
	if d.err != nil {
		s.log.Warn("reading due heads failed", "endpoint", ep.id, "err", d.err)
		ep.hasWork, ep.refillAfter = true, s.now().Add(time.Second)
		return
	}
	if !ep.owned || ep.releasing || ep.epoch != d.epoch {
		return
	}
	for _, h := range d.heads {
		if _, busy := ep.inflight[h.LaneID]; !busy {
			ep.buffer = append(ep.buffer, h)
		}
	}
	if len(d.heads) == d.limit {
		ep.hasWork = true
	}
}

// ---- dispatch ----

// sendable reports whether ep can take one more request now; if not, the reason and
// (for gates) when to look again.
func (s *scheduler) sendable(ep *endpoint, now time.Time) (bool, string, time.Time) {
	if !ep.owned || ep.releasing || ep.expired || s.draining || ep.cfg == nil || !ep.cfg.Enabled || len(ep.buffer) == 0 {
		return false, "", time.Time{}
	}
	if !now.Before(ep.deadline) {
		return false, "", time.Time{}
	}
	if len(ep.inflight) >= ep.cfg.MaxInFlight {
		return false, "concurrency", time.Time{}
	}
	ok, hold, at := ep.gate.allow(now)
	return ok, hold, at
}

// pick returns a sendable endpoint of the tenant, round-robin across its endpoints.
func (s *scheduler) pick(tenant string, now time.Time, advance bool) *endpoint {
	t := s.tenants[tenant]
	if t == nil {
		return nil
	}
	n := len(t.endpoints)
	for i := range n {
		idx := (t.rr + i) % n
		ep := s.eps[t.endpoints[idx]]
		if ok, _, _ := s.sendable(ep, now); ok {
			if advance {
				t.rr = (idx + 1) % n
			}
			return ep
		}
	}
	return nil
}

// dispatch hands out free slots: tenants by deficit round robin, then endpoints of the
// chosen tenant round-robin, then the longest-waiting due lane of that endpoint. It
// returns the earliest time a held-back endpoint may become sendable.
func (s *scheduler) dispatch() time.Time {
	now := s.now()
	for s.inflight < s.cfg.MaxInFlight {
		tenant, ok := s.drr.next(func(t string) bool { return s.pick(t, now, false) != nil })
		if !ok {
			break
		}
		ep := s.pick(tenant, now, true)
		h := ep.buffer[0]
		ep.buffer = ep.buffer[1:]
		s.launch(ep, h, ep.gate.take(now), now)
	}
	var wake time.Time
	for _, ep := range s.eps {
		s.maybeRefill(ep, now)
		hold := ""
		if len(ep.buffer) > 0 {
			ok, h, at := s.sendable(ep, now)
			if !ok {
				hold = h
			}
			if !at.IsZero() && (wake.IsZero() || at.Before(wake)) {
				wake = at
			}
		}
		if hold != ep.hold {
			if ep.hold != "" {
				mHeld.WithLabelValues(ep.tenant, ep.id, ep.hold).Set(0)
			}
			if hold != "" {
				mHeld.WithLabelValues(ep.tenant, ep.id, hold).Set(1)
			}
			ep.hold = hold
		}
	}
	return wake
}

func (s *scheduler) launch(ep *endpoint, h lanes.Head, probe bool, now time.Time) {
	f := &flight{head: h, epoch: ep.epoch, probe: probe}
	ep.inflight[h.LaneID] = f
	s.inflight++
	mInFlight.WithLabelValues(ep.tenant).Inc()
	mDispatchWait.WithLabelValues(ep.tenant).Observe(max(now.Sub(h.ReadyAt), 0).Seconds())

	url, keys, ctx := ep.cfg.URL, append([]signing.Key(nil), ep.keys...), ep.ctx
	id := ep.id
	go func() {
		sendCtx, cancel := context.WithTimeout(ctx, s.cfg.HTTPTimeout)
		r := s.send.send(sendCtx, url, keys, h, h.Attempts+1)
		cancel()
		// Cancelled by us (lease lost, drain deadline): the result is unknown, so it is
		// not recorded and the delivery will be sent again with the same id.
		canceled := r.outcome != lanes.Delivered && ctx.Err() != nil
		select {
		case s.results <- sendDone{endpoint: id, flight: f, r: r, canceled: canceled}:
		case <-s.quit:
		}
	}()
}

func (s *scheduler) onResult(d sendDone) {
	ep := s.eps[d.endpoint]
	f := d.flight
	if d.canceled || ep == nil || f.epoch != ep.epoch {
		mUnacked.Inc()
		s.finish(ep, f)
		return
	}
	now := s.now()
	if ep.owned {
		ep.gate.record(now, d.r.gate, d.r.pause, f.probe)
	}
	res := lanes.Result{Head: f.head, Epoch: f.epoch, Outcome: d.r.outcome, Status: d.r.status, Error: d.r.err,
		StartedAt: d.r.started, Duration: d.r.elapsed}
	if res.Outcome == lanes.Failed {
		attempts := f.head.Attempts + 1
		if attempts >= s.cfg.MaxAttempts {
			res.Park = true
		} else {
			res.RetryIn = backoff(attempts, s.cfg.RetryBase, s.cfg.RetryCap, s.rand)
		}
	}
	mAttempts.WithLabelValues(ep.tenant, ep.id, res.Outcome.String(), codeClass(d.r.status)).Inc()
	mAttemptSeconds.WithLabelValues(ep.tenant, ep.id).Observe(d.r.elapsed.Seconds())
	s.ackIn <- ackItem{result: &res}
	if ep.owned && ep.gate.dirty {
		ep.gate.dirty = false
		paused, circuit, until := ep.gate.state()
		s.ackIn <- ackItem{state: &lanes.EndpointState{EndpointID: ep.id, Epoch: ep.epoch, PausedUntil: paused, Circuit: circuit, CircuitUntil: until}}
		mCircuit.WithLabelValues(ep.tenant, ep.id).Set(b2f(circuit != circuitClosed))
		if circuit == circuitOpen && f.probe {
			s.log.Warn("circuit re-opened after failed probe", "endpoint", ep.id)
		} else if circuit == circuitOpen {
			s.log.Warn("circuit opened", "endpoint", ep.id, "until", until)
		} else if f.probe {
			s.log.Info("circuit closed after successful probe", "endpoint", ep.id)
		}
	}
}

func (s *scheduler) onAcked(d ackDone) {
	now := s.now()
	lost := map[lanes.Fence]bool{}
	for _, f := range d.lost {
		lost[f] = true
	}
	touched := map[*endpoint]bool{}
	for _, r := range d.results {
		ep := s.eps[r.Head.EndpointID]
		if ep == nil {
			continue
		}
		touched[ep] = true
		if f := ep.inflight[r.Head.LaneID]; f != nil {
			s.finish(ep, f)
		}
		ep.hasWork = true
		if d.err != nil || lost[lanes.Fence{EndpointID: ep.id, Epoch: r.Epoch}] {
			mUnacked.Inc()
			continue
		}
		switch {
		case r.Outcome == lanes.Delivered:
			mDeliveryLatency.WithLabelValues(ep.tenant).Observe(now.Sub(r.Head.AcceptedAt).Seconds())
		case r.Park:
			mParked.WithLabelValues(ep.tenant, ep.id).Inc()
			s.log.Warn("lane parked in DLQ", "endpoint", ep.id, "partition_key", r.Head.PartitionKey, "seq", r.Head.Seq, "error", r.Error)
		}
	}
	for f := range lost {
		if ep := s.eps[f.EndpointID]; ep != nil && ep.owned && ep.epoch == f.Epoch {
			s.lose(ep, "lease lost (fence rejected ack)")
		}
	}
	for ep := range touched {
		if s.eps[ep.id] == ep {
			s.maybeRelease(ep)
			s.maybeForget(ep)
		}
	}
}

// finish frees the slot a flight held.
func (s *scheduler) finish(ep *endpoint, f *flight) {
	s.inflight--
	if ep == nil {
		return
	}
	if ep.inflight[f.head.LaneID] == f {
		delete(ep.inflight, f.head.LaneID)
	}
	mInFlight.WithLabelValues(ep.tenant).Dec()
	s.maybeRelease(ep)
	s.maybeForget(ep)
}

// housekeeping stops sending on leases whose local deadline passed without renewal.
func (s *scheduler) housekeeping() {
	now := s.now()
	for _, ep := range s.eps {
		if ep.owned && !ep.expired && !now.Before(ep.deadline) {
			s.log.Warn("lease deadline passed without renewal; stopping sends", "endpoint", ep.id)
			ep.expired, ep.buffer = true, nil
			ep.cancel()
		}
	}
}

func b2f(b bool) float64 {
	if b {
		return 1
	}
	return 0
}
