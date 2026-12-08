// Package partner is a mock partner: one HTTP server that plays any number of partner
// endpoints (POST /p/{endpoint}). Each endpoint has a behaviour (healthy, slow, flapping,
// rate-limited, failing) that the scenario runner sets and changes over the control API.
// Every request is recorded as a receipt, with its own signature check, so the checker
// can judge order, loss, duplicates and gate behaviour from the partner's point of view.
package partner

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"math/rand/v2"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Behaviour configures one endpoint.
type Behaviour struct {
	Mode     string  `json:"mode"`               // healthy | slow | flapping | ratelimit | failing
	DelayMS  int     `json:"delay_ms,omitempty"` // added to every response (slow: default 10000)
	FailRate float64 `json:"fail_rate,omitempty"`

	// ratelimit: at most Limit requests per Window, then 429 with Retry-After for RetryAfterS.
	Limit       int `json:"limit,omitempty"`
	WindowMS    int `json:"window_ms,omitempty"`
	RetryAfterS int `json:"retry_after_s,omitempty"`

	// failing: answer FailStatus (default 500) to requests whose key or type matches
	// (empty lists match everything).
	FailKeys   []string `json:"fail_keys,omitempty"`
	FailTypes  []string `json:"fail_types,omitempty"`
	FailStatus int      `json:"fail_status,omitempty"`
	FailTimes  int      `json:"fail_times,omitempty"` // fail only the first N requests of each delivery (0 = always)

	// Secrets this partner knows. A request is valid if any of its signatures verifies
	// with any of them.
	Secrets []string `json:"secrets,omitempty"`
}

// Receipt is one request as the partner saw it.
type Receipt struct {
	Endpoint    string    `json:"endpoint"`
	DeliveryID  string    `json:"delivery_id"`
	EventID     string    `json:"event_id"`
	Tenant      string    `json:"tenant"`
	Key         string    `json:"key"`
	Seq         int64     `json:"seq"`
	Type        string    `json:"type"`
	Attempt     int       `json:"attempt"`
	Arrived     time.Time `json:"arrived"`
	Responded   time.Time `json:"responded"`
	Status      int       `json:"status"`
	RetryAfterS int       `json:"retry_after_s,omitempty"`
	SigValid    bool      `json:"sig_valid"`
	SigVersions []string  `json:"sig_versions"`
	SigMatched  []string  `json:"sig_matched"` // which of the partner's secrets matched, by index ("s0", "s1")
	Aborted     bool      `json:"aborted,omitempty"`
	Sender      string    `json:"sender,omitempty"` // the User-Agent: which worker sent it
}

type endpoint struct {
	b       Behaviour
	window  time.Time
	used    int
	blocked time.Time      // ratelimit: answering 429 until then
	failed  map[string]int // failing: failures so far per delivery id
}

// Server is the mock partner.
type Server struct {
	mu        sync.Mutex
	endpoints map[string]*endpoint
	receipts  []Receipt
	rand      *rand.Rand
}

// New returns an empty mock partner; unknown endpoints behave as healthy.
func New() *Server {
	return &Server{endpoints: map[string]*endpoint{}, rand: rand.New(rand.NewPCG(rand.Uint64(), 1))}
}

// Handler serves partner endpoints and the control API.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /p/{endpoint}", s.deliver)
	mux.HandleFunc("PUT /control/endpoints/{endpoint}", s.configure)
	mux.HandleFunc("GET /control/receipts", s.list)
	mux.HandleFunc("POST /control/reset", s.reset)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { io.WriteString(w, "ok\n") }) //nolint:errcheck
	return mux
}

func (s *Server) configure(w http.ResponseWriter, r *http.Request) {
	var b Behaviour
	if err := json.NewDecoder(r.Body).Decode(&b); err != nil {
		http.Error(w, err.Error(), 400)
		return
	}
	s.mu.Lock()
	id := r.PathValue("endpoint")
	if e := s.endpoints[id]; e != nil {
		e.b = b // keep rate-limit window state across behaviour changes
	} else {
		s.endpoints[id] = &endpoint{b: b}
	}
	s.mu.Unlock()
	w.WriteHeader(204)
}

func (s *Server) reset(w http.ResponseWriter, _ *http.Request) {
	s.mu.Lock()
	s.endpoints = map[string]*endpoint{}
	s.receipts = nil
	s.mu.Unlock()
	w.WriteHeader(204)
}

// list returns receipts, optionally only for endpoints with a given prefix.
func (s *Server) list(w http.ResponseWriter, r *http.Request) {
	prefix := r.URL.Query().Get("prefix")
	s.mu.Lock()
	out := make([]Receipt, 0, len(s.receipts))
	for _, rc := range s.receipts {
		if strings.HasPrefix(rc.Endpoint, prefix) {
			out = append(out, rc)
		}
	}
	s.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(out) //nolint:errcheck
}

func (s *Server) deliver(w http.ResponseWriter, r *http.Request) {
	arrived := time.Now()
	body, _ := io.ReadAll(r.Body)
	id := r.PathValue("endpoint")
	h := r.Header
	rc := Receipt{
		Endpoint: id, DeliveryID: h.Get("X-Delivery-Id"), EventID: h.Get("X-Event-Id"), Tenant: h.Get("X-Tenant-Id"),
		Key: h.Get("X-Partition-Key"), Type: h.Get("X-Event-Type"), Arrived: arrived, Sender: h.Get("User-Agent"),
	}
	rc.Seq, _ = strconv.ParseInt(h.Get("X-Sequence"), 10, 64)
	rc.Attempt, _ = strconv.Atoi(h.Get("X-Attempt"))

	s.mu.Lock()
	e := s.endpoints[id]
	if e == nil {
		e = &endpoint{b: Behaviour{Mode: "healthy"}}
		s.endpoints[id] = e
	}
	b := e.b
	status, delay := s.decide(e, rc, arrived)
	roll := s.rand.Float64()
	s.mu.Unlock()
	if b.Mode == "flapping" && roll < b.FailRate {
		status = 500
	}
	rc.SigVersions, rc.SigMatched, rc.SigValid = verify(b.Secrets, h.Get("X-Signature"), rc.DeliveryID, h.Get("X-Timestamp"), body)

	if delay > 0 {
		select {
		case <-time.After(delay):
		case <-r.Context().Done():
			rc.Aborted = true
		}
	}
	if status == 429 {
		w.Header().Set("Retry-After", strconv.Itoa(b.RetryAfterS))
		rc.RetryAfterS = b.RetryAfterS
	}
	rc.Status = status
	rc.Responded = time.Now()
	s.mu.Lock()
	s.receipts = append(s.receipts, rc)
	s.mu.Unlock()
	if !rc.Aborted {
		w.WriteHeader(status)
	}
}

// decide picks the status and delay for a request; called with the lock held.
func (s *Server) decide(e *endpoint, rc Receipt, now time.Time) (int, time.Duration) {
	b := e.b
	delay := time.Duration(b.DelayMS) * time.Millisecond
	switch b.Mode {
	case "slow":
		if delay == 0 {
			delay = 10 * time.Second
		}
	case "ratelimit":
		if now.Before(e.blocked) {
			return 429, delay
		}
		win := time.Duration(max(b.WindowMS, 1)) * time.Millisecond
		if now.Sub(e.window) >= win {
			e.window, e.used = now, 0
		}
		e.used++
		if e.used > b.Limit {
			e.blocked = now.Add(time.Duration(b.RetryAfterS) * time.Second)
			return 429, delay
		}
	case "failing":
		if (len(b.FailKeys) == 0 || slices.Contains(b.FailKeys, rc.Key)) && (len(b.FailTypes) == 0 || slices.Contains(b.FailTypes, rc.Type)) {
			if b.FailTimes > 0 {
				if e.failed == nil {
					e.failed = map[string]int{}
				}
				if e.failed[rc.DeliveryID] >= b.FailTimes {
					return 200, delay
				}
				e.failed[rc.DeliveryID]++
			}
			if b.FailStatus != 0 {
				return b.FailStatus, delay
			}
			return 500, delay
		}
	}
	return 200, delay
}

// verify checks "X-Signature: v1=hex, v2=hex" over "{delivery_id}.{timestamp}.{body}"
// independently of Headway's own code.
func verify(secrets []string, header, deliveryID, ts string, body []byte) (versions, matched []string, ok bool) {
	versions, matched = []string{}, []string{}
	sigs := map[string][]byte{}
	for _, part := range strings.Split(header, ",") {
		v, sig, found := strings.Cut(strings.TrimSpace(part), "=")
		if !found {
			continue
		}
		raw, err := hex.DecodeString(sig)
		if err != nil {
			continue
		}
		versions = append(versions, v)
		sigs[v] = raw
	}
	for i, secret := range secrets {
		m := hmac.New(sha256.New, []byte(secret))
		m.Write([]byte(deliveryID + "." + ts + "."))
		m.Write(body)
		want := m.Sum(nil)
		for _, got := range sigs {
			if hmac.Equal(got, want) {
				matched = append(matched, "s"+strconv.Itoa(i))
				ok = true
				break
			}
		}
	}
	return versions, matched, ok
}
