package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/jeyaviknan/headway/internal/lanes"
	"github.com/jeyaviknan/headway/internal/signing"
)

// envelope is the JSON body every partner receives. It is the same for every attempt of a
// delivery (the attempt number is only in a header), so partners can hash or store it.
type envelope struct {
	DeliveryID   string          `json:"delivery_id"`
	EventID      string          `json:"event_id"`
	TenantID     string          `json:"tenant_id"`
	Type         string          `json:"type"`
	PartitionKey string          `json:"partition_key"`
	Sequence     int64           `json:"sequence"`
	AcceptedAt   time.Time       `json:"accepted_at"`
	Data         json.RawMessage `json:"data"`
}

// sendResult is what one attempt produced.
type sendResult struct {
	outcome lanes.Outcome
	gate    gateOutcome
	status  int
	err     string
	pause   time.Duration // for 429
	started time.Time
	elapsed time.Duration
}

type sender struct {
	client       *http.Client
	userAgent    string
	defaultPause time.Duration
	maxPause     time.Duration
	now          func() time.Time
}

// errBlockedAddress is returned when an endpoint resolves to an address deliveries may not
// reach (loopback, private, link-local, ...). It stops tenants from using Headway to probe
// the internal network.
var errBlockedAddress = errors.New("destination address is not allowed")

func newSender(version string, allowPrivate bool, defaultPause, maxPause time.Duration) *sender {
	dialer := &net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second}
	if !allowPrivate {
		dialer.Control = func(_, address string, _ syscall.RawConn) error {
			host, _, err := net.SplitHostPort(address)
			if err != nil {
				return err
			}
			ip := net.ParseIP(host)
			if ip == nil || ip.IsLoopback() || ip.IsPrivate() || ip.IsLinkLocalUnicast() || ip.IsLinkLocalMulticast() ||
				ip.IsUnspecified() || ip.IsMulticast() || ip.IsInterfaceLocalMulticast() {
				return fmt.Errorf("%w: %s", errBlockedAddress, host)
			}
			return nil
		}
	}
	transport := &http.Transport{
		DialContext:           dialer.DialContext,
		MaxIdleConns:          1024,
		MaxIdleConnsPerHost:   64,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   5 * time.Second,
		ExpectContinueTimeout: time.Second,
		ForceAttemptHTTP2:     true,
	}
	return &sender{
		client: &http.Client{
			Transport: transport,
			// A redirect could point anywhere; partners must give the final URL.
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
		userAgent:    "Headway/" + version,
		defaultPause: defaultPause,
		maxPause:     maxPause,
		now:          time.Now,
	}
}

// body builds the delivery body.
func body(h lanes.Head) []byte {
	b, err := json.Marshal(envelope{
		DeliveryID:   strconv.FormatInt(h.DeliveryID, 10),
		EventID:      strconv.FormatInt(h.EventID, 10),
		TenantID:     h.TenantID,
		Type:         h.EventType,
		PartitionKey: h.PartitionKey,
		Sequence:     h.Seq,
		AcceptedAt:   h.AcceptedAt.UTC(),
		Data:         h.Payload,
	})
	if err != nil {
		panic(err) // the payload was validated as JSON at accept time
	}
	return b
}

// send makes one delivery attempt. ctx carries the per-attempt timeout.
func (s *sender) send(ctx context.Context, url string, keys []signing.Key, h lanes.Head, attempt int) sendResult {
	payload := body(h)
	start := s.now()
	ts := start.Unix()
	id := strconv.FormatInt(h.DeliveryID, 10)

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(payload))
	if err != nil {
		return sendResult{outcome: lanes.Failed, gate: gateSuccess, err: "bad endpoint url: " + err.Error(), started: start}
	}
	hd := req.Header
	hd.Set("Content-Type", "application/json")
	hd.Set("User-Agent", s.userAgent)
	hd.Set("X-Delivery-Id", id)
	hd.Set("X-Event-Id", strconv.FormatInt(h.EventID, 10))
	hd.Set("X-Event-Type", h.EventType)
	hd.Set("X-Tenant-Id", h.TenantID)
	hd.Set("X-Partition-Key", h.PartitionKey)
	hd.Set("X-Sequence", strconv.FormatInt(h.Seq, 10))
	hd.Set("X-Attempt", strconv.Itoa(attempt))
	hd.Set("X-Timestamp", strconv.FormatInt(ts, 10))
	hd.Set("X-Signature", signing.Sign(keys, id, ts, payload))

	resp, err := s.client.Do(req)
	r := sendResult{started: start}
	if err != nil {
		r.elapsed = s.now().Sub(start)
		r.outcome, r.gate = lanes.Failed, gateFailure
		switch {
		case errors.Is(err, context.DeadlineExceeded):
			r.err = "timeout"
		case errors.Is(err, errBlockedAddress):
			r.err = "blocked: " + errBlockedAddress.Error()
			r.gate = gateSuccess // a configuration problem, not an outage
		default:
			r.err = shorten(err.Error())
		}
		return r
	}
	snippet, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
	io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10)) //nolint:errcheck // drain so the connection is reused
	resp.Body.Close()
	r.elapsed = s.now().Sub(start)
	r.status = resp.StatusCode
	switch c := resp.StatusCode; {
	case c >= 200 && c < 300:
		r.outcome, r.gate = lanes.Delivered, gateSuccess
	case c == http.StatusTooManyRequests:
		r.outcome, r.gate = lanes.Throttled, gateThrottled
		r.pause = s.retryAfter(resp.Header.Get("Retry-After"))
		r.err = "HTTP 429"
	case c >= 500 || c == http.StatusRequestTimeout:
		r.outcome, r.gate = lanes.Failed, gateFailure
		r.err = httpError(c, snippet)
	default:
		// Other 4xx (and stray 1xx/3xx): the endpoint is up but refused this delivery.
		// It counts as an attempt, so a poison event ends in the DLQ, but not toward the
		// breaker, which is about the endpoint being down.
		r.outcome, r.gate = lanes.Failed, gateSuccess
		r.err = httpError(c, snippet)
	}
	return r
}

// retryAfter parses Retry-After as seconds or an HTTP date, capped at maxPause.
func (s *sender) retryAfter(v string) time.Duration {
	v = strings.TrimSpace(v)
	d := s.defaultPause
	if secs, err := strconv.ParseFloat(v, 64); err == nil && secs >= 0 {
		d = time.Duration(secs * float64(time.Second))
	} else if t, err := http.ParseTime(v); err == nil {
		d = max(t.Sub(s.now()), 0)
	}
	return min(d, s.maxPause)
}

func httpError(code int, snippet []byte) string {
	msg := "HTTP " + strconv.Itoa(code)
	if s := strings.TrimSpace(string(snippet)); s != "" {
		msg += ": " + shorten(s)
	}
	return msg
}

func shorten(s string) string {
	if len(s) > 200 {
		return s[:200] + "…"
	}
	return s
}
