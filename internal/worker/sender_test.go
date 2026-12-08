package worker

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jeyaviknan/headway/internal/lanes"
	"github.com/jeyaviknan/headway/internal/signing"
)

var testHead = lanes.Head{LaneID: 1, EndpointID: "ep", TenantID: "acme", PartitionKey: "o42", Seq: 3,
	DeliveryID: 99, EventID: 7, EventType: "order.paid", Payload: []byte(`{"total":12}`), AcceptedAt: t0}

func TestSendSignsAndDescribesTheDelivery(t *testing.T) {
	var got *http.Request
	var gotBody []byte
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r
		gotBody, _ = io.ReadAll(r.Body)
	}))
	defer srv.Close()

	s := newSender("test", true, 5*time.Second, time.Hour)
	keys := []signing.Key{{Version: 1, Secret: []byte("old")}, {Version: 2, Secret: []byte("new")}}
	r := s.send(context.Background(), srv.URL, keys, testHead, 2)
	if r.outcome != lanes.Delivered || r.status != 200 {
		t.Fatalf("result %+v", r)
	}
	for h, want := range map[string]string{"X-Delivery-Id": "99", "X-Event-Id": "7", "X-Event-Type": "order.paid",
		"X-Partition-Key": "o42", "X-Sequence": "3", "X-Attempt": "2", "X-Tenant-Id": "acme"} {
		if v := got.Header.Get(h); v != want {
			t.Errorf("%s = %q, want %q", h, v, want)
		}
	}
	ts, _ := strconv.ParseInt(got.Header.Get("X-Timestamp"), 10, 64)
	sig := got.Header.Get("X-Signature")
	if !strings.HasPrefix(sig, "v1=") || !strings.Contains(sig, ", v2=") {
		t.Fatalf("X-Signature = %q", sig)
	}
	for _, secret := range []string{"old", "new"} {
		if !signing.Verify([]byte(secret), sig, "99", ts, gotBody, time.Now(), time.Minute) {
			t.Errorf("signature does not verify with %q", secret)
		}
	}
	var env envelope
	if err := json.Unmarshal(gotBody, &env); err != nil {
		t.Fatal(err)
	}
	if env.DeliveryID != "99" || env.Sequence != 3 || string(env.Data) != `{"total":12}` || !env.AcceptedAt.Equal(t0) {
		t.Fatalf("envelope %+v", env)
	}
}

func TestSendClassifiesResponses(t *testing.T) {
	cases := []struct {
		status  int
		header  string
		outcome lanes.Outcome
		gate    gateOutcome
		pause   time.Duration
	}{
		{204, "", lanes.Delivered, gateSuccess, 0},
		{500, "", lanes.Failed, gateFailure, 0},
		{503, "", lanes.Failed, gateFailure, 0},
		{408, "", lanes.Failed, gateFailure, 0},
		{400, "", lanes.Failed, gateSuccess, 0},
		{410, "", lanes.Failed, gateSuccess, 0},
		{302, "", lanes.Failed, gateSuccess, 0},
		{429, "30", lanes.Throttled, gateThrottled, 30 * time.Second},
		{429, "", lanes.Throttled, gateThrottled, 5 * time.Second},
		{429, "junk", lanes.Throttled, gateThrottled, 5 * time.Second},
		{429, "999999", lanes.Throttled, gateThrottled, time.Hour},
	}
	for _, c := range cases {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if c.header != "" {
				w.Header().Set("Retry-After", c.header)
			}
			if c.status == 302 {
				w.Header().Set("Location", "http://169.254.169.254/")
			}
			w.WriteHeader(c.status)
			io.WriteString(w, "nope") //nolint:errcheck
		}))
		s := newSender("test", true, 5*time.Second, time.Hour)
		r := s.send(context.Background(), srv.URL, nil, testHead, 1)
		srv.Close()
		if r.outcome != c.outcome || r.gate != c.gate || r.pause != c.pause || r.status != c.status {
			t.Errorf("%d %q: got outcome=%v gate=%v pause=%s status=%d", c.status, c.header, r.outcome, r.gate, r.pause, r.status)
		}
	}
}

func TestRetryAfterHTTPDate(t *testing.T) {
	s := newSender("test", true, 5*time.Second, time.Hour)
	s.now = func() time.Time { return t0 }
	if d := s.retryAfter(t0.Add(42 * time.Second).Format(http.TimeFormat)); d != 42*time.Second {
		t.Fatalf("got %s", d)
	}
	if d := s.retryAfter(t0.Add(-time.Minute).Format(http.TimeFormat)); d != 0 {
		t.Fatalf("past date: got %s", d)
	}
}

func TestSendTimeoutAndConnectionErrorsCountAsFailures(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-time.After(5 * time.Second):
		}
	}))
	defer srv.Close()
	s := newSender("test", true, 5*time.Second, time.Hour)
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if r := s.send(ctx, srv.URL, nil, testHead, 1); r.outcome != lanes.Failed || r.gate != gateFailure || r.err != "timeout" {
		t.Fatalf("timeout: %+v", r)
	}
	if r := s.send(context.Background(), "http://127.0.0.1:1/", nil, testHead, 1); r.outcome != lanes.Failed || r.gate != gateFailure {
		t.Fatalf("refused: %+v", r)
	}
}

func TestPrivateAddressesAreBlockedByDefault(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	defer srv.Close()
	s := newSender("test", false, 5*time.Second, time.Hour)
	r := s.send(context.Background(), srv.URL, nil, testHead, 1)
	if r.outcome != lanes.Failed || !strings.HasPrefix(r.err, "blocked") {
		t.Fatalf("loopback delivery not blocked: %+v", r)
	}
}
