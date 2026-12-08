// Package signing produces and checks delivery signatures.
//
// Each delivery is signed with HMAC-SHA256 over "{delivery_id}.{timestamp}.{body}" with
// every signing key the endpoint currently has, and the results are sent together:
//
//	X-Signature: v1=3f9a…, v2=c41d…
//
// During a key rotation both keys sign, so a partner can verify with either the old or
// the new secret and switch over at its own pace. The delivery id and timestamp are in
// the signed string so a captured request cannot be replayed under another id or later.
package signing

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"strconv"
	"strings"
	"time"
)

// Key is one secret with its version number.
type Key struct {
	Version int
	Secret  []byte
}

// Sign returns the X-Signature header value for a delivery, one "vN=hex" per key.
func Sign(keys []Key, deliveryID string, ts int64, body []byte) string {
	var b strings.Builder
	for i, k := range keys {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString("v")
		b.WriteString(strconv.Itoa(k.Version))
		b.WriteString("=")
		b.WriteString(hex.EncodeToString(mac(k.Secret, deliveryID, ts, body)))
	}
	return b.String()
}

func mac(secret []byte, deliveryID string, ts int64, body []byte) []byte {
	h := hmac.New(sha256.New, secret)
	h.Write([]byte(deliveryID))
	h.Write([]byte("."))
	h.Write([]byte(strconv.FormatInt(ts, 10)))
	h.Write([]byte("."))
	h.Write(body)
	return h.Sum(nil)
}

// Verify is what a partner runs: it accepts the delivery if any signature in the header
// matches the secret (whatever version the partner knows it as) and the timestamp is
// within tolerance of now.
func Verify(secret []byte, header, deliveryID string, ts int64, body []byte, now time.Time, tolerance time.Duration) bool {
	if d := now.Sub(time.Unix(ts, 0)); d > tolerance || d < -tolerance {
		return false
	}
	want := mac(secret, deliveryID, ts, body)
	for _, part := range strings.Split(header, ",") {
		_, sig, ok := strings.Cut(strings.TrimSpace(part), "=")
		if !ok {
			continue
		}
		got, err := hex.DecodeString(sig)
		if err == nil && hmac.Equal(got, want) {
			return true
		}
	}
	return false
}
