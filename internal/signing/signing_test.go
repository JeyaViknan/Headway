package signing

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"testing"
	"time"
)

func TestSignMatchesTheDocumentedScheme(t *testing.T) {
	body := []byte(`{"a":1}`)
	h := hmac.New(sha256.New, []byte("s1"))
	h.Write([]byte("42.1700000000." + string(body)))
	want := "v1=" + hex.EncodeToString(h.Sum(nil))
	if got := Sign([]Key{{1, []byte("s1")}}, "42", 1700000000, body); got != want {
		t.Fatalf("got %s, want %s", got, want)
	}
}

func TestBothKeysSignDuringRotation(t *testing.T) {
	body := []byte(`{}`)
	now := time.Unix(1700000000, 0)
	hdr := Sign([]Key{{1, []byte("old")}, {2, []byte("new")}}, "7", now.Unix(), body)
	if !strings.HasPrefix(hdr, "v1=") || !strings.Contains(hdr, ", v2=") {
		t.Fatalf("header %q", hdr)
	}
	for _, secret := range []string{"old", "new"} {
		if !Verify([]byte(secret), hdr, "7", now.Unix(), body, now, time.Minute) {
			t.Errorf("partner holding %q cannot verify", secret)
		}
	}
	if Verify([]byte("other"), hdr, "7", now.Unix(), body, now, time.Minute) {
		t.Error("unknown secret verified")
	}
	if Verify([]byte("old"), hdr, "8", now.Unix(), body, now, time.Minute) {
		t.Error("signature accepted for another delivery id")
	}
	if Verify([]byte("old"), hdr, "7", now.Unix(), []byte(`{"x":1}`), now, time.Minute) {
		t.Error("signature accepted for another body")
	}
	if Verify([]byte("old"), hdr, "7", now.Unix(), body, now.Add(time.Hour), time.Minute) {
		t.Error("stale timestamp accepted")
	}
}
