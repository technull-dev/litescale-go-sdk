package protocol

import (
	"errors"
	"testing"
	"time"
)

func TestSignVerify(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	body := []byte(`{"id":"evt_1"}`)
	h := Sign("whsec_x", now, body)

	if err := Verify("whsec_x", h, body, DefaultTolerance, now.Add(time.Minute)); err != nil {
		t.Fatalf("verify: %v", err)
	}
	if err := Verify("whsec_y", h, body, DefaultTolerance, now); !errors.Is(err, ErrBadSignature) {
		t.Fatalf("wrong secret: got %v", err)
	}
	if err := Verify("whsec_x", h, []byte(`{}`), DefaultTolerance, now); !errors.Is(err, ErrBadSignature) {
		t.Fatalf("tampered body: got %v", err)
	}
	if err := Verify("whsec_x", h, body, DefaultTolerance, now.Add(time.Hour)); !errors.Is(err, ErrTooOld) {
		t.Fatalf("old: got %v", err)
	}
	if err := Verify("whsec_x", "", body, 0, now); !errors.Is(err, ErrNoSignature) {
		t.Fatalf("missing: got %v", err)
	}
}

func TestSignalField(t *testing.T) {
	f := SignalField("peer_a", "123")
	if SenderOf(f) != "peer_a" {
		t.Fatalf("sender of %q", f)
	}
	if ValidPeerID("a:b") || ValidPeerID("a/b") || ValidPeerID("") || !ValidPeerID("peer_x") {
		t.Fatal("ValidPeerID")
	}
}
