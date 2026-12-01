package protocol

import (
	"crypto/ed25519"
	"errors"
	"strings"
	"testing"
	"time"
)

func TestSignVerify(t *testing.T) {
	pub, priv, _ := ed25519.GenerateKey(nil)
	otherPub, otherPriv, _ := ed25519.GenerateKey(nil)
	keys := map[string]ed25519.PublicKey{"whk_1": pub}
	lookup := func(id string) (ed25519.PublicKey, bool) { k, ok := keys[id]; return k, ok }
	now := time.Unix(1_800_000_000, 0)
	body := []byte(`{"id":"evt_1"}`)
	h := Sign(priv, "whk_1", now, body)

	if err := Verify(lookup, h, body, DefaultTolerance, now.Add(time.Minute)); err != nil {
		t.Fatalf("verify: %v", err)
	}
	// Someone else's key under litescale's key id.
	if err := Verify(lookup, Sign(otherPriv, "whk_1", now, body), body, DefaultTolerance, now); !errors.Is(err, ErrBadSignature) {
		t.Fatalf("forged: got %v", err)
	}
	if err := Verify(lookup, Sign(otherPriv, "whk_2", now, body), body, DefaultTolerance, now); !errors.Is(err, ErrUnknownKey) {
		t.Fatalf("unknown key: got %v", err)
	}
	if err := Verify(lookup, h, []byte(`{}`), DefaultTolerance, now); !errors.Is(err, ErrBadSignature) {
		t.Fatalf("tampered body: got %v", err)
	}
	// The timestamp is signed too.
	if err := Verify(lookup, strings.Replace(h, "t=1800000000", "t=1800000001", 1), body, DefaultTolerance, now); !errors.Is(err, ErrBadSignature) {
		t.Fatalf("tampered timestamp: got %v", err)
	}
	if err := Verify(lookup, h, body, DefaultTolerance, now.Add(time.Hour)); !errors.Is(err, ErrTooOld) {
		t.Fatalf("old: got %v", err)
	}
	if err := Verify(lookup, "", body, 0, now); !errors.Is(err, ErrNoSignature) {
		t.Fatalf("missing: got %v", err)
	}
	if err := Verify(lookup, "t=1,k=whk_1,ed25519=x", body, 0, now); !errors.Is(err, ErrBadSignature) {
		t.Fatalf("malformed: got %v", err)
	}
	k := WebhookKey{ID: "whk_2", Algorithm: AlgorithmEd25519, PublicKey: EncodeKey(otherPub)}
	if got, err := k.Key(); err != nil || !got.Equal(otherPub) {
		t.Fatalf("key round trip: %v", err)
	}
}

func TestTighter(t *testing.T) {
	if TighterRate(0, 5) != 5 || TighterRate(7, 0) != 7 || TighterRate(7, 5) != 5 || TighterRate(0, 0) != 0 {
		t.Fatal("TighterRate")
	}
	if TighterRelay(RelayAllow, RelayAlways) != RelayAlways || TighterRelay(RelayAlways, RelayNever) != RelayNever || TighterRelay("", "") != RelayAllow {
		t.Fatal("TighterRelay")
	}
}

func TestValidPeerID(t *testing.T) {
	if ValidPeerID("a/b") || ValidPeerID("a b") || ValidPeerID("") || !ValidPeerID("user:42") || !ValidPeerID("peer_x") {
		t.Fatal("ValidPeerID")
	}
}
