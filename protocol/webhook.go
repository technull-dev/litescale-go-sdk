package protocol

import (
	"crypto/ed25519"
	"encoding/base64"
	"errors"
	"strconv"
	"strings"
	"time"
)

// Event types: what litescale tells the platform's backend, after the
// fact. Events are signed (SignatureHeader), retried until a 2xx answer,
// and may arrive more than once or out of order: Data.Seq orders the
// events of one session or connection.
const (
	EventSessionStarted        = "session.started"
	EventSessionEnded          = "session.ended" // Data.Reason
	EventConnectionEstablished = "connection.established"
	EventConnectionFailed      = "connection.failed" // Data.Reason; never for a deny
	EventConnectionStatus      = "connection.status" // every project StatusInterval, and on a path change
	EventConnectionClosed      = "connection.closed" // Data.Reason
	// EventWebhookKeyRotated tells every endpoint that litescale signs
	// webhooks with a new key (Data.KeyID). It is signed with the previous
	// key, which receivers already have; the SDK fetches the new one when
	// it gets it. It goes to every endpoint, whatever its Events.
	EventWebhookKeyRotated = "webhook_key.rotated"
)

// EventTypes lists the events an endpoint may subscribe to.
var EventTypes = []string{
	EventSessionStarted, EventSessionEnded,
	EventConnectionEstablished, EventConnectionFailed, EventConnectionStatus, EventConnectionClosed,
}

// Event is a webhook body.
type Event struct {
	ID        string    `json:"id"`
	Type      string    `json:"type"`
	ProjectID string    `json:"project_id"`
	CreatedAt time.Time `json:"created_at"`
	Data      EventData `json:"data"`
}

// EventData is the subject of an event: a session (SessionID, PeerID) or a
// connection (ConnID, From, To).
type EventData struct {
	SessionID string            `json:"session_id,omitempty"`
	PeerID    string            `json:"peer_id,omitempty"`
	Metadata  map[string]string `json:"metadata,omitempty"`

	ConnID        string  `json:"conn_id,omitempty"`
	From          string  `json:"from,omitempty"`
	To            string  `json:"to,omitempty"`
	Path          string  `json:"path,omitempty"` // PathDirect, PathRelayed
	BytesSent     uint64  `json:"bytes_sent,omitempty"`
	BytesReceived uint64  `json:"bytes_received,omitempty"`
	Rate          float64 `json:"rate,omitempty"` // bytes per second, both ways
	RTTMillis     int64   `json:"rtt_ms,omitempty"`
	DurationMs    int64   `json:"duration_ms,omitempty"` // connection.closed

	// Reason says why a session ended or a connection failed or closed
	// (Reason* constants).
	Reason string `json:"reason,omitempty"`
	// Seq increases with every event of one session or connection: keep
	// the highest and drop lower ones that arrive late.
	Seq int64 `json:"seq,omitempty"`
	// KeyID is the new signing key, in webhook_key.rotated.
	KeyID string `json:"key_id,omitempty"`
}

// Webhook signatures.
//
// litescale signs every webhook with its Ed25519 key:
//
//	Litescale-Signature: t=<unix seconds>,k=<key id>,ed25519=<base64url signature of "<t>.<body>">
//
// The public keys are at GET /v1/webhook-keys, for anyone: the current one,
// and the ones it replaced until their grace period ends.
const (
	SignatureHeader  = "Litescale-Signature"
	PathWebhookKeys  = "/v1/webhook-keys"
	AlgorithmEd25519 = "ed25519"
)

// DefaultTolerance is how old a signed webhook may be.
const DefaultTolerance = 5 * time.Minute

var (
	ErrNoSignature  = errors.New("litescale: missing webhook signature")
	ErrBadSignature = errors.New("litescale: webhook signature does not match")
	ErrTooOld       = errors.New("litescale: webhook timestamp outside tolerance")
	ErrUnknownKey   = errors.New("litescale: webhook signed with an unknown key")
)

// WebhookKey is one of litescale's webhook signing keys.
type WebhookKey struct {
	ID        string `json:"id"`
	Algorithm string `json:"algorithm"`  // "ed25519"
	PublicKey string `json:"public_key"` // base64url, 32 bytes
	// Active is the key webhooks are signed with now. The others were
	// replaced, and are listed until ExpiresAt so that events signed
	// before the rotation still verify.
	Active    bool      `json:"active"`
	CreatedAt time.Time `json:"created_at"`
	ExpiresAt time.Time `json:"expires_at,omitzero"`
}

// Key decodes PublicKey.
func (k WebhookKey) Key() (ed25519.PublicKey, error) {
	b, err := base64.RawURLEncoding.DecodeString(k.PublicKey)
	if err != nil || len(b) != ed25519.PublicKeySize || k.Algorithm != AlgorithmEd25519 {
		return nil, errors.New("litescale: malformed webhook key " + k.ID)
	}
	return ed25519.PublicKey(b), nil
}

type WebhookKeysResponse struct {
	Keys []WebhookKey `json:"keys"`
}

// EncodeKey is how a public key appears in WebhookKey.PublicKey.
func EncodeKey(pub ed25519.PublicKey) string { return base64.RawURLEncoding.EncodeToString(pub) }

func signedMessage(t int64, body []byte) []byte {
	msg := make([]byte, 0, 21+len(body))
	msg = strconv.AppendInt(msg, t, 10)
	msg = append(msg, '.')
	return append(msg, body...)
}

// Sign returns the SignatureHeader value for body sent at t, signed with
// key keyID.
func Sign(priv ed25519.PrivateKey, keyID string, t time.Time, body []byte) string {
	ts := t.Unix()
	sig := ed25519.Sign(priv, signedMessage(ts, body))
	return "t=" + strconv.FormatInt(ts, 10) + ",k=" + keyID + ",ed25519=" + base64.RawURLEncoding.EncodeToString(sig)
}

// ParseSignature splits a SignatureHeader value.
func ParseSignature(header string) (t int64, keyID string, sig []byte, err error) {
	if header == "" {
		return 0, "", nil, ErrNoSignature
	}
	for part := range strings.SplitSeq(header, ",") {
		k, v, _ := strings.Cut(strings.TrimSpace(part), "=")
		switch k {
		case "t":
			if t, err = strconv.ParseInt(v, 10, 64); err != nil {
				return 0, "", nil, ErrBadSignature
			}
		case "k":
			keyID = v
		case "ed25519":
			if sig, err = base64.RawURLEncoding.DecodeString(v); err != nil {
				return 0, "", nil, ErrBadSignature
			}
		}
	}
	if t == 0 || keyID == "" || len(sig) != ed25519.SignatureSize {
		return 0, "", nil, ErrBadSignature
	}
	return t, keyID, sig, nil
}

// Verify checks a SignatureHeader value against body with the public key
// lookup finds for its key id. It returns ErrUnknownKey when lookup has
// none, so the caller can fetch the keys again and retry.
func Verify(lookup func(keyID string) (ed25519.PublicKey, bool), header string, body []byte, tolerance time.Duration, now time.Time) error {
	t, keyID, sig, err := ParseSignature(header)
	if err != nil {
		return err
	}
	pub, ok := lookup(keyID)
	if !ok {
		return ErrUnknownKey
	}
	if !ed25519.Verify(pub, signedMessage(t, body), sig) {
		return ErrBadSignature
	}
	if tolerance > 0 {
		if d := now.Sub(time.Unix(t, 0)); d > tolerance || d < -tolerance {
			return ErrTooOld
		}
	}
	return nil
}
