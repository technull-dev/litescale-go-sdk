package protocol

import "time"

// Authorization: before anything that needs permission, litescale POSTs an
// AuthorizeRequest to the project's auth URL, signed like every webhook
// (SignatureHeader), and waits up to the project's auth timeout for the
// answer: a 200 with a SessionDecision or a ConnectionDecision. Anything
// else (another status, a body that does not parse, no answer in time) is
// a deny: litescale fails closed.
const (
	TypeAuthorizeSession    = "authorize.session"
	TypeAuthorizeConnection = "authorize.connection"
)

// MaxPayload bounds Dial's payload, which is passed to the backend as is.
const MaxPayload = 4 << 10

// AuthorizeRequest is the body of an authorization call.
type AuthorizeRequest struct {
	ID        string    `json:"id"`
	Type      string    `json:"type"`
	ProjectID string    `json:"project_id"`
	CreatedAt time.Time `json:"created_at"`
	// Exactly one of these is set, per Type.
	Session    *SessionRequest    `json:"session,omitempty"`
	Connection *ConnectionRequest `json:"connection,omitempty"`
}

// SessionRequest asks: who is the device presenting this credential, and
// may it connect?
type SessionRequest struct {
	// Credential is what the device was given by the platform's app (its
	// JWT, session token...), passed on untouched. litescale never reads it.
	Credential string `json:"credential"`
	Platform   string `json:"platform,omitempty"` // "ios", "android", "linux", ...
	Client     string `json:"client,omitempty"`   // "litescale-go/0.2.0 (ios; arm64)"
	Addr       string `json:"addr,omitempty"`     // the device's IP
}

// SessionDecision answers a SessionRequest.
type SessionDecision struct {
	Allow bool `json:"allow"`
	// PeerID names the device for every later call and event: the
	// platform's user or device id (see ValidPeerID). Required to allow.
	// A new session for a peer that has one replaces the old one.
	PeerID string `json:"peer_id,omitempty"`
	// Metadata is passed back in this peer's connection requests and
	// events (at most 32 keys).
	Metadata map[string]string `json:"metadata,omitempty"`
	Limits   SessionLimits     `json:"limits,omitzero"`
	// Reason is told to the device when denied.
	Reason string `json:"reason,omitempty"`
}

// SessionLimits apply to every connection of a session. Zero values are
// "no limit beyond the project's plan".
type SessionLimits struct {
	// MaxConnections caps the connections the session has open at once,
	// dialed and accepted together.
	MaxConnections int `json:"max_connections,omitempty"`
	// RelayBandwidth caps relayed traffic, bytes per second per direction
	// per connection. Direct connections are never limited.
	RelayBandwidth int64 `json:"relay_bandwidth,omitempty"`
	// Relay: RelayAllow (default), RelayNever (direct only: fails when the
	// network needs a relay) or RelayAlways (hide the peers' addresses
	// from each other).
	Relay string `json:"relay,omitempty"`
}

// Relay policies.
const (
	RelayAllow  = ""
	RelayNever  = "never"
	RelayAlways = "always"
)

// ConnectionRequest asks: may From connect to To, now?
type ConnectionRequest struct {
	ConnID       string            `json:"conn_id"`
	From         string            `json:"from"`
	To           string            `json:"to"`
	FromMetadata map[string]string `json:"from_metadata,omitempty"`
	ToMetadata   map[string]string `json:"to_metadata,omitempty"`
	// Payload is what the dialer passed to Dial (at most MaxPayload bytes),
	// for the backend's own use: a room, a reason, a request id.
	Payload string `json:"payload,omitempty"`
}

// ConnectionDecision answers a ConnectionRequest. One allow covers both
// ends: the target is told and accepts.
type ConnectionDecision struct {
	Allow  bool   `json:"allow"`
	Reason string `json:"reason,omitempty"`
	// RelayBandwidth and Relay tighten both sessions' limits for this one
	// connection; they never loosen them.
	RelayBandwidth int64  `json:"relay_bandwidth,omitempty"`
	Relay          string `json:"relay,omitempty"`
}

// TighterRelay returns the stricter of two relay policies. RelayNever and
// RelayAlways conflict: the connection could never be made, so the result
// is RelayNever and it fails as soon as a relay would be needed.
func TighterRelay(a, b string) string {
	switch {
	case a == RelayNever || b == RelayNever:
		return RelayNever
	case a == RelayAlways || b == RelayAlways:
		return RelayAlways
	}
	return RelayAllow
}

// TighterRate returns the stricter of two rate caps, where 0 is none.
func TighterRate(a, b int64) int64 {
	switch {
	case a <= 0:
		return max(b, 0)
	case b <= 0:
		return a
	}
	return min(a, b)
}
