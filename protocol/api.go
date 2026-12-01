package protocol

import (
	"regexp"
	"time"
)

// API paths, relative to the server URL.
const (
	PathConnect     = "/v1/connect"     // devices: the websocket (see wire.go)
	PathConnections = "/v1/connections" // secret key
	PathSessions    = "/v1/sessions"    // secret key
	PathWebhooks    = "/v1/webhooks"    // secret key
	PathProject     = "/v1/project"     // secret key: the key's own project
)

// TokenScheme is the Authorization scheme for secret keys:
// "Authorization: Bearer sk_...".
const TokenScheme = "Bearer"

// Key prefixes tell the two kinds of project key apart.
const (
	// SecretKeyPrefix starts a secret key: the platform backend's, never on
	// a device.
	SecretKeyPrefix = "sk_"
	// PublishableKeyPrefix starts a publishable key: public, it only names
	// the project a device connects to. Every session is still authorized
	// by the platform's backend.
	PublishableKeyPrefix = "pk_"
)

// Plan names.
const (
	PlanFree = "free"
	PlanPro  = "pro"
)

// MaxPeerID bounds a peer id; ValidPeerID checks one.
const MaxPeerID = 128

var peerIDRe = regexp.MustCompile(`^[A-Za-z0-9_.:\-]{1,128}$`)

// ValidPeerID reports whether id can name a peer: 1-128 letters, digits,
// '_', '.', ':' or '-'. The platform's backend picks peer ids (its user or
// device ids); litescale only routes by them.
func ValidPeerID(id string) bool { return peerIDRe.MatchString(id) }

// Connection states.
const (
	StateConnecting  = "connecting"  // allowed; the ends are negotiating
	StateEstablished = "established" // data flows
	StateClosed      = "closed"
)

// Connection paths.
const (
	PathDirect  = "direct"
	PathRelayed = "relayed"
)

// Reasons a connection or session ended, or failed.
const (
	ReasonClosed        = "closed"         // an end closed it
	ReasonPeerLeft      = "peer_left"      // an end's session ended
	ReasonTerminated    = "terminated"     // the platform's backend ended it
	ReasonDenied        = "denied"         // the platform's backend refused it
	ReasonTargetOffline = "target_offline" // no session for the peer dialed
	ReasonTimeout       = "timeout"        // not established in time
	ReasonAuthError     = "auth_error"     // the backend did not answer (fail closed)
	ReasonLimit         = "limit"          // a plan or session limit
	ReasonReplaced      = "replaced"       // a new session for the same peer
	ReasonShutdown      = "shutdown"       // the server is restarting
)

// Session is a device connected to litescale, as its peer.
type Session struct {
	ID        string            `json:"id"`
	PeerID    string            `json:"peer_id"`
	Metadata  map[string]string `json:"metadata,omitempty"`
	Platform  string            `json:"platform,omitempty"`
	Client    string            `json:"client,omitempty"`
	Addr      string            `json:"addr,omitempty"`
	Limits    SessionLimits     `json:"limits"`
	Since     time.Time         `json:"since"`
	Conns     int               `json:"connections"`
	ProjectID string            `json:"project_id"`
}

// Connection is one connection between two peers, live or recently closed.
type Connection struct {
	ID        string `json:"id"`
	ProjectID string `json:"project_id"`
	From      string `json:"from"` // the peer that dialed
	To        string `json:"to"`
	State     string `json:"state"`
	// Path is PathDirect or PathRelayed once established.
	Path string `json:"path,omitempty"`
	// BytesSent and BytesReceived are from the dialer's side, as its SDK
	// reports them (the other end reports its own; the larger wins).
	BytesSent     uint64  `json:"bytes_sent"`
	BytesReceived uint64  `json:"bytes_received"`
	Rate          float64 `json:"rate"` // bytes per second, both ways, lately
	RTTMillis     int64   `json:"rtt_ms,omitempty"`
	// RelayBandwidth is the cap on relayed traffic, bytes per second per
	// direction; 0 is the project's limit only.
	RelayBandwidth int64     `json:"relay_bandwidth,omitempty"`
	CreatedAt      time.Time `json:"created_at"`
	EstablishedAt  time.Time `json:"established_at,omitzero"`
	ClosedAt       time.Time `json:"closed_at,omitzero"`
	Reason         string    `json:"reason,omitempty"`
}

type ListConnectionsResponse struct {
	Connections []Connection `json:"connections"`
}

type ListSessionsResponse struct {
	Sessions []Session `json:"sessions"`
}

// WebhookEndpoint receives the project's events, signed with litescale's
// webhook key (see SignatureHeader).
type WebhookEndpoint struct {
	ID        string    `json:"id"`
	URL       string    `json:"url"`
	Events    []string  `json:"events"`
	CreatedAt time.Time `json:"created_at"`
}

type CreateWebhookRequest struct {
	URL string `json:"url"`
	// Events to deliver; empty means every event.
	Events []string `json:"events,omitempty"`
}

type ListWebhooksResponse struct {
	Webhooks []WebhookEndpoint `json:"webhooks"`
}

// ICEServer is a STUN or TURN server, as pipe.ICEServer.
type ICEServer struct {
	URLs       []string `json:"urls"`
	Username   string   `json:"username,omitempty"`
	Credential string   `json:"credential,omitempty"`
}

// Project is a platform using litescale.
type Project struct {
	ID   string `json:"id"`
	Name string `json:"name"`
	Plan string `json:"plan"`
	// PublishableKey names the project to its devices (public).
	PublishableKey string `json:"publishable_key"`
	// AuthURL is where litescale sends authorize.session and
	// authorize.connection, and waits for the answer.
	AuthURL string `json:"auth_url"`
	// AuthTimeoutMs is how long litescale waits for it; no answer is a
	// deny.
	AuthTimeoutMs int64 `json:"auth_timeout_ms"`
	// StatusIntervalMs is how often connection.status is sent for each
	// established connection; 0 sends it only when the path changes.
	StatusIntervalMs int64     `json:"status_interval_ms"`
	CreatedAt        time.Time `json:"created_at"`
}

// Defaults for a new project.
const (
	DefaultAuthTimeout    = 5 * time.Second
	MaxAuthTimeout        = 30 * time.Second
	DefaultStatusInterval = 30 * time.Second
	MinStatusInterval     = 5 * time.Second
)

type CreateProjectRequest struct {
	Name    string `json:"name"`
	Plan    string `json:"plan,omitempty"`
	AuthURL string `json:"auth_url,omitempty"`
}

// UpdateProjectRequest changes a project's settings; a field left out is
// kept. A backend may change its own (PATCH /v1/project).
type UpdateProjectRequest struct {
	AuthURL          *string `json:"auth_url,omitempty"`
	AuthTimeoutMs    *int64  `json:"auth_timeout_ms,omitempty"`
	StatusIntervalMs *int64  `json:"status_interval_ms,omitempty"`
}

type CreateProjectResponse struct {
	Project   Project `json:"project"`
	SecretKey string  `json:"secret_key"`
}

// Error is the body of every non-2xx response.
type Error struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// Error codes.
const (
	CodeBadRequest   = "bad_request"
	CodeUnauthorized = "unauthorized"
	CodeForbidden    = "forbidden"
	CodeNotFound     = "not_found"
	CodeLimit        = "plan_limit"
	CodeInternal     = "internal"
)
