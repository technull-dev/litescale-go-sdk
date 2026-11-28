package protocol

import "time"

// API paths, relative to the server URL.
const (
	PathPeers    = "/v1/peers"
	PathGroups   = "/v1/groups"
	PathWebhooks = "/v1/webhooks"
	PathProject  = "/v1/project" // secret key: the key's own project"
	PathICE      = "/v1/ice"     // peer token
	PathLinks    = "/v1/links"   // peer token
	PathGun      = "/gun"        // peer token
)

// Plan names.
const (
	PlanFree = "free"
	PlanPro  = "pro"
)

// Policy decides which peers of a project may signal each other.
type Policy string

const (
	// PolicyGroups: two peers may connect only if they share a group.
	PolicyGroups Policy = "groups"
	// PolicyOpen: any peer of the project may connect to any other.
	PolicyOpen Policy = "open"
)

// Peer is one device or session of a platform.
type Peer struct {
	ID        string            `json:"id"`
	ProjectID string            `json:"project_id"`
	Metadata  map[string]string `json:"metadata"`
	Groups    []string          `json:"groups"`
	// RelayRate caps the peer's relayed speed, bytes per second per relay
	// socket; 0 leaves the project's limit. It never raises that limit.
	RelayRate int64     `json:"relay_rate,omitempty"`
	Online    bool      `json:"online"`
	LastSeen  time.Time `json:"last_seen,omitzero"`
	CreatedAt time.Time `json:"created_at"`
}

type CreatePeerRequest struct {
	Metadata  map[string]string `json:"metadata,omitempty"`
	Groups    []string          `json:"groups,omitempty"`
	RelayRate int64             `json:"relay_rate,omitempty"`
}

// UpdatePeerRequest changes a peer. A field left out is kept.
type UpdatePeerRequest struct {
	// RelayRate: bytes per second per relay socket; 0 removes the cap.
	RelayRate *int64 `json:"relay_rate,omitempty"`
}

type CreateTokenRequest struct {
	TTLSeconds int64 `json:"ttl_seconds,omitempty"`
}

type Token struct {
	Token     string    `json:"token"`
	PeerID    string    `json:"peer_id"`
	ExpiresAt time.Time `json:"expires_at"`
}

type ListPeersResponse struct {
	Peers []Peer `json:"peers"`
	// Next is the cursor for the next page, empty on the last one.
	Next string `json:"next,omitempty"`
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

type ICEResponse struct {
	Servers   []ICEServer `json:"servers"`
	ExpiresAt time.Time   `json:"expires_at"`
}

// Link is one open connection as seen by one of its ends.
type Link struct {
	PeerID string `json:"peer_id"`
	// Label is the application's name for the connection (Conn.SetLabel),
	// at most MaxLabel bytes: which room, network or stream it carries.
	Label           string        `json:"label,omitempty"`
	LocalCandidate  string        `json:"local_candidate"`
	RemoteCandidate string        `json:"remote_candidate"`
	Relayed         bool          `json:"relayed"`
	BytesSent       uint64        `json:"bytes_sent"`
	BytesReceived   uint64        `json:"bytes_received"`
	RTT             time.Duration `json:"rtt"`
	Since           time.Time     `json:"since"`
}

// MaxLabel bounds Link.Label.
const MaxLabel = 128

type LinksReport struct {
	Links []Link `json:"links"`
}

// MaxLinksQuery bounds the peers of one GET /v1/links.
const MaxLinksQuery = 500

// Project is returned by the admin API.
type Project struct {
	ID        string    `json:"id"`
	Name      string    `json:"name"`
	Plan      string    `json:"plan"`
	Policy    Policy    `json:"policy"`
	CreatedAt time.Time `json:"created_at"`
}

type CreateProjectRequest struct {
	Name   string `json:"name"`
	Plan   string `json:"plan,omitempty"`
	Policy Policy `json:"policy,omitempty"`
}

type CreateProjectResponse struct {
	Project   Project `json:"project"`
	SecretKey string  `json:"secret_key"`
}

type UpdateProjectRequest struct {
	Plan   string `json:"plan,omitempty"`
	Policy Policy `json:"policy,omitempty"`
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
