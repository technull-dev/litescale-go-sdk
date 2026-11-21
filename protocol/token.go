package protocol

import "time"

// TokenScheme is the Authorization scheme for both secret keys and peer
// tokens: "Authorization: Bearer <key or token>".
const TokenScheme = "Bearer"

// Prefixes tell the kinds of credential apart.
const (
	SecretKeyPrefix     = "sk_"
	PeerTokenPrefix     = "pt_"
	WebhookSecretPrefix = "whsec_"
)

// MaxTokenTTL bounds a peer token's lifetime.
const (
	DefaultTokenTTL = 24 * time.Hour
	MaxTokenTTL     = 7 * 24 * time.Hour
)

// PeerClaims is what a peer token asserts. The server signs them.
type PeerClaims struct {
	Peer    string `json:"p"`
	Project string `json:"j"`
	Exp     int64  `json:"e"` // unix seconds
	Nonce   string `json:"n"`
}
