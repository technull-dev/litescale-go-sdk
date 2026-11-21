package protocol

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"strings"
	"time"
)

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

// ParsePeerToken reads a peer token's claims without checking its
// signature: the SDK uses it to learn its own peer id and when to refresh.
// Only the server can verify a token.
func ParsePeerToken(tok string) (*PeerClaims, error) {
	rest, ok := strings.CutPrefix(tok, PeerTokenPrefix)
	if !ok {
		return nil, ErrMalformedToken
	}
	payload, _, ok := strings.Cut(rest, ".")
	if !ok {
		return nil, ErrMalformedToken
	}
	body, err := base64.RawURLEncoding.DecodeString(payload)
	if err != nil {
		return nil, ErrMalformedToken
	}
	var c PeerClaims
	if err := json.Unmarshal(body, &c); err != nil || c.Peer == "" {
		return nil, ErrMalformedToken
	}
	return &c, nil
}

// ErrMalformedToken is a string that is not a peer token.
var ErrMalformedToken = errors.New("litescale: malformed peer token")

// Expiry returns when the token expires.
func (c *PeerClaims) Expiry() time.Time { return time.Unix(c.Exp, 0) }
