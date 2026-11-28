package litescale

import (
	"context"
	"sync"
	"time"

	"litescale.io/sdk/protocol"
)

// TokenSource supplies peer tokens. A device that runs longer than one
// token lives asks its own backend for a fresh one (which calls
// Client.CreateToken); Node calls Token whenever it (re)connects.
type TokenSource interface {
	Token(ctx context.Context) (string, error)
}

// TokenFunc adapts a function to TokenSource.
type TokenFunc func(ctx context.Context) (string, error)

func (f TokenFunc) Token(ctx context.Context) (string, error) { return f(ctx) }

// StaticToken always returns tok.
func StaticToken(tok string) TokenSource {
	return TokenFunc(func(context.Context) (string, error) { return tok, nil })
}

// refreshMargin renews a cached token this long before it expires.
const refreshMargin = 5 * time.Minute

// cachedSource reuses a token until it is close to expiring.
type cachedSource struct {
	src TokenSource
	mu  sync.Mutex
	tok string
	exp time.Time
}

func cache(src TokenSource) *cachedSource { return &cachedSource{src: src} }

func (c *cachedSource) Token(ctx context.Context) (string, error) {
	return c.fresh(ctx, refreshMargin)
}

// fresh returns a token that lives at least minLife more, asking the
// source for a new one when the cached one does not.
func (c *cachedSource) fresh(ctx context.Context, minLife time.Duration) (string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.tok != "" && time.Until(c.exp) > max(minLife, refreshMargin) {
		return c.tok, nil
	}
	tok, err := c.src.Token(ctx)
	if err != nil {
		return "", err
	}
	claims, err := protocol.ParsePeerToken(tok)
	if err != nil {
		return "", err
	}
	c.tok, c.exp = tok, claims.Expiry()
	return tok, nil
}
