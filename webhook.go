package litescale

import (
	"context"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync"
	"time"

	"litescale.io/sdk/protocol"
)

// Webhook errors.
var (
	ErrNoSignature  = protocol.ErrNoSignature
	ErrBadSignature = protocol.ErrBadSignature
	ErrTooOld       = protocol.ErrTooOld
	// ErrUnknownKey: signed with a key litescale does not publish, even
	// after fetching its keys again.
	ErrUnknownKey = protocol.ErrUnknownKey
	// ErrWrongProject: a genuine litescale event, but another project's,
	// sent here by someone who received it.
	ErrWrongProject = errors.New("litescale: webhook is for another project")
)

// keyRefetch is the least time between two fetches of the keys caused by
// an unknown key id, so forged requests cannot make the SDK hammer
// litescale.
const keyRefetch = 30 * time.Second

// webhookKeys caches litescale's webhook public keys and this client's
// project id.
type webhookKeys struct {
	mu      sync.Mutex
	keys    map[string]ed25519.PublicKey
	project string
	loaded  time.Time // zero until the first successful load
	tried   time.Time // the last fetch, successful or not
}

// LoadWebhookKeys fetches litescale's webhook public keys and this key's
// project, and caches them. Call it when the backend starts; ParseWebhook
// otherwise does it on the first webhook. The cache refreshes by itself
// when litescale rotates its key.
func (c *Client) LoadWebhookKeys(ctx context.Context) error {
	c.hooks.mu.Lock()
	defer c.hooks.mu.Unlock()
	return c.loadKeysLocked(ctx)
}

func (c *Client) loadKeysLocked(ctx context.Context) error {
	c.hooks.tried = time.Now()
	var res protocol.WebhookKeysResponse
	if err := doJSON(ctx, c.http, http.MethodGet, c.baseURL+protocol.PathWebhookKeys, "", nil, &res); err != nil {
		return fmt.Errorf("litescale: fetch webhook keys: %w", err)
	}
	keys := make(map[string]ed25519.PublicKey, len(res.Keys))
	for _, k := range res.Keys {
		pub, err := k.Key()
		if err != nil {
			return err
		}
		keys[k.ID] = pub
	}
	if c.hooks.project == "" {
		var p protocol.Project
		if err := c.do(ctx, http.MethodGet, protocol.PathProject, nil, &p); err != nil {
			return fmt.Errorf("litescale: fetch project: %w", err)
		}
		c.hooks.project = p.ID
	}
	c.hooks.keys, c.hooks.loaded = keys, time.Now()
	return nil
}

func (c *Client) lookupKey(id string) (ed25519.PublicKey, bool) {
	c.hooks.mu.Lock()
	defer c.hooks.mu.Unlock()
	k, ok := c.hooks.keys[id]
	return k, ok
}

// ParseWebhook reads an event request, checks that litescale signed it
// (with the public keys it fetches and caches itself) and that it is for
// this client's project, and returns the event. Answer 2xx quickly once it
// returns nil error; litescale retries anything else. Handler does this
// for you.
//
// The same event may arrive more than once, and events may arrive out of
// order: dedupe by ID, and keep the highest Data.Seq per session or
// connection. A webhook_key.rotated event needs nothing from you: the SDK
// has already fetched the new key.
func (c *Client) ParseWebhook(r *http.Request) (*Event, error) {
	body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if err != nil {
		return nil, err
	}
	return c.VerifyWebhook(r.Context(), body, r.Header.Get(protocol.SignatureHeader))
}

// VerifyWebhook is ParseWebhook for a body already read; signature is the
// Litescale-Signature header.
func (c *Client) VerifyWebhook(ctx context.Context, body []byte, signature string) (*Event, error) {
	if err := c.verify(ctx, body, signature); err != nil {
		return nil, err
	}
	var ev Event
	if err := json.Unmarshal(body, &ev); err != nil {
		return nil, err
	}
	if err := c.checkProject(ev.ProjectID); err != nil {
		return nil, err
	}
	if ev.Type == protocol.EventWebhookKeyRotated {
		// Signed with the key it replaces, so it is genuine: fetch the new
		// one now. If that fails, the first event signed with it will.
		c.refetch(ctx, true)
	}
	return &ev, nil
}

// verify checks a signed body from litescale: its signature, with the
// keys fetched (and refetched once for a key it does not know yet).
func (c *Client) verify(ctx context.Context, body []byte, signature string) error {
	c.hooks.mu.Lock()
	if c.hooks.loaded.IsZero() {
		if err := c.loadKeysLocked(ctx); err != nil {
			c.hooks.mu.Unlock()
			return err
		}
	}
	c.hooks.mu.Unlock()

	err := protocol.Verify(c.lookupKey, signature, body, protocol.DefaultTolerance, time.Now())
	if errors.Is(err, protocol.ErrUnknownKey) && c.refetch(ctx, false) {
		// A key newer than the cache (a rotation notice that never came).
		err = protocol.Verify(c.lookupKey, signature, body, protocol.DefaultTolerance, time.Now())
	}
	return err
}

// checkProject refuses a genuine litescale request for another project:
// every project's are signed with the same key.
func (c *Client) checkProject(id string) error {
	c.hooks.mu.Lock()
	project := c.hooks.project
	c.hooks.mu.Unlock()
	if id != project {
		return fmt.Errorf("%w: %s", ErrWrongProject, id)
	}
	return nil
}

// refetch loads the keys again and reports whether it did. Unless force
// (a genuine rotation notice), at most once per keyRefetch.
func (c *Client) refetch(ctx context.Context, force bool) bool {
	c.hooks.mu.Lock()
	defer c.hooks.mu.Unlock()
	if !force && time.Since(c.hooks.tried) < keyRefetch {
		return false
	}
	return c.loadKeysLocked(ctx) == nil
}
