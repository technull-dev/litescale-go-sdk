// Package gunsignal carries ella.to/pipe signaling over gundb mailboxes on
// the litescale relay (moved here from jetscale's internal/signal).
//
// To signal peer B, peer A writes one field of B's mailbox:
//
//	soul: ls/sig/<B>   field: <A>:<signal id>   value: {"t":<unix ms>,"s":<pipe.Signal>}
//
// The relay only lets A write fields that start with its own id, only to
// peers it may reach, and only lets B read its mailbox, so a signal's
// sender is authenticated, which pipe requires of a signaling transport.
// B checks the field's sender against the envelope, delivers the signal and
// deletes the field.
package gunsignal

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"ella.to/gundb"
	"ella.to/pipe"

	"litescale.io/sdk/protocol"
)

// DefaultMaxAge drops signals older than this: leftovers never deleted.
const DefaultMaxAge = time.Minute

// Signaler implements pipe.Signaler on a gundb DB connected to the relay.
type Signaler struct {
	DB     *gundb.DB
	MaxAge time.Duration
}

var _ pipe.Signaler = (*Signaler)(nil)

func (s *Signaler) Open(ctx context.Context, local pipe.PeerID) (pipe.SignalConn, error) {
	if !protocol.ValidPeerID(string(local)) {
		return nil, fmt.Errorf("gunsignal: invalid peer id %q", local)
	}
	maxAge := s.MaxAge
	if maxAge <= 0 {
		maxAge = DefaultMaxAge
	}
	c := &conn{
		db:     s.DB,
		local:  local,
		soul:   protocol.SignalSoul(string(local)),
		maxAge: maxAge,
		in:     make(chan pipe.Signal, 256),
		done:   make(chan struct{}),
		seen:   map[string]time.Time{},
	}
	c.off = s.DB.Get(c.soul).Map().On(c.onField)
	return c, nil
}

type conn struct {
	db     *gundb.DB
	local  pipe.PeerID
	soul   string
	maxAge time.Duration
	in     chan pipe.Signal
	done   chan struct{}
	off    func()

	mu     sync.Mutex
	seen   map[string]time.Time
	closed bool
}

// onField runs on the subscription's goroutine for every mailbox field.
func (c *conn) onField(field string, v *string) {
	if v == nil || *v == "" {
		return // deleted
	}
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return
	}
	if _, dup := c.seen[field]; dup {
		c.mu.Unlock()
		return
	}
	now := time.Now()
	c.seen[field] = now
	for f, at := range c.seen {
		if now.Sub(at) > 2*c.maxAge {
			delete(c.seen, f)
		}
	}
	c.mu.Unlock()

	// Consumed or not, the field is done with.
	defer c.db.Get(c.soul).Get(field).Put(context.Background(), nil)

	var env protocol.Envelope
	if err := json.Unmarshal([]byte(*v), &env); err != nil {
		return
	}
	var sig pipe.Signal
	if err := json.Unmarshal(env.S, &sig); err != nil {
		return
	}
	if string(sig.From) != protocol.SenderOf(field) || sig.To != c.local {
		return // the field's (relay-checked) sender must match the envelope
	}
	if time.Since(time.UnixMilli(env.T)) > c.maxAge {
		return
	}
	select {
	case c.in <- sig:
	case <-c.done:
	}
}

func (c *conn) Send(ctx context.Context, msg pipe.Signal) error {
	if msg.From != c.local {
		return fmt.Errorf("gunsignal: cannot send as %q from %q", msg.From, c.local)
	}
	if !protocol.ValidPeerID(string(msg.To)) {
		return fmt.Errorf("gunsignal: invalid destination %q", msg.To)
	}
	select {
	case <-c.done:
		return pipe.ErrClosed
	default:
	}
	s, err := json.Marshal(msg)
	if err != nil {
		return err
	}
	b, err := json.Marshal(protocol.Envelope{T: time.Now().UnixMilli(), S: s})
	if err != nil {
		return err
	}
	ref := c.db.Get(protocol.SignalSoul(string(msg.To))).Get(protocol.SignalField(string(msg.From), msg.ID))
	err = ref.PutAck(ctx, string(b))
	if errors.Is(err, gundb.ErrForbidden) {
		return fmt.Errorf("%w: litescale refused a signal to %s (no shared group)", pipe.ErrPeerUnavailable, msg.To)
	}
	return err
}

func (c *conn) Receive(ctx context.Context) (pipe.Signal, error) {
	select {
	case s := <-c.in:
		return s, nil
	case <-c.done:
		return pipe.Signal{}, pipe.ErrClosed
	case <-ctx.Done():
		return pipe.Signal{}, ctx.Err()
	}
}

func (c *conn) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.closed {
		c.closed = true
		close(c.done)
		c.off()
	}
	return nil
}
