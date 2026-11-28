package litescale

// TURN credentials expire (at most with the token that fetched them, and
// never after 24h), and a pipe endpoint takes its ICE servers once. A node
// that runs longer therefore rotates endpoints: before the credentials run
// out it fetches new ones and opens a new endpoint with them. New dials and
// new inbound sessions go to the newest endpoint; an older one keeps serving
// the connections it already has (a direct connection never needs TURN
// again) and is closed when the last of them closes.
//
// Every endpoint signals through one mailbox subscription (signalMux): two
// subscriptions to one mailbox would each consume the other's signals. The
// mux routes a signal by its session: to the endpoint that started or
// accepted that session, and a new session to the newest endpoint.

import (
	"context"
	"sync"

	"ella.to/pipe"
)

// maxSessions bounds the mux's session table. Sessions of the newest
// endpoint are the first forgotten: it gets unknown sessions anyway.
const maxSessions = 4096

type signalMux struct {
	real   pipe.SignalConn
	ctx    context.Context
	cancel context.CancelFunc
	done   chan struct{}

	mu      sync.Mutex
	current *muxConn
	owner   map[string]*muxConn // session id -> endpoint
}

func newSignalMux(ctx context.Context, s pipe.Signaler, local pipe.PeerID) (*signalMux, error) {
	real, err := s.Open(ctx, local)
	if err != nil {
		return nil, err
	}
	m := &signalMux{real: real, done: make(chan struct{}), owner: map[string]*muxConn{}}
	m.ctx, m.cancel = context.WithCancel(context.Background())
	go m.run()
	return m, nil
}

func (m *signalMux) run() {
	defer close(m.done)
	for {
		sig, err := m.real.Receive(m.ctx)
		if err != nil {
			return
		}
		m.mu.Lock()
		c := m.owner[sig.SessionID]
		if c == nil {
			c = m.current
			if c != nil {
				m.remember(sig.SessionID, c)
			}
		}
		m.mu.Unlock()
		if c == nil {
			continue
		}
		select {
		case c.in <- sig:
		case <-c.done:
		case <-m.ctx.Done():
			return
		}
	}
}

// remember records that session belongs to c. m.mu held.
func (m *signalMux) remember(session string, c *muxConn) {
	if len(m.owner) >= maxSessions {
		for id, o := range m.owner {
			if o == m.current {
				delete(m.owner, id)
			}
		}
	}
	m.owner[session] = c
}

// open returns a signaling connection for a new endpoint. It gets new
// sessions once it is made current.
func (m *signalMux) open() *muxConn {
	return &muxConn{m: m, in: make(chan pipe.Signal, 256), done: make(chan struct{})}
}

func (m *signalMux) setCurrent(c *muxConn) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.current = c
}

func (m *signalMux) close() error {
	m.cancel()
	err := m.real.Close()
	<-m.done
	return err
}

// muxConn is one endpoint's view of the mailbox.
type muxConn struct {
	m    *signalMux
	in   chan pipe.Signal
	done chan struct{}
	once sync.Once
}

func (c *muxConn) Send(ctx context.Context, sig pipe.Signal) error {
	select {
	case <-c.done:
		return pipe.ErrClosed
	default:
	}
	c.m.mu.Lock()
	if _, ok := c.m.owner[sig.SessionID]; !ok {
		c.m.remember(sig.SessionID, c)
	}
	c.m.mu.Unlock()
	return c.m.real.Send(ctx, sig)
}

func (c *muxConn) Receive(ctx context.Context) (pipe.Signal, error) {
	select {
	case s := <-c.in:
		return s, nil
	case <-c.done:
		return pipe.Signal{}, pipe.ErrClosed
	case <-ctx.Done():
		return pipe.Signal{}, ctx.Err()
	}
}

func (c *muxConn) Close() error {
	c.once.Do(func() {
		close(c.done)
		c.m.mu.Lock()
		defer c.m.mu.Unlock()
		for id, o := range c.m.owner {
			if o == c {
				delete(c.m.owner, id)
			}
		}
		if c.m.current == c {
			c.m.current = nil
		}
	})
	return nil
}

// fixedSignaler hands a pipe endpoint its muxConn.
type fixedSignaler struct{ c *muxConn }

func (s fixedSignaler) Open(context.Context, pipe.PeerID) (pipe.SignalConn, error) { return s.c, nil }
