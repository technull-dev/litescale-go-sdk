package litescale

import (
	"context"
	"encoding/json"
	"net"
	"sync"
	"time"

	"ella.to/pipe"

	"litescale.io/sdk/protocol"
)

// Conn is one connection to another peer, allowed by your backend: a
// net.Conn, direct or relayed. Close it when done; to reconnect after it
// closes, Dial again (your backend is asked again).
type Conn struct {
	n        *Node
	id       string
	peer     string
	incoming bool
	payload  string
	ep       *pipe.Endpoint
	sig      *connSignaler
	done     chan struct{}
	once     sync.Once

	mu   sync.Mutex
	pc   *pipe.Conn
	path string
	err  error
}

// newConn sets up one connection's WebRTC endpoint, with the ICE servers
// litescale issued for it alone.
func (n *Node) newConn(id, peer string, incoming bool, payload string, ice []protocol.ICEServer, relay string) (*Conn, error) {
	c := &Conn{n: n, id: id, peer: peer, incoming: incoming, payload: payload, done: make(chan struct{})}
	c.sig = &connSignaler{c: c, in: make(chan pipe.Signal, 128)}
	servers := make([]pipe.ICEServer, 0, len(ice))
	for _, s := range ice {
		servers = append(servers, pipe.ICEServer{URLs: s.URLs, Username: s.Username, Credential: s.Credential})
	}
	policy := pipe.ICETransportPolicyAll
	if relay == protocol.RelayAlways {
		policy = pipe.ICETransportPolicyRelay
	}
	ep, err := pipe.New(n.ctx, pipe.Config{
		ID:                 pipe.PeerID(n.ID()),
		Signaler:           c.sig,
		ICEServers:         servers,
		ICETransportPolicy: policy,
		DialTimeout:        n.cfg.dialTimeout,
		KeepAlive:          pipe.KeepAliveConfig{Interval: 15 * time.Second},
		// Only the other end of this connection, which the backend allowed.
		AllowPeer: func(p pipe.PeerID) bool { return string(p) == peer },
		Logger:    n.log.With("component", "pipe", "conn", id),
	})
	if err != nil {
		return nil, err
	}
	c.ep = ep
	n.mu.Lock()
	n.conns[id] = c
	n.mu.Unlock()
	return c, nil
}

// up is the connection established: tell litescale how.
func (c *Conn) up(pc *pipe.Conn) {
	c.mu.Lock()
	c.pc = pc
	c.path = pathOf(pc.Stats())
	path := c.path
	c.mu.Unlock()
	c.n.send(protocol.Message{Type: protocol.MsgEstablished, Conn: c.id, Path: path})
}

func pathOf(st pipe.ConnStats) string {
	if st.LocalCandidate == pipe.CandidateRelay || st.RemoteCandidate == pipe.CandidateRelay {
		return protocol.PathRelayed
	}
	return protocol.PathDirect
}

// stats is the connection's telemetry, once established.
func (c *Conn) stats() (protocol.ConnStats, bool) {
	c.mu.Lock()
	pc := c.pc
	c.mu.Unlock()
	if pc == nil {
		return protocol.ConnStats{}, false
	}
	st := pc.Stats()
	path := pathOf(st)
	c.mu.Lock()
	c.path = path
	c.mu.Unlock()
	return protocol.ConnStats{
		Conn: c.id, Path: path, BytesSent: st.BytesWritten, BytesReceived: st.BytesRead,
		RTTMillis: st.KeepAliveRTT.Milliseconds(),
	}, true
}

// shut closes the connection once, telling litescale when notify (this end
// closed it).
func (c *Conn) shut(err error, notify bool) {
	c.once.Do(func() {
		c.mu.Lock()
		c.err = err
		pc := c.pc
		c.mu.Unlock()
		c.n.mu.Lock()
		if c.n.conns[c.id] == c {
			delete(c.n.conns, c.id)
		}
		c.n.mu.Unlock()
		if notify && pc != nil {
			// A last report, so the closed event carries the real totals.
			if st, ok := c.stats(); ok {
				c.n.send(protocol.Message{Type: protocol.MsgStats, Stats: []protocol.ConnStats{st}})
			}
		}
		close(c.done)
		if pc != nil {
			pc.Close()
		}
		c.ep.Close()
		if notify {
			c.n.send(protocol.Message{Type: protocol.MsgClose, Conn: c.id})
		}
	})
}

// ID is litescale's id for the connection (conn_...), as in events and
// your backend's AuthorizeConnection.
func (c *Conn) ID() string { return c.id }

// Peer is the other end's peer id.
func (c *Conn) Peer() string { return c.peer }

// Incoming reports whether the other end dialed.
func (c *Conn) Incoming() bool { return c.incoming }

// Payload is what the dialer passed with WithPayload.
func (c *Conn) Payload() string { return c.payload }

// Path is PathDirect or PathRelayed.
func (c *Conn) Path() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.path
}

// Relayed reports whether traffic goes through litescale's relay.
func (c *Conn) Relayed() bool { return c.Path() == protocol.PathRelayed }

// Done is closed when the connection closes, by either end, by litescale
// or by your backend (TerminateConnection).
func (c *Conn) Done() <-chan struct{} { return c.done }

// Err says why the connection closed: nil (Close), ErrTerminated (your
// backend ended it), ErrNotConnected (the session dropped) or another end
// closing it.
func (c *Conn) Err() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.err
}

func (c *Conn) Read(b []byte) (int, error)         { return c.pc.Read(b) }
func (c *Conn) Write(b []byte) (int, error)        { return c.pc.Write(b) }
func (c *Conn) LocalAddr() net.Addr                { return c.pc.LocalAddr() }
func (c *Conn) RemoteAddr() net.Addr               { return c.pc.RemoteAddr() }
func (c *Conn) SetDeadline(t time.Time) error      { return c.pc.SetDeadline(t) }
func (c *Conn) SetReadDeadline(t time.Time) error  { return c.pc.SetReadDeadline(t) }
func (c *Conn) SetWriteDeadline(t time.Time) error { return c.pc.SetWriteDeadline(t) }

// Close closes the connection; the other end is told.
func (c *Conn) Close() error {
	c.shut(nil, true)
	return nil
}

// connSignaler carries one connection's pipe signals over the node's
// websocket. litescale routes them to the other end of that connection
// only.
type connSignaler struct {
	c  *Conn
	in chan pipe.Signal
}

func (s *connSignaler) Open(context.Context, pipe.PeerID) (pipe.SignalConn, error) { return s, nil }

func (s *connSignaler) Send(ctx context.Context, sig pipe.Signal) error {
	b, err := json.Marshal(sig)
	if err != nil {
		return err
	}
	return s.c.n.send(protocol.Message{Type: protocol.MsgSignal, Conn: s.c.id, Signal: b})
}

func (s *connSignaler) Receive(ctx context.Context) (pipe.Signal, error) {
	select {
	case sig := <-s.in:
		return sig, nil
	case <-s.c.done:
		return pipe.Signal{}, net.ErrClosed
	case <-ctx.Done():
		return pipe.Signal{}, ctx.Err()
	}
}

func (s *connSignaler) Close() error { return nil }

// deliver hands a signal from litescale to the endpoint; a flood is
// dropped (pipe retries what matters).
func (s *connSignaler) deliver(sig pipe.Signal) {
	select {
	case s.in <- sig:
	default:
	}
}
