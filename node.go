package litescale

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"ella.to/gundb"
	"ella.to/gundb/transport"
	"ella.to/gundb/transport/ws"
	"ella.to/pipe"

	"litescale.io/sdk/internal/gunsignal"
	"litescale.io/sdk/protocol"
)

// ErrPeerOffline is returned by Dial when litescale knows the peer is not
// connected.
var ErrPeerOffline = errors.New("litescale: peer is offline")

// Presence is a peer's connection state as litescale sees it.
type Presence struct {
	PeerID string
	Online bool
	At     time.Time
}

type nodeConfig struct {
	baseURL     string
	src         TokenSource
	http        *http.Client
	log         *slog.Logger
	relayOnly   bool
	allowPeer   func(peerID string) bool
	dialTimeout time.Duration
	reportEvery time.Duration
	connectWait time.Duration
	platform    string
	refresh     time.Duration // 0: at 3/4 of the credentials' life
}

// NodeOption configures Connect.
type NodeOption func(*nodeConfig)

// WithToken connects with one peer token.
func WithToken(tok string) NodeOption { return WithTokenSource(StaticToken(tok)) }

// WithTokenSource connects with tokens from src, asked again before the
// current one expires and on every reconnect.
func WithTokenSource(src TokenSource) NodeOption { return func(c *nodeConfig) { c.src = src } }

// WithServer points the node at another litescale server.
func WithServer(baseURL string) NodeOption {
	return func(c *nodeConfig) { c.baseURL = strings.TrimRight(baseURL, "/") }
}

func WithNodeHTTPClient(h *http.Client) NodeOption { return func(c *nodeConfig) { c.http = h } }

func WithLogger(l *slog.Logger) NodeOption { return func(c *nodeConfig) { c.log = l } }

// WithRelayOnly sends all traffic through the TURN relay (for testing, or
// to hide peers' addresses from each other).
func WithRelayOnly() NodeOption { return func(c *nodeConfig) { c.relayOnly = true } }

// WithAllowPeer refuses inbound connections from peers allow rejects, on
// top of litescale's group rules.
func WithAllowPeer(allow func(peerID string) bool) NodeOption {
	return func(c *nodeConfig) { c.allowPeer = allow }
}

// WithPlatform overrides the platform reported to litescale, which
// defaults to runtime.GOOS ("ios", "android", "darwin", "linux", ...).
// Operators see it on their dashboard; it changes nothing else.
func WithPlatform(name string) NodeOption { return func(c *nodeConfig) { c.platform = name } }

// WithCredentialRefresh rotates the node's TURN credentials every d
// instead of when three quarters of their life is used up. Rotation keeps
// open connections; tests use it to exercise rotation quickly.
func WithCredentialRefresh(d time.Duration) NodeOption {
	return func(c *nodeConfig) { c.refresh = d }
}

// WithDialTimeout bounds one Dial, signaling included (default 30s).
func WithDialTimeout(d time.Duration) NodeOption { return func(c *nodeConfig) { c.dialTimeout = d } }

// Node is a device's connection to litescale: it dials and accepts
// net.Conns to other peers, and watches their presence. It is safe for
// concurrent use.
type Node struct {
	cfg nodeConfig
	id  string
	src *cachedSource
	db  *gundb.DB
	mux *signalMux
	log *slog.Logger

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
	kick   chan struct{}

	mu      sync.Mutex
	ep      *endpoint              // the newest: new dials and sessions
	old     map[*endpoint]struct{} // rotated out, closed with their last connection
	ln      *nodeListener          // nil until Listen
	conns   map[*Conn]struct{}
	rotated int
}

// endpoint is one pipe endpoint and the TURN credentials it was made with.
type endpoint struct {
	ep    *pipe.Endpoint
	sig   *muxConn
	ln    *pipe.Listener // while it takes inbound sessions
	exp   time.Time      // when its TURN credentials expire
	users int            // open connections and dials in flight; n.mu
	// draining: rotated out longer than a negotiation can take, so no
	// session is half-open on it any more; n.mu.
	draining bool
	closed   bool // n.mu
}

// Connect fetches this peer's ICE servers, connects to litescale's relay
// and returns once it is connected (or ctx is done).
func Connect(ctx context.Context, opts ...NodeOption) (*Node, error) {
	cfg := nodeConfig{
		baseURL:     DefaultBaseURL,
		http:        http.DefaultClient,
		dialTimeout: 30 * time.Second,
		reportEvery: 15 * time.Second,
		platform:    runtime.GOOS,
	}
	for _, o := range opts {
		o(&cfg)
	}
	if cfg.src == nil {
		return nil, errors.New("litescale: Connect needs WithToken or WithTokenSource")
	}
	if cfg.log == nil {
		cfg.log = slog.New(slog.DiscardHandler)
	}
	n := &Node{cfg: cfg, src: cache(cfg.src), log: cfg.log, kick: make(chan struct{}, 1), conns: map[*Conn]struct{}{}, old: map[*endpoint]struct{}{}}

	tok, err := n.src.Token(ctx)
	if err != nil {
		return nil, fmt.Errorf("litescale: token: %w", err)
	}
	claims, err := protocol.ParsePeerToken(tok)
	if err != nil {
		return nil, err
	}
	n.id = claims.Peer

	ice, err := n.fetchICE(ctx, tok)
	if err != nil {
		return nil, err
	}

	connected := make(chan struct{})
	var once sync.Once
	n.db = gundb.New(gundb.Options{
		Peers:  []string{cfg.baseURL + protocol.PathGun},
		Dialer: &tokenDialer{src: n.src, client: cfg.clientInfo(), onDial: func() { once.Do(func() { close(connected) }) }},
		Logger: cfg.log.With("component", "gundb"),
	})
	select {
	case <-connected:
	case <-ctx.Done():
		n.db.Close()
		return nil, fmt.Errorf("litescale: connecting to relay: %w", ctx.Err())
	}

	n.mux, err = newSignalMux(ctx, &gunsignal.Signaler{DB: n.db}, pipe.PeerID(n.id))
	if err != nil {
		n.db.Close()
		return nil, fmt.Errorf("litescale: %w", err)
	}
	n.ep, err = n.newEndpoint(ctx, ice)
	if err != nil {
		n.mux.close()
		n.db.Close()
		return nil, fmt.Errorf("litescale: %w", err)
	}
	n.mux.setCurrent(n.ep.sig)

	n.ctx, n.cancel = context.WithCancel(context.Background())
	n.wg.Add(1)
	go n.reportLoop()
	if hasTURN(ice.Servers) {
		n.wg.Add(1)
		go n.rotateLoop(time.Now(), ice.ExpiresAt)
	}
	return n, nil
}

func (n *Node) fetchICE(ctx context.Context, tok string) (protocol.ICEResponse, error) {
	var ice protocol.ICEResponse
	err := doJSON(ctx, n.cfg.http, http.MethodGet, n.cfg.baseURL+protocol.PathICE, tok, nil, &ice)
	return ice, err
}

func hasTURN(servers []protocol.ICEServer) bool {
	for _, s := range servers {
		for _, u := range s.URLs {
			if strings.HasPrefix(u, "turn:") || strings.HasPrefix(u, "turns:") {
				return true
			}
		}
	}
	return false
}

// newEndpoint opens a pipe endpoint with ice's servers on its own view of
// the mailbox. It takes new sessions once the mux makes it current.
func (n *Node) newEndpoint(ctx context.Context, ice protocol.ICEResponse) (*endpoint, error) {
	servers := make([]pipe.ICEServer, 0, len(ice.Servers))
	for _, s := range ice.Servers {
		servers = append(servers, pipe.ICEServer{URLs: s.URLs, Username: s.Username, Credential: s.Credential})
	}
	policy := pipe.ICETransportPolicyAll
	if n.cfg.relayOnly {
		policy = pipe.ICETransportPolicyRelay
	}
	allow := n.cfg.allowPeer
	sig := n.mux.open()
	ep, err := pipe.New(ctx, pipe.Config{
		ID:                 pipe.PeerID(n.id),
		Signaler:           fixedSignaler{sig},
		ICEServers:         servers,
		ICETransportPolicy: policy,
		DialTimeout:        n.cfg.dialTimeout,
		KeepAlive:          pipe.KeepAliveConfig{Interval: 15 * time.Second},
		AllowPeer: func(p pipe.PeerID) bool {
			return allow == nil || allow(string(p))
		},
		Logger: n.log.With("component", "pipe"),
	})
	if err != nil {
		sig.Close()
		return nil, err
	}
	return &endpoint{ep: ep, sig: sig, exp: ice.ExpiresAt}, nil
}

// rotateLoop replaces the endpoint before its TURN credentials expire.
func (n *Node) rotateLoop(issued, exp time.Time) {
	defer n.wg.Done()
	for {
		at := issued.Add(exp.Sub(issued) * 3 / 4)
		if n.cfg.refresh > 0 {
			at = issued.Add(n.cfg.refresh)
		} else if soonest := time.Now().Add(time.Minute); at.Before(soonest) {
			at = soonest
		}
		select {
		case <-n.ctx.Done():
			return
		case <-time.After(time.Until(at)):
		}
		next, err := n.rotate(exp.Sub(issued) / 2)
		if err != nil {
			if n.ctx.Err() != nil {
				return
			}
			n.log.Warn("litescale: renew TURN credentials; retrying", "error", err)
			select {
			case <-n.ctx.Done():
				return
			case <-time.After(30 * time.Second):
			}
			continue
		}
		if n.cfg.refresh == 0 && !next.After(exp.Add(time.Minute)) {
			// The token source keeps returning the same token: new
			// credentials cannot outlive it, so rotating gains nothing.
			n.log.Warn("litescale: TURN credentials cannot be renewed past the token's expiry; use a TokenSource that mints fresh tokens", "expires", exp)
			return
		}
		issued, exp = time.Now(), next
	}
}

// rotate fetches new credentials, with a token that lives at least
// minLife, and makes a new endpoint current. It returns when the new
// credentials expire.
func (n *Node) rotate(minLife time.Duration) (time.Time, error) {
	ctx, cancel := context.WithTimeout(n.ctx, 30*time.Second)
	defer cancel()
	tok, err := n.src.fresh(ctx, minLife)
	if err != nil {
		return time.Time{}, err
	}
	ice, err := n.fetchICE(ctx, tok)
	if err != nil {
		return time.Time{}, err
	}
	e, err := n.newEndpoint(ctx, ice)
	if err != nil {
		return time.Time{}, err
	}

	n.mu.Lock()
	if n.ctx.Err() != nil {
		n.mu.Unlock()
		e.close()
		return time.Time{}, n.ctx.Err()
	}
	if n.ln != nil {
		if err := n.listenOn(e); err != nil {
			n.mu.Unlock()
			e.close()
			return time.Time{}, err
		}
	}
	prev := n.ep
	n.ep = e
	n.mux.setCurrent(e.sig) // new sessions go to e from now on
	n.rotated++
	n.old[prev] = struct{}{}
	n.mu.Unlock()
	// prev may be in the middle of negotiating a session, inbound or out:
	// it keeps its listener until those are done or have timed out.
	n.wg.Add(1)
	go n.drain(prev)
	n.log.Debug("litescale: rotated TURN credentials", "expires", ice.ExpiresAt)
	return ice.ExpiresAt, nil
}

// drain retires a rotated-out endpoint once no negotiation can still be
// running on it: it stops taking inbound sessions, and closes when its
// last connection does.
func (n *Node) drain(e *endpoint) {
	defer n.wg.Done()
	select {
	case <-n.ctx.Done():
		return // Close closes it
	case <-time.After(n.cfg.dialTimeout + 5*time.Second):
	}
	n.mu.Lock()
	if e.ln != nil {
		e.ln.Close()
		e.ln = nil
	}
	e.draining = true
	retire := e.users <= 0 && !e.closed
	if retire {
		e.closed = true
		delete(n.old, e)
	}
	n.mu.Unlock()
	if retire {
		e.close()
	}
}

// Rotations is how many times the node renewed its TURN credentials.
func (n *Node) Rotations() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.rotated
}

func (e *endpoint) close() error {
	err := e.ep.Close() // closes e.sig too
	e.sig.Close()
	return err
}

// ID is this node's peer id.
func (n *Node) ID() string { return n.id }

// Dial opens a connection to peer. It returns ErrPeerOffline at once when
// litescale knows the peer is not connected, and an error wrapping
// pipe.ErrPeerUnavailable when the two peers share no group.
func (n *Node) Dial(ctx context.Context, peer string) (net.Conn, error) {
	return n.DialConn(ctx, peer)
}

// DialConn is Dial returning the concrete *Conn, for Stats.
func (n *Node) DialConn(ctx context.Context, peer string) (*Conn, error) {
	if !protocol.ValidPeerID(peer) {
		return nil, fmt.Errorf("litescale: invalid peer id %q", peer)
	}
	if p, ok := n.presence(ctx, peer); ok && !p.Online {
		return nil, fmt.Errorf("%w: %s", ErrPeerOffline, peer)
	}
	n.mu.Lock()
	e := n.ep
	e.users++
	n.mu.Unlock()
	c, err := e.ep.Dial(ctx, pipe.PeerID(peer))
	if err != nil {
		n.release(e)
		return nil, err
	}
	return n.track(c, e, false), nil
}

// Listen returns the listener inbound connections arrive on. Until it is
// called, inbound connections are refused. Calling it again returns the
// same listener.
func (n *Node) Listen() (net.Listener, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.ln == nil {
		ln := &nodeListener{n: n, ch: make(chan *Conn), done: make(chan struct{})}
		n.ln = ln
		if err := n.listenOn(n.ep); err != nil {
			n.ln = nil
			return nil, err
		}
	}
	return n.ln, nil
}

// listenOn takes inbound sessions on e and hands them to the node's
// listener. n.mu held.
func (n *Node) listenOn(e *endpoint) error {
	pl, err := e.ep.Listen()
	if err != nil {
		return err
	}
	e.ln = pl
	ln := n.ln
	go func() {
		for {
			c, err := pl.AcceptConn()
			if err != nil {
				return
			}
			tc := n.track(c, e, true)
			select {
			case ln.ch <- tc:
			case <-ln.done:
				tc.Close()
				return
			}
		}
	}()
	return nil
}

// presence reads a peer's state once; ok is false when it is unknown (never
// seen, or not visible to this peer).
func (n *Node) presence(ctx context.Context, peer string) (Presence, bool) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	st, err := n.db.Get(protocol.PeerSoul(peer)).Once[protocol.PeerState](ctx)
	if err != nil || st.Status == "" {
		return Presence{}, false
	}
	return Presence{PeerID: peer, Online: st.Status == protocol.StatusOnline, At: time.UnixMilli(st.At)}, true
}

// Presence returns a peer's current state, when this node may see it.
func (n *Node) Presence(ctx context.Context, peer string) (Presence, bool) {
	return n.presence(ctx, peer)
}

// Watch calls fn with a peer's state now and on every change, until off is
// called. Only peers this node may reach (a shared group, or an open
// project) are visible.
func (n *Node) Watch(peer string, fn func(Presence)) (off func()) {
	return n.db.Get(protocol.PeerSoul(peer)).On(func(st protocol.PeerState) {
		if st.Status == "" {
			return
		}
		fn(Presence{PeerID: peer, Online: st.Status == protocol.StatusOnline, At: time.UnixMilli(st.At)})
	})
}

// Links describes this node's open connections.
func (n *Node) Links() []Link {
	n.mu.Lock()
	defer n.mu.Unlock()
	out := make([]Link, 0, len(n.conns))
	for c := range n.conns {
		out = append(out, c.link())
	}
	return out
}

// Close closes every connection, the listener and the relay connection.
func (n *Node) Close() error {
	n.cancel()
	n.wg.Wait()
	n.mu.Lock()
	eps := []*endpoint{n.ep}
	for e := range n.old {
		eps = append(eps, e)
	}
	n.old = map[*endpoint]struct{}{}
	for _, e := range eps {
		e.closed = true
	}
	if n.ln != nil {
		n.ln.closeLocked()
	}
	n.mu.Unlock()
	var errs []error
	for _, e := range eps {
		errs = append(errs, e.close())
	}
	errs = append(errs, n.mux.close(), n.db.Close())
	return errors.Join(errs...)
}

// track starts counting c. An accepted connection is a new user of e; a
// dialed one already counted as one while dialing.
func (n *Node) track(c *pipe.Conn, e *endpoint, accepted bool) *Conn {
	tc := &Conn{Conn: c, n: n, e: e, since: time.Now()}
	n.mu.Lock()
	if accepted {
		e.users++
	}
	n.conns[tc] = struct{}{}
	n.mu.Unlock()
	n.changed()
	return tc
}

func (n *Node) untrack(c *Conn) {
	n.mu.Lock()
	delete(n.conns, c)
	n.mu.Unlock()
	n.release(c.e)
	n.changed()
}

// release ends one use of e, and closes e when it was rotated out and
// nothing uses it any more.
func (n *Node) release(e *endpoint) {
	n.mu.Lock()
	e.users--
	retire := e.draining && e.users <= 0 && !e.closed
	if retire {
		e.closed = true
		delete(n.old, e)
	}
	n.mu.Unlock()
	if retire {
		go e.close()
	}
}

func (n *Node) changed() {
	select {
	case n.kick <- struct{}{}:
	default:
	}
}

// reportLoop tells litescale which connections are direct and which are
// relayed, every reportEvery and shortly after one opens or closes.
func (n *Node) reportLoop() {
	defer n.wg.Done()
	t := time.NewTicker(n.cfg.reportEvery)
	defer t.Stop()
	for {
		select {
		case <-n.ctx.Done():
			return
		case <-t.C:
		case <-n.kick:
			select { // let the candidate pair settle
			case <-n.ctx.Done():
				return
			case <-time.After(time.Second):
			}
		}
		links := n.Links()
		ctx, cancel := context.WithTimeout(n.ctx, 10*time.Second)
		tok, err := n.src.Token(ctx)
		if err == nil {
			err = doJSON(ctx, n.cfg.http, http.MethodPost, n.cfg.baseURL+protocol.PathLinks, tok, protocol.LinksReport{Links: links}, nil)
		}
		cancel()
		if err != nil && n.ctx.Err() == nil {
			n.log.Debug("litescale: report links", "error", err)
		}
	}
}

// Conn is a connection to another peer: a net.Conn, plus Stats.
type Conn struct {
	*pipe.Conn
	n     *Node
	e     *endpoint
	since time.Time
	once  sync.Once
	label atomic.Pointer[string]
}

// SetLabel names the connection in link reports (Link.Label, at most
// protocol.MaxLabel bytes; longer is cut): which room, network or stream it
// carries, so the platform can tell its connections to one peer apart.
func (c *Conn) SetLabel(label string) {
	if len(label) > protocol.MaxLabel {
		label = label[:protocol.MaxLabel]
	}
	c.label.Store(&label)
	c.n.changed()
}

// Label is the connection's label, "" when none was set.
func (c *Conn) Label() string {
	if l := c.label.Load(); l != nil {
		return *l
	}
	return ""
}

func (c *Conn) Close() error {
	err := c.Conn.Close()
	c.once.Do(func() { c.n.untrack(c) })
	return err
}

// Relayed reports whether the connection goes through the TURN relay.
func (c *Conn) Relayed() bool {
	st := c.Stats()
	return st.LocalCandidate == pipe.CandidateRelay || st.RemoteCandidate == pipe.CandidateRelay
}

func (c *Conn) link() Link {
	st := c.Stats()
	return Link{
		PeerID:          string(c.PeerID()),
		Label:           c.Label(),
		LocalCandidate:  string(st.LocalCandidate),
		RemoteCandidate: string(st.RemoteCandidate),
		Relayed:         c.Relayed(),
		BytesSent:       st.BytesWritten,
		BytesReceived:   st.BytesRead,
		RTT:             st.KeepAliveRTT,
		Since:           c.since,
	}
}

// nodeListener takes inbound connections from whichever endpoint is
// current.
type nodeListener struct {
	n      *Node
	ch     chan *Conn
	done   chan struct{}
	closed bool // n.n.mu
}

func (l *nodeListener) Accept() (net.Conn, error) { return l.AcceptConn() }

// AcceptConn is Accept returning the concrete *Conn.
func (l *nodeListener) AcceptConn() (*Conn, error) {
	select {
	case c := <-l.ch:
		return c, nil
	case <-l.done:
		return nil, pipe.ErrClosed
	}
}

func (l *nodeListener) Close() error {
	l.n.mu.Lock()
	defer l.n.mu.Unlock()
	l.closeLocked()
	return nil
}

// closeLocked stops taking inbound sessions. n.mu held.
func (l *nodeListener) closeLocked() {
	if l.closed {
		return
	}
	l.closed = true
	close(l.done)
	eps := []*endpoint{l.n.ep}
	for e := range l.n.old {
		eps = append(eps, e)
	}
	for _, e := range eps {
		if e != nil && e.ln != nil {
			e.ln.Close()
			e.ln = nil
		}
	}
}

func (l *nodeListener) Addr() net.Addr { return pipe.Addr{Peer: pipe.PeerID(l.n.id)} }

// tokenDialer authenticates every WebSocket dial, reconnects included,
// with a current token.
type tokenDialer struct {
	src    TokenSource
	client string
	onDial func()
}

func (c *nodeConfig) clientInfo() string {
	return protocol.ClientInfo{SDK: "litescale-go", Version: Version, Platform: c.platform, Arch: runtime.GOARCH}.String()
}

func (d *tokenDialer) Dial(ctx context.Context, addr string) (transport.Conn, error) {
	tok, err := d.src.Token(ctx)
	if err != nil {
		return nil, err
	}
	c, err := ws.Dialer{Header: http.Header{"Authorization": {protocol.TokenScheme + " " + tok}, protocol.HeaderClient: {d.client}}, Compress: true}.Dial(ctx, addr)
	if err == nil && d.onDial != nil {
		d.onDial()
	}
	return c, err
}
