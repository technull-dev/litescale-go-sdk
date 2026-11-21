package litescale

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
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
	ep  *pipe.Endpoint
	log *slog.Logger

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
	kick   chan struct{}

	mu    sync.Mutex
	ln    *pipe.Listener
	conns map[*Conn]struct{}
}

// Connect fetches this peer's ICE servers, connects to litescale's relay
// and returns once it is connected (or ctx is done).
func Connect(ctx context.Context, opts ...NodeOption) (*Node, error) {
	cfg := nodeConfig{
		baseURL:     DefaultBaseURL,
		http:        http.DefaultClient,
		dialTimeout: 30 * time.Second,
		reportEvery: 15 * time.Second,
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
	n := &Node{cfg: cfg, src: cache(cfg.src), log: cfg.log, kick: make(chan struct{}, 1), conns: map[*Conn]struct{}{}}

	tok, err := n.src.Token(ctx)
	if err != nil {
		return nil, fmt.Errorf("litescale: token: %w", err)
	}
	claims, err := protocol.ParsePeerToken(tok)
	if err != nil {
		return nil, err
	}
	n.id = claims.Peer

	var ice protocol.ICEResponse
	if err := doJSON(ctx, cfg.http, http.MethodGet, cfg.baseURL+protocol.PathICE, tok, nil, &ice); err != nil {
		return nil, err
	}

	connected := make(chan struct{})
	var once sync.Once
	n.db = gundb.New(gundb.Options{
		Peers:  []string{cfg.baseURL + protocol.PathGun},
		Dialer: &tokenDialer{src: n.src, onDial: func() { once.Do(func() { close(connected) }) }},
		Logger: cfg.log.With("component", "gundb"),
	})
	select {
	case <-connected:
	case <-ctx.Done():
		n.db.Close()
		return nil, fmt.Errorf("litescale: connecting to relay: %w", ctx.Err())
	}

	servers := make([]pipe.ICEServer, 0, len(ice.Servers))
	for _, s := range ice.Servers {
		servers = append(servers, pipe.ICEServer{URLs: s.URLs, Username: s.Username, Credential: s.Credential})
	}
	policy := pipe.ICETransportPolicyAll
	if cfg.relayOnly {
		policy = pipe.ICETransportPolicyRelay
	}
	n.ep, err = pipe.New(ctx, pipe.Config{
		ID:                 pipe.PeerID(n.id),
		Signaler:           &gunsignal.Signaler{DB: n.db},
		ICEServers:         servers,
		ICETransportPolicy: policy,
		DialTimeout:        cfg.dialTimeout,
		KeepAlive:          pipe.KeepAliveConfig{Interval: 15 * time.Second},
		AllowPeer: func(p pipe.PeerID) bool {
			return cfg.allowPeer == nil || cfg.allowPeer(string(p))
		},
		Logger: cfg.log.With("component", "pipe"),
	})
	if err != nil {
		n.db.Close()
		return nil, fmt.Errorf("litescale: %w", err)
	}

	n.ctx, n.cancel = context.WithCancel(context.Background())
	n.wg.Add(1)
	go n.reportLoop()
	return n, nil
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
	c, err := n.ep.Dial(ctx, pipe.PeerID(peer))
	if err != nil {
		return nil, err
	}
	return n.track(c), nil
}

// Listen returns the listener inbound connections arrive on. Until it is
// called, inbound connections are refused. Calling it again returns the
// same listener.
func (n *Node) Listen() (net.Listener, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.ln == nil {
		ln, err := n.ep.Listen()
		if err != nil {
			return nil, err
		}
		n.ln = ln
	}
	return &listener{n: n, ln: n.ln}, nil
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
	err := n.ep.Close()
	return errors.Join(err, n.db.Close())
}

func (n *Node) track(c *pipe.Conn) *Conn {
	tc := &Conn{Conn: c, n: n, since: time.Now()}
	n.mu.Lock()
	n.conns[tc] = struct{}{}
	n.mu.Unlock()
	n.changed()
	return tc
}

func (n *Node) untrack(c *Conn) {
	n.mu.Lock()
	delete(n.conns, c)
	n.mu.Unlock()
	n.changed()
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
	since time.Time
	once  sync.Once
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
		LocalCandidate:  string(st.LocalCandidate),
		RemoteCandidate: string(st.RemoteCandidate),
		Relayed:         c.Relayed(),
		BytesSent:       st.BytesWritten,
		BytesReceived:   st.BytesRead,
		RTT:             st.KeepAliveRTT,
		Since:           c.since,
	}
}

type listener struct {
	n  *Node
	ln *pipe.Listener
}

func (l *listener) Accept() (net.Conn, error) {
	c, err := l.ln.AcceptConn()
	if err != nil {
		return nil, err
	}
	return l.n.track(c), nil
}

func (l *listener) Close() error   { return l.ln.Close() }
func (l *listener) Addr() net.Addr { return l.ln.Addr() }

// tokenDialer authenticates every WebSocket dial, reconnects included,
// with a current token.
type tokenDialer struct {
	src    TokenSource
	onDial func()
}

func (d *tokenDialer) Dial(ctx context.Context, addr string) (transport.Conn, error) {
	tok, err := d.src.Token(ctx)
	if err != nil {
		return nil, err
	}
	c, err := ws.Dialer{Header: http.Header{"Authorization": {protocol.TokenScheme + " " + tok}}, Compress: true}.Dial(ctx, addr)
	if err == nil && d.onDial != nil {
		d.onDial()
	}
	return c, err
}
