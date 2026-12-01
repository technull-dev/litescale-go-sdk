package litescale

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net"
	"net/http"
	"runtime"
	"strings"
	"sync"
	"time"

	"ella.to/pipe"
	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"

	"litescale.io/sdk/protocol"
)

// Errors of the device side.
var (
	// ErrDenied: the session or the dial was refused; errors.As a
	// *DeniedError for why.
	ErrDenied = errors.New("litescale: denied")
	// ErrPeerOffline: the peer dialed has no session.
	ErrPeerOffline = errors.New("litescale: peer is offline")
	// ErrNotConnected: the node has no session right now (it is
	// reconnecting, or closed).
	ErrNotConnected = errors.New("litescale: not connected")
	// ErrTerminated: the connection was ended by the platform's backend.
	ErrTerminated = errors.New("litescale: terminated")
	ErrNodeClosed = errors.New("litescale: node closed")
)

// DeniedError is a refused session or dial. It matches ErrDenied.
type DeniedError struct {
	// Code is a protocol.Reason* code: ReasonDenied (your backend said no;
	// Reason is its reason), ReasonAuthError (your backend did not answer
	// in time, or answered badly: litescale fails closed), ReasonLimit...
	Code   string
	Reason string
}

func (e *DeniedError) Error() string {
	msg := "litescale: denied"
	if e.Code != protocol.ReasonDenied {
		msg += " (" + e.Code + ")"
	}
	if e.Reason != "" {
		msg += ": " + e.Reason
	}
	return msg
}

func (e *DeniedError) Is(target error) bool { return target == ErrDenied }

func denied(reason string) *DeniedError {
	code, detail, _ := strings.Cut(reason, ": ")
	return &DeniedError{Code: code, Reason: detail}
}

// CredentialFunc returns the credential your app gives this device (your
// JWT, session token...). litescale passes it to your backend's
// AuthorizeSession on every (re)connect, so return a fresh one each time.
type CredentialFunc func(ctx context.Context) (string, error)

type nodeConfig struct {
	baseURL     string
	projectKey  string
	credential  CredentialFunc
	http        *http.Client
	log         *slog.Logger
	allowPeer   func(peerID string) bool
	dialTimeout time.Duration
	platform    string
	reconnect   bool
}

// NodeOption configures Connect.
type NodeOption func(*nodeConfig)

// ProjectKey names your project: its publishable key (pk_...). It is
// public; every session is still authorized by your backend.
func ProjectKey(pk string) NodeOption { return func(c *nodeConfig) { c.projectKey = pk } }

// Credential sets where the device's credential comes from.
func Credential(fn CredentialFunc) NodeOption { return func(c *nodeConfig) { c.credential = fn } }

// StaticCredential always presents cred.
func StaticCredential(cred string) NodeOption {
	return Credential(func(context.Context) (string, error) { return cred, nil })
}

// WithServer points the node at another litescale server.
func WithServer(baseURL string) NodeOption {
	return func(c *nodeConfig) { c.baseURL = strings.TrimRight(baseURL, "/") }
}

// WithNodeHTTPClient sets the HTTP client the websocket dials with.
func WithNodeHTTPClient(h *http.Client) NodeOption { return func(c *nodeConfig) { c.http = h } }

func WithLogger(l *slog.Logger) NodeOption { return func(c *nodeConfig) { c.log = l } }

// WithAllowPeer refuses inbound connections from peers allow rejects, on
// top of your backend's decision: the device's own last word.
func WithAllowPeer(allow func(peerID string) bool) NodeOption {
	return func(c *nodeConfig) { c.allowPeer = allow }
}

// WithPlatform overrides the platform reported to your backend and the
// dashboard, which defaults to runtime.GOOS ("ios", "android", "linux"...).
func WithPlatform(name string) NodeOption { return func(c *nodeConfig) { c.platform = name } }

// WithDialTimeout bounds one Dial, authorization and ICE included (default
// 30s).
func WithDialTimeout(d time.Duration) NodeOption { return func(c *nodeConfig) { c.dialTimeout = d } }

// WithoutReconnect makes the node close, instead of reconnecting, when its
// session ends.
func WithoutReconnect() NodeOption { return func(c *nodeConfig) { c.reconnect = false } }

func clientInfo(platform string) string {
	return protocol.ClientInfo{SDK: "litescale-go", Version: Version, Platform: platform, Arch: runtime.GOARCH}.String()
}

// Node is a device's connection to litescale: it dials and accepts
// net.Conns to other peers, each allowed by your backend. It is safe for
// concurrent use.
type Node struct {
	cfg    nodeConfig
	log    *slog.Logger
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	mu      sync.Mutex
	ws      *websocket.Conn // nil while reconnecting
	out     chan outMsg
	peer    string
	session string
	limits  protocol.SessionLimits
	conns   map[string]*Conn
	dials   map[string]chan protocol.Message // dial id -> its answer
	// gone are connections litescale closed before Dial registered them
	// (the target refused at once), by id: their reason.
	gone     map[string]string
	ln       *Listener
	up       chan struct{} // closed while a session is open
	closed   bool
	closeErr error
}

// Connect opens a session: litescale asks your backend's AuthorizeSession
// who this device is. It returns once allowed, or with ErrDenied. The node
// then reconnects by itself (with a fresh credential, asked again) until
// Close, unless WithoutReconnect.
func Connect(ctx context.Context, opts ...NodeOption) (*Node, error) {
	cfg := nodeConfig{
		baseURL: DefaultBaseURL, http: http.DefaultClient, dialTimeout: 30 * time.Second,
		platform: runtime.GOOS, reconnect: true,
	}
	for _, o := range opts {
		o(&cfg)
	}
	switch {
	case !strings.HasPrefix(cfg.projectKey, protocol.PublishableKeyPrefix):
		return nil, errors.New("litescale: Connect needs ProjectKey(\"pk_...\")")
	case cfg.credential == nil:
		return nil, errors.New("litescale: Connect needs Credential or StaticCredential")
	}
	if cfg.log == nil {
		cfg.log = slog.New(slog.DiscardHandler)
	}
	n := &Node{
		cfg: cfg, log: cfg.log, conns: map[string]*Conn{}, dials: map[string]chan protocol.Message{},
		gone: map[string]string{}, up: make(chan struct{}),
	}
	n.ctx, n.cancel = context.WithCancel(context.Background())
	if err := n.open(ctx); err != nil {
		n.cancel()
		return nil, err
	}
	n.wg.Add(1)
	go n.run()
	return n, nil
}

// ID is the peer id your backend gave this device.
func (n *Node) ID() string {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.peer
}

// SessionID is the current session's id ("" while reconnecting).
func (n *Node) SessionID() string {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.ws == nil {
		return ""
	}
	return n.session
}

// Limits are the current session's limits, as your backend set them.
func (n *Node) Limits() SessionLimits {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.limits
}

// open dials the websocket and says hello.
func (n *Node) open(ctx context.Context) error {
	cred, err := n.cfg.credential(ctx)
	if err != nil {
		return fmt.Errorf("litescale: credential: %w", err)
	}
	u := "ws" + strings.TrimPrefix(n.cfg.baseURL, "http") + protocol.PathConnect
	ws, _, err := websocket.Dial(ctx, u, &websocket.DialOptions{HTTPClient: n.cfg.http})
	if err != nil {
		return fmt.Errorf("litescale: connect: %w", err)
	}
	ws.SetReadLimit(protocol.MaxMessage)
	hello := protocol.Message{
		Type: protocol.MsgHello, ProjectKey: n.cfg.projectKey, Credential: cred, Client: clientInfo(n.cfg.platform),
	}
	hctx, cancel := context.WithTimeout(ctx, protocol.HelloTimeout+10*time.Second)
	defer cancel()
	if err := wsjson.Write(hctx, ws, hello); err != nil {
		ws.CloseNow()
		return fmt.Errorf("litescale: connect: %w", err)
	}
	var m protocol.Message
	if err := wsjson.Read(hctx, ws, &m); err != nil {
		ws.CloseNow()
		return fmt.Errorf("litescale: connect: %w", err)
	}
	if m.Type != protocol.MsgWelcome {
		ws.CloseNow()
		return denied(m.Reason)
	}
	n.mu.Lock()
	n.ws, n.out = ws, make(chan outMsg, 256)
	n.peer, n.session = m.PeerID, m.SessionID
	if m.Limits != nil {
		n.limits = *m.Limits
	}
	close(n.up)
	n.mu.Unlock()
	n.log.Info("litescale: session open", "peer", m.PeerID, "session", m.SessionID)
	return nil
}

// run serves sessions until Close: reads one, then reconnects.
func (n *Node) run() {
	defer n.wg.Done()
	for {
		n.serve()
		n.drop()
		if n.ctx.Err() != nil || !n.cfg.reconnect {
			n.Close()
			return
		}
		if err := n.reopen(); err != nil {
			n.mu.Lock()
			n.closeErr = err
			n.mu.Unlock()
			n.Close()
			return
		}
	}
}

// reopen reconnects with backoff; a denial ends it.
func (n *Node) reopen() error {
	wait := 500 * time.Millisecond
	for {
		select {
		case <-n.ctx.Done():
			return ErrNodeClosed
		case <-time.After(wait + time.Duration(rand.Int64N(int64(wait/2)))):
		}
		ctx, cancel := context.WithTimeout(n.ctx, 30*time.Second)
		err := n.open(ctx)
		cancel()
		var de *DeniedError
		switch {
		case err == nil:
			return nil
		case errors.As(err, &de) && de.Code == protocol.ReasonDenied:
			// Your backend said no; an auth_error or a limit may pass.
			n.log.Warn("litescale: session denied; giving up", "error", err)
			return err
		}
		n.log.Info("litescale: reconnecting", "error", err)
		wait = min(wait*2, 30*time.Second)
	}
}

// serve reads the session's messages until its websocket closes.
func (n *Node) serve() {
	n.mu.Lock()
	ws, out := n.ws, n.out
	n.mu.Unlock()
	ctx, cancel := context.WithCancel(n.ctx)
	defer cancel()
	go n.writeLoop(ctx, ws, out)
	stats := time.NewTicker(protocol.StatsInterval)
	defer stats.Stop()
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case <-stats.C:
				n.report()
			}
		}
	}()
	for {
		var m protocol.Message
		if err := wsjson.Read(ctx, ws, &m); err != nil {
			n.log.Info("litescale: session closed", "error", err)
			ws.CloseNow()
			return
		}
		n.handle(m)
	}
}

// outMsg is a queued message, or (flushed set) a marker Close waits for.
type outMsg struct {
	m       protocol.Message
	flushed chan struct{}
}

func (n *Node) writeLoop(ctx context.Context, ws *websocket.Conn, out chan outMsg) {
	for {
		select {
		case <-ctx.Done():
			return
		case o := <-out:
			if o.flushed != nil {
				close(o.flushed)
				continue
			}
			wctx, cancel := context.WithTimeout(ctx, 10*time.Second)
			err := wsjson.Write(wctx, ws, o.m)
			cancel()
			if err != nil {
				ws.CloseNow()
				return
			}
		}
	}
}

// send queues a message for the current session.
func (n *Node) send(m protocol.Message) error {
	n.mu.Lock()
	out := n.out
	ok := n.ws != nil
	n.mu.Unlock()
	if !ok {
		return ErrNotConnected
	}
	select {
	case out <- outMsg{m: m}:
		return nil
	case <-n.ctx.Done():
		return ErrNodeClosed
	}
}

// drop ends what lived on the session that just closed: litescale closed
// its connections too.
func (n *Node) drop() {
	n.mu.Lock()
	n.ws = nil
	n.up = make(chan struct{})
	conns := make([]*Conn, 0, len(n.conns))
	for _, c := range n.conns {
		conns = append(conns, c)
	}
	for id, ch := range n.dials {
		close(ch)
		delete(n.dials, id)
	}
	n.mu.Unlock()
	for _, c := range conns {
		c.shut(ErrNotConnected, false)
	}
}

func (n *Node) handle(m protocol.Message) {
	switch m.Type {
	case protocol.MsgDialOK, protocol.MsgDialError:
		n.mu.Lock()
		ch := n.dials[m.ID]
		delete(n.dials, m.ID)
		n.mu.Unlock()
		if ch != nil {
			ch <- m
		}
	case protocol.MsgIncoming:
		n.incoming(m)
	case protocol.MsgSignal:
		n.mu.Lock()
		c := n.conns[m.Conn]
		n.mu.Unlock()
		if c != nil {
			var sig pipe.Signal
			if json.Unmarshal(m.Signal, &sig) == nil {
				c.sig.deliver(sig)
			}
		}
	case protocol.MsgClosed:
		n.mu.Lock()
		c := n.conns[m.Conn]
		if c == nil {
			if len(n.gone) > 256 {
				clear(n.gone)
			}
			n.gone[m.Conn] = m.Reason
		}
		n.mu.Unlock()
		if c != nil {
			err := error(errConnClosed)
			if m.Reason == protocol.ReasonTerminated {
				err = ErrTerminated
			}
			c.shut(err, false)
		}
	}
}

var errConnClosed = errors.New("litescale: connection closed by the other end")

// Dial connects to peer. litescale asks your backend's AuthorizeConnection
// first; a deny returns ErrDenied, a peer with no session ErrPeerOffline.
// Then the two devices connect, directly when the network allows it and
// through litescale's relay when it does not. Every Dial is a new question
// to your backend: to reconnect after a connection closes, Dial again.
func (n *Node) Dial(ctx context.Context, peer string, opts ...DialOption) (*Conn, error) {
	var o dialOptions
	for _, opt := range opts {
		opt(&o)
	}
	ctx, cancel := context.WithTimeout(ctx, n.cfg.dialTimeout)
	defer cancel()

	id := pipe.NewID()
	ch := make(chan protocol.Message, 1)
	n.mu.Lock()
	if n.closed {
		n.mu.Unlock()
		return nil, ErrNodeClosed
	}
	n.dials[id] = ch
	n.mu.Unlock()
	if err := n.send(protocol.Message{Type: protocol.MsgDial, ID: id, To: peer, Payload: o.payload}); err != nil {
		n.mu.Lock()
		delete(n.dials, id)
		n.mu.Unlock()
		return nil, err
	}
	var m protocol.Message
	select {
	case m = <-ch:
	case <-ctx.Done():
		n.mu.Lock()
		delete(n.dials, id)
		n.mu.Unlock()
		return nil, fmt.Errorf("litescale: dial %s: %w", peer, ctx.Err())
	}
	switch {
	case m.Type == "":
		return nil, ErrNotConnected // the session dropped
	case m.Type == protocol.MsgDialError:
		return nil, dialError(peer, m.Reason)
	}

	c, err := n.newConn(m.Conn, peer, false, o.payload, m.ICEServers, m.Relay)
	if err != nil {
		n.send(protocol.Message{Type: protocol.MsgClose, Conn: m.Conn})
		return nil, err
	}
	n.mu.Lock()
	reason, gone := n.gone[m.Conn]
	delete(n.gone, m.Conn)
	n.mu.Unlock()
	if gone {
		c.shut(errConnClosed, false)
		return nil, fmt.Errorf("litescale: dial %s: %w (%s)", peer, errConnClosed, reason)
	}
	pc, err := c.ep.Dial(ctx, pipe.PeerID(peer))
	if err != nil {
		c.shut(err, true)
		reason := protocol.ReasonClosed
		if ctx.Err() != nil {
			reason = protocol.ReasonTimeout
		}
		n.send(protocol.Message{Type: protocol.MsgClose, Conn: c.id, Reason: reason})
		return nil, fmt.Errorf("litescale: dial %s: %w", peer, err)
	}
	c.up(pc)
	return c, nil
}

func dialError(peer, reason string) error {
	code, detail, _ := strings.Cut(reason, ": ")
	switch code {
	case protocol.ReasonTargetOffline:
		return fmt.Errorf("%w: %s", ErrPeerOffline, peer)
	case protocol.ReasonDenied, protocol.ReasonAuthError:
		return denied(reason)
	case protocol.ReasonLimit:
		return fmt.Errorf("%w: %s", ErrPlanLimit, detail)
	}
	return fmt.Errorf("litescale: dial %s: %s", peer, reason)
}

// DialOption configures one Dial.
type DialOption func(*dialOptions)

type dialOptions struct{ payload string }

// WithPayload passes data to your backend's AuthorizeConnection (and to
// the target, Conn.Payload): a room, a reason, a request id. At most 4 KiB.
func WithPayload(p string) DialOption { return func(o *dialOptions) { o.payload = p } }

// incoming sets up a connection the backend allowed to this device.
func (n *Node) incoming(m protocol.Message) {
	n.mu.Lock()
	ln := n.ln
	n.mu.Unlock()
	if ln == nil || (n.cfg.allowPeer != nil && !n.cfg.allowPeer(m.From)) {
		n.send(protocol.Message{Type: protocol.MsgClose, Conn: m.Conn})
		return
	}
	c, err := n.newConn(m.Conn, m.From, true, m.Payload, m.ICEServers, m.Relay)
	if err != nil {
		n.send(protocol.Message{Type: protocol.MsgClose, Conn: m.Conn})
		return
	}
	pl, err := c.ep.Listen()
	if err != nil {
		c.shut(err, true)
		return
	}
	go func() {
		pc, err := pl.AcceptConn()
		if err != nil {
			return // the conn was closed before the other end got through
		}
		c.up(pc)
		select {
		case ln.ch <- c:
		case <-ln.done:
			c.Close()
		case <-c.done:
		}
	}()
}

// Listen returns the listener connections dialed to this device arrive on.
// Until it is called, they are refused. Calling it again returns the same
// listener.
func (n *Node) Listen() (*Listener, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.closed {
		return nil, ErrNodeClosed
	}
	if n.ln == nil {
		n.ln = &Listener{n: n, ch: make(chan *Conn), done: make(chan struct{})}
	}
	return n.ln, nil
}

// Connections returns this device's open connections.
func (n *Node) Connections() []*Conn {
	n.mu.Lock()
	defer n.mu.Unlock()
	out := make([]*Conn, 0, len(n.conns))
	for _, c := range n.conns {
		out = append(out, c)
	}
	return out
}

// report sends telemetry for every established connection.
func (n *Node) report() {
	var stats []protocol.ConnStats
	for _, c := range n.Connections() {
		if st, ok := c.stats(); ok {
			stats = append(stats, st)
		}
	}
	if len(stats) > 0 {
		n.send(protocol.Message{Type: protocol.MsgStats, Stats: stats})
	}
}

// Err is why the node closed by itself (a denied reconnect), if it did.
func (n *Node) Err() error {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.closeErr
}

// Close ends the session and every connection.
func (n *Node) Close() error {
	n.mu.Lock()
	if n.closed {
		n.mu.Unlock()
		return nil
	}
	n.closed = true
	ws, ln, out := n.ws, n.ln, n.out
	n.mu.Unlock()
	if ln != nil {
		ln.Close()
	}
	for _, c := range n.Connections() {
		c.Close()
	}
	if ws != nil {
		// Let the connections' close messages go out first, briefly, so
		// litescale records them as closed, not as the session leaving.
		flushed := make(chan struct{})
		select {
		case out <- outMsg{flushed: flushed}:
			select {
			case <-flushed:
			case <-time.After(time.Second):
			}
		case <-time.After(time.Second):
		}
	}
	n.cancel()
	if ws != nil {
		ws.Close(websocket.StatusNormalClosure, "closed")
	}
	return nil
}

// Listener is where connections dialed to this device arrive (a
// net.Listener).
type Listener struct {
	n    *Node
	ch   chan *Conn
	done chan struct{}
	once sync.Once
}

func (l *Listener) Accept() (net.Conn, error) { return l.AcceptConn() }

// AcceptConn is Accept returning the concrete *Conn.
func (l *Listener) AcceptConn() (*Conn, error) {
	select {
	case c := <-l.ch:
		return c, nil
	case <-l.done:
		return nil, net.ErrClosed
	}
}

func (l *Listener) Close() error {
	l.once.Do(func() {
		close(l.done)
		l.n.mu.Lock()
		if l.n.ln == l {
			l.n.ln = nil
		}
		l.n.mu.Unlock()
	})
	return nil
}

func (l *Listener) Addr() net.Addr { return pipe.Addr{Peer: pipe.PeerID(l.n.ID())} }
