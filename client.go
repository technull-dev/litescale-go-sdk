package litescale

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"litescale.io/sdk/protocol"
)

// DefaultBaseURL is litescale's hosted service.
const DefaultBaseURL = "https://api.litescale.io"

// Re-exported wire types.
type (
	Peer            = protocol.Peer
	Token           = protocol.Token
	WebhookEndpoint = protocol.WebhookEndpoint
	Event           = protocol.Event
	Link            = protocol.Link
)

// Event types.
const (
	EventPeerOnline  = protocol.EventPeerOnline
	EventPeerOffline = protocol.EventPeerOffline
)

// Errors an *Error matches with errors.Is.
var (
	ErrUnauthorized = errors.New("litescale: unauthorized")
	ErrNotFound     = errors.New("litescale: not found")
	ErrInvalid      = errors.New("litescale: invalid request")
	ErrPlanLimit    = errors.New("litescale: plan limit reached")
)

// Error is a non-2xx answer from the API.
type Error struct {
	StatusCode int
	Code       string
	Message    string
}

func (e *Error) Error() string {
	return fmt.Sprintf("litescale: %d %s: %s", e.StatusCode, e.Code, e.Message)
}

func (e *Error) Is(target error) bool {
	switch target {
	case ErrUnauthorized:
		return e.Code == protocol.CodeUnauthorized
	case ErrNotFound:
		return e.Code == protocol.CodeNotFound
	case ErrInvalid:
		return e.Code == protocol.CodeBadRequest
	case ErrPlanLimit:
		return e.Code == protocol.CodeLimit
	}
	return false
}

// Client calls the litescale API with a project's secret key. Use it only
// on servers; the key must never reach a device. A Client is safe for
// concurrent use.
type Client struct {
	key     string
	baseURL string
	http    *http.Client
	hooks   webhookKeys // see ParseWebhook
}

// ClientOption configures a Client.
type ClientOption func(*Client)

// WithBaseURL points the client at another litescale server.
func WithBaseURL(u string) ClientOption {
	return func(c *Client) { c.baseURL = strings.TrimRight(u, "/") }
}

// WithHTTPClient replaces http.DefaultClient.
func WithHTTPClient(h *http.Client) ClientOption { return func(c *Client) { c.http = h } }

func NewClient(secretKey string, opts ...ClientOption) *Client {
	c := &Client{key: secretKey, baseURL: DefaultBaseURL, http: http.DefaultClient}
	for _, o := range opts {
		o(c)
	}
	return c
}

// CreatePeerParams describes a new peer.
type CreatePeerParams struct {
	// Metadata is returned with the peer and in its webhook events, so the
	// platform can map a peer back to its user or device.
	Metadata map[string]string
	// Groups the peer starts in.
	Groups []string
	// RelayRate caps the peer's relayed speed, in bytes per second per
	// relay socket (0: the project's limit). It can only lower the
	// project's limit: use it to give a platform's own free tier a slower
	// relay than its paying users.
	RelayRate int64
}

// CreatePeer registers a peer. Store the returned ID with the user or
// device it belongs to.
func (c *Client) CreatePeer(ctx context.Context, p CreatePeerParams) (*Peer, error) {
	var out Peer
	err := c.do(ctx, http.MethodPost, protocol.PathPeers, protocol.CreatePeerRequest{Metadata: p.Metadata, Groups: p.Groups, RelayRate: p.RelayRate}, &out)
	return &out, err
}

// UpdatePeerParams changes a peer; a nil field is kept.
type UpdatePeerParams struct {
	// RelayRate replaces the peer's relay rate cap; 0 removes it. It
	// applies to the peer's next relay socket.
	RelayRate *int64
}

func (c *Client) UpdatePeer(ctx context.Context, id string, p UpdatePeerParams) (*Peer, error) {
	var out Peer
	err := c.do(ctx, http.MethodPatch, protocol.PathPeers+"/"+url.PathEscape(id), protocol.UpdatePeerRequest{RelayRate: p.RelayRate}, &out)
	return &out, err
}

func (c *Client) GetPeer(ctx context.Context, id string) (*Peer, error) {
	var out Peer
	err := c.do(ctx, http.MethodGet, protocol.PathPeers+"/"+url.PathEscape(id), nil, &out)
	return &out, err
}

// ListPeers returns one page of the project's peers, in id order, after the
// cursor ("" for the first page), and the cursor of the next page ("" on
// the last one).
func (c *Client) ListPeers(ctx context.Context, after string, limit int) ([]Peer, string, error) {
	q := url.Values{}
	if after != "" {
		q.Set("after", after)
	}
	if limit > 0 {
		q.Set("limit", strconv.Itoa(limit))
	}
	var out protocol.ListPeersResponse
	err := c.do(ctx, http.MethodGet, protocol.PathPeers+"?"+q.Encode(), nil, &out)
	return out.Peers, out.Next, err
}

// DeletePeer removes a peer. Its tokens stop working at once.
func (c *Client) DeletePeer(ctx context.Context, id string) error {
	return c.do(ctx, http.MethodDelete, protocol.PathPeers+"/"+url.PathEscape(id), nil, nil)
}

// CreateToken mints a token a device connects with, valid for ttl (one
// minute to seven days; 0 means 24 hours).
func (c *Client) CreateToken(ctx context.Context, peerID string, ttl time.Duration) (*Token, error) {
	var out Token
	err := c.do(ctx, http.MethodPost, protocol.PathPeers+"/"+url.PathEscape(peerID)+"/tokens",
		protocol.CreateTokenRequest{TTLSeconds: int64(ttl / time.Second)}, &out)
	return &out, err
}

// AddToGroup lets peerID reach every other peer in group. Groups are
// whatever the platform needs: a team, a room, a private network.
func (c *Client) AddToGroup(ctx context.Context, group, peerID string) (*Peer, error) {
	var out Peer
	err := c.do(ctx, http.MethodPut, groupPath(group, peerID), nil, &out)
	return &out, err
}

func (c *Client) RemoveFromGroup(ctx context.Context, group, peerID string) (*Peer, error) {
	var out Peer
	err := c.do(ctx, http.MethodDelete, groupPath(group, peerID), nil, &out)
	return &out, err
}

// GroupPeers lists the ids of a group's peers.
func (c *Client) GroupPeers(ctx context.Context, group string) ([]string, error) {
	var out struct {
		Peers []string `json:"peers"`
	}
	err := c.do(ctx, http.MethodGet, protocol.PathGroups+"/"+url.PathEscape(group)+"/peers", nil, &out)
	return out.Peers, err
}

func groupPath(group, peer string) string {
	return protocol.PathGroups + "/" + url.PathEscape(group) + "/peers/" + url.PathEscape(peer)
}

// PeerLinks is a peer's open connections, as the peer last reported them,
// and its traffic through the relay.
type PeerLinks struct {
	PeerID     string    `json:"peer_id"`
	Online     bool      `json:"online"`
	ReportedAt time.Time `json:"reported_at"`
	Links      []Link    `json:"links"`
	// Relay is nil when the peer used no relay this period.
	Relay *RelayUsage `json:"relay,omitempty"`
}

// RelayUsage is a peer's traffic through the TURN relay in one period, the
// calendar month (UTC), as the relay counts it.
type RelayUsage struct {
	Plan          string `json:"plan"`
	Period        string `json:"period"`      // "2026-11"
	Active        int64  `json:"active"`      // relay sockets open now
	Allocations   int64  `json:"allocations"` // relay sockets opened this period
	SentBytes     int64  `json:"sent_bytes"`
	ReceivedBytes int64  `json:"received_bytes"`
	DroppedBytes  int64  `json:"dropped_bytes"` // over the rate or the quota
}

func (c *Client) PeerLinks(ctx context.Context, id string) (*PeerLinks, error) {
	var out PeerLinks
	err := c.do(ctx, http.MethodGet, protocol.PathPeers+"/"+url.PathEscape(id)+"/links", nil, &out)
	return &out, err
}

// Links is PeerLinks for many peers in one call (at most
// protocol.MaxLinksQuery). Ids that are not the project's peers are left
// out of the result.
func (c *Client) Links(ctx context.Context, ids ...string) ([]PeerLinks, error) {
	if len(ids) == 0 {
		return []PeerLinks{}, nil
	}
	q := url.Values{"peer": ids}
	var out struct {
		Peers []PeerLinks `json:"peers"`
	}
	err := c.do(ctx, http.MethodGet, protocol.PathLinks+"?"+q.Encode(), nil, &out)
	return out.Peers, err
}

// CreateWebhook subscribes url to events (none means all). Deliveries are
// signed with litescale's webhook key; check them with ParseWebhook.
func (c *Client) CreateWebhook(ctx context.Context, url string, events ...string) (*WebhookEndpoint, error) {
	var out WebhookEndpoint
	err := c.do(ctx, http.MethodPost, protocol.PathWebhooks, protocol.CreateWebhookRequest{URL: url, Events: events}, &out)
	return &out, err
}

func (c *Client) ListWebhooks(ctx context.Context) ([]WebhookEndpoint, error) {
	var out protocol.ListWebhooksResponse
	err := c.do(ctx, http.MethodGet, protocol.PathWebhooks, nil, &out)
	return out.Webhooks, err
}

func (c *Client) DeleteWebhook(ctx context.Context, id string) error {
	return c.do(ctx, http.MethodDelete, protocol.PathWebhooks+"/"+url.PathEscape(id), nil, nil)
}

func (c *Client) do(ctx context.Context, method, path string, in, out any) error {
	return doJSON(ctx, c.http, method, c.baseURL+path, c.key, in, out)
}

func doJSON(ctx context.Context, hc *http.Client, method, url, bearer string, in, out any) error {
	var body io.Reader
	if in != nil {
		b, err := json.Marshal(in)
		if err != nil {
			return err
		}
		body = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, url, body)
	if err != nil {
		return err
	}
	if bearer != "" {
		req.Header.Set("Authorization", protocol.TokenScheme+" "+bearer)
	}
	if in != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := hc.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		var e protocol.Error
		json.NewDecoder(io.LimitReader(resp.Body, 64<<10)).Decode(&e)
		return &Error{StatusCode: resp.StatusCode, Code: e.Code, Message: e.Message}
	}
	if out == nil || resp.StatusCode == http.StatusNoContent {
		return nil
	}
	return json.NewDecoder(resp.Body).Decode(out)
}
