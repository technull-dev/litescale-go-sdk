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

	"litescale.io/sdk/protocol"
)

// DefaultBaseURL is litescale's hosted service.
const DefaultBaseURL = "https://api.litescale.io"

// Re-exported wire types.
type (
	Project            = protocol.Project
	Session            = protocol.Session
	SessionLimits      = protocol.SessionLimits
	Connection         = protocol.Connection
	WebhookEndpoint    = protocol.WebhookEndpoint
	Event              = protocol.Event
	EventData          = protocol.EventData
	SessionRequest     = protocol.SessionRequest
	SessionDecision    = protocol.SessionDecision
	ConnectionRequest  = protocol.ConnectionRequest
	ConnectionDecision = protocol.ConnectionDecision
	UpdateProject      = protocol.UpdateProjectRequest
)

// Event types.
const (
	EventSessionStarted        = protocol.EventSessionStarted
	EventSessionEnded          = protocol.EventSessionEnded
	EventConnectionEstablished = protocol.EventConnectionEstablished
	EventConnectionFailed      = protocol.EventConnectionFailed
	EventConnectionStatus      = protocol.EventConnectionStatus
	EventConnectionClosed      = protocol.EventConnectionClosed
)

// Connection paths and relay policies.
const (
	PathDirect  = protocol.PathDirect
	PathRelayed = protocol.PathRelayed

	RelayAllow  = protocol.RelayAllow
	RelayNever  = protocol.RelayNever
	RelayAlways = protocol.RelayAlways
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

// Client is the platform backend's side of litescale, with the project's
// secret key: it answers litescale's authorization calls and receives its
// events (Handler), and sees and ends sessions and connections. Use it only
// on servers; the secret key must never reach a device. A Client is safe
// for concurrent use.
type Client struct {
	key     string
	baseURL string
	http    *http.Client
	hooks   webhookKeys // see VerifyWebhook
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

// Project returns the secret key's project: its publishable key (for your
// devices), auth URL and settings.
func (c *Client) Project(ctx context.Context) (*Project, error) {
	var p Project
	err := c.do(ctx, http.MethodGet, protocol.PathProject, nil, &p)
	return &p, err
}

// UpdateProject changes the project's settings; nil fields are kept. Set
// AuthURL to where your Handler is mounted: litescale denies every session
// until it is set.
func (c *Client) UpdateProject(ctx context.Context, u UpdateProject) (*Project, error) {
	var p Project
	err := c.do(ctx, http.MethodPatch, protocol.PathProject, u, &p)
	return &p, err
}

// Sessions returns the devices connected now, those of one peer when peer
// is not "".
func (c *Client) Sessions(ctx context.Context, peer string) ([]Session, error) {
	var out protocol.ListSessionsResponse
	err := c.do(ctx, http.MethodGet, protocol.PathSessions+query("peer", peer), nil, &out)
	return out.Sessions, err
}

// TerminateSession disconnects a peer's device; its connections end. It
// may connect again: litescale will ask AuthorizeSession.
func (c *Client) TerminateSession(ctx context.Context, peer string) error {
	return c.do(ctx, http.MethodDelete, protocol.PathSessions+"/"+url.PathEscape(peer), nil, nil)
}

// Connections returns the live connections, those of one peer (either
// end) when peer is not "".
func (c *Client) Connections(ctx context.Context, peer string) ([]Connection, error) {
	var out protocol.ListConnectionsResponse
	err := c.do(ctx, http.MethodGet, protocol.PathConnections+query("peer", peer), nil, &out)
	return out.Connections, err
}

// ClosedConnections returns recently closed connections, newest first (at
// most limit, up to 1000), those of one peer when peer is not "".
func (c *Client) ClosedConnections(ctx context.Context, peer string, limit int) ([]Connection, error) {
	q := url.Values{"state": {protocol.StateClosed}}
	if peer != "" {
		q.Set("peer", peer)
	}
	if limit > 0 {
		q.Set("limit", strconv.Itoa(limit))
	}
	var out protocol.ListConnectionsResponse
	err := c.do(ctx, http.MethodGet, protocol.PathConnections+"?"+q.Encode(), nil, &out)
	return out.Connections, err
}

// Connection returns one connection, live or recently closed.
func (c *Client) Connection(ctx context.Context, id string) (*Connection, error) {
	var out Connection
	err := c.do(ctx, http.MethodGet, protocol.PathConnections+"/"+url.PathEscape(id), nil, &out)
	return &out, err
}

// TerminateConnection ends a connection: both devices are told to close
// it, and relayed traffic stops at once.
func (c *Client) TerminateConnection(ctx context.Context, id string) error {
	return c.do(ctx, http.MethodDelete, protocol.PathConnections+"/"+url.PathEscape(id), nil, nil)
}

// CreateWebhook registers an endpoint for events (all of them, or the
// listed types). Your Handler can serve it.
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

func query(k, v string) string {
	if v == "" {
		return ""
	}
	return "?" + url.Values{k: {v}}.Encode()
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
	req.Header.Set(protocol.HeaderClient, clientInfo("server"))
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
