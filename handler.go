package litescale

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"

	"litescale.io/sdk/protocol"
)

// Hooks are your backend's answers to litescale. A nil hook denies (for
// the authorize hooks) or ignores (OnEvent).
type Hooks struct {
	// AuthorizeSession is called when a device connects: check
	// r.Credential (whatever your app gave the device) and name the peer.
	// litescale waits for the answer (up to the project's auth timeout).
	AuthorizeSession func(ctx context.Context, r *SessionRequest) SessionDecision
	// AuthorizeConnection is called for every dial: may r.From connect to
	// r.To now? One allow covers both devices.
	AuthorizeConnection func(ctx context.Context, r *ConnectionRequest) ConnectionDecision
	// OnEvent receives events after the fact (session.*, connection.*).
	// Return quickly: litescale retries an event until it gets a 2xx, so
	// the same event may arrive more than once (dedupe by ev.ID).
	OnEvent func(ctx context.Context, ev *Event)
}

// AllowSession allows a device as peer (your user or device id).
func AllowSession(peerID string) SessionDecision {
	return SessionDecision{Allow: true, PeerID: peerID}
}

// DenySession refuses a device; the reason is told to it.
func DenySession(reason string) SessionDecision { return SessionDecision{Reason: reason} }

// AllowConnection allows a dial.
func AllowConnection() ConnectionDecision { return ConnectionDecision{Allow: true} }

// DenyConnection refuses a dial; the reason is told to the dialer.
func DenyConnection(reason string) ConnectionDecision { return ConnectionDecision{Reason: reason} }

// Handler serves litescale's calls to your backend: the authorization
// calls (at the project's auth URL) and events (at its webhook endpoints;
// the same Handler can serve both). It checks every request's signature,
// with litescale's public keys (fetched and cached), and that it is for
// this client's project; anything else gets a 401.
func (c *Client) Handler(h Hooks) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
		if err != nil {
			http.Error(w, "bad request", http.StatusBadRequest)
			return
		}
		var head struct {
			Type string `json:"type"`
		}
		if err := json.Unmarshal(body, &head); err != nil {
			http.Error(w, "bad request", http.StatusBadRequest)
			return
		}
		switch head.Type {
		case protocol.TypeAuthorizeSession, protocol.TypeAuthorizeConnection:
			req, err := c.VerifyAuthorize(r.Context(), body, r.Header.Get(protocol.SignatureHeader))
			if err != nil {
				http.Error(w, "unauthorized", http.StatusUnauthorized)
				return
			}
			var answer any
			switch {
			case req.Session != nil:
				dec := DenySession("not configured")
				if h.AuthorizeSession != nil {
					dec = h.AuthorizeSession(r.Context(), req.Session)
				}
				answer = dec
			case req.Connection != nil:
				dec := DenyConnection("not configured")
				if h.AuthorizeConnection != nil {
					dec = h.AuthorizeConnection(r.Context(), req.Connection)
				}
				answer = dec
			default:
				http.Error(w, "bad request", http.StatusBadRequest)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(answer)
		default:
			ev, err := c.VerifyWebhook(r.Context(), body, r.Header.Get(protocol.SignatureHeader))
			if err != nil {
				http.Error(w, "unauthorized", http.StatusUnauthorized)
				return
			}
			if h.OnEvent != nil && ev.Type != protocol.EventWebhookKeyRotated {
				h.OnEvent(r.Context(), ev)
			}
			w.WriteHeader(http.StatusNoContent)
		}
	})
}

// VerifyAuthorize checks an authorization call's signature and project and
// returns it, for backends that do not use Handler.
func (c *Client) VerifyAuthorize(ctx context.Context, body []byte, signature string) (*protocol.AuthorizeRequest, error) {
	if err := c.verify(ctx, body, signature); err != nil {
		return nil, err
	}
	var req protocol.AuthorizeRequest
	if err := json.Unmarshal(body, &req); err != nil {
		return nil, err
	}
	if err := c.checkProject(req.ProjectID); err != nil {
		return nil, err
	}
	if (req.Session == nil) == (req.Connection == nil) {
		return nil, errors.New("litescale: malformed authorization call")
	}
	return &req, nil
}
