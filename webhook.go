package litescale

import (
	"encoding/json"
	"io"
	"net/http"
	"time"

	"litescale.io/sdk/protocol"
)

// Webhook signature errors.
var (
	ErrNoSignature  = protocol.ErrNoSignature
	ErrBadSignature = protocol.ErrBadSignature
	ErrTooOld       = protocol.ErrTooOld
)

// ParseWebhook reads a webhook request, checks its signature against the
// endpoint's secret, and returns the event. Answer 2xx quickly once it
// returns nil error; litescale retries anything else.
//
// The same event may arrive more than once, and an offline may arrive
// before the online that preceded it: keep the highest Data.Seq per peer
// and ignore events with a lower one.
func ParseWebhook(r *http.Request, secret string) (*Event, error) {
	body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if err != nil {
		return nil, err
	}
	return VerifyWebhook(body, r.Header.Get(protocol.SignatureHeader), secret)
}

// VerifyWebhook is ParseWebhook for a body already read.
func VerifyWebhook(body []byte, signature, secret string) (*Event, error) {
	if err := protocol.Verify(secret, signature, body, protocol.DefaultTolerance, time.Now()); err != nil {
		return nil, err
	}
	var ev Event
	if err := json.Unmarshal(body, &ev); err != nil {
		return nil, err
	}
	return &ev, nil
}
