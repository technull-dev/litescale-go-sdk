package protocol

import (
	"encoding/json"
	"strings"
)

// The gundb soul layout. Every soul litescale serves starts with "ls/".
//
//	ls/peer/<peer>   {status, at}                 written by the server only
//	ls/sig/<peer>    <from>:<signal id> → Envelope written by senders, read and deleted by <peer>
const (
	PeerPrefix   = "ls/peer/"
	SignalPrefix = "ls/sig/"
)

func PeerSoul(peer string) string   { return PeerPrefix + peer }
func SignalSoul(peer string) string { return SignalPrefix + peer }

// Presence status values.
const (
	StatusOnline  = "online"
	StatusOffline = "offline"
)

// PeerState is the node at ls/peer/<peer>.
type PeerState struct {
	Status string `json:"status"`
	At     int64  `json:"at"` // unix ms
}

// SignalField is the mailbox field a signal from `from` with id is stored at.
func SignalField(from, id string) string { return from + ":" + id }

// SenderOf returns the sender encoded in a mailbox field.
func SenderOf(field string) string {
	from, _, _ := strings.Cut(field, ":")
	return from
}

// ValidPeerID reports whether id can appear in a soul and a mailbox field.
func ValidPeerID(id string) bool {
	return id != "" && len(id) <= 64 && !strings.ContainsAny(id, ":/")
}

// Envelope is a mailbox value: a pipe.Signal and when it was sent. Signal
// stays raw so this package does not depend on pipe.
type Envelope struct {
	T int64           `json:"t"` // unix ms
	S json.RawMessage `json:"s"`
}
