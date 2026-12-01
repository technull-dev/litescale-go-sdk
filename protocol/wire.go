package protocol

import (
	"encoding/json"
	"time"
)

// The device protocol: one websocket per device at PathConnect, carrying
// JSON Messages both ways. The device speaks first:
//
//	device                              litescale
//	hello {project_key, credential} ->            (authorize.session)
//	                                <- welcome {peer_id, session_id, limits}
//	                                   or denied {reason}, then close
//	dial {id, to, payload}          ->            (authorize.connection)
//	                                <- dial_ok {id, conn, ice_servers}
//	                                   or dial_error {id, reason}
//	                                   the target gets incoming {conn, from, ice_servers}
//	signal {conn, signal}           <> signal {conn, signal}   (only within conn)
//	established {conn, path}        ->
//	stats {stats: [...]}            ->            (every StatsInterval)
//	close {conn}                    -> the other end gets closed {conn, reason}
//	                                <- closed {conn, reason}   (terminated, peer_left...)
//
// Every connection gets its own WebRTC endpoint on each device, with ICE
// servers (TURN credentials) scoped to that connection, so the relay can
// cap and cut it on its own.
const (
	MsgHello       = "hello"
	MsgWelcome     = "welcome"
	MsgDenied      = "denied"
	MsgDial        = "dial"
	MsgDialOK      = "dial_ok"
	MsgDialError   = "dial_error"
	MsgIncoming    = "incoming"
	MsgSignal      = "signal"
	MsgEstablished = "established"
	MsgStats       = "stats"
	MsgClose       = "close"
	MsgClosed      = "closed"
)

// Device protocol bounds.
const (
	MaxMessage    = 64 << 10
	HelloTimeout  = 10 * time.Second
	StatsInterval = 15 * time.Second
	// ConnectTimeout bounds how long a connection may stay connecting
	// before litescale fails it.
	ConnectTimeout = 45 * time.Second
)

// Message is every message of the device protocol; Type says which fields
// are set.
type Message struct {
	Type string `json:"type"`
	// ID correlates a dial with its dial_ok or dial_error.
	ID string `json:"id,omitempty"`
	// Conn is the connection a message is about.
	Conn string `json:"conn,omitempty"`

	// hello
	ProjectKey string `json:"project_key,omitempty"`
	Credential string `json:"credential,omitempty"`
	Client     string `json:"client,omitempty"` // ClientInfo.String()

	// welcome
	PeerID    string            `json:"peer_id,omitempty"`
	SessionID string            `json:"session_id,omitempty"`
	Metadata  map[string]string `json:"metadata,omitempty"`
	Limits    *SessionLimits    `json:"limits,omitempty"`

	// dial, incoming
	To         string      `json:"to,omitempty"`
	From       string      `json:"from,omitempty"`
	Payload    string      `json:"payload,omitempty"`
	ICEServers []ICEServer `json:"ice_servers,omitempty"`
	// Relay is the connection's relay policy (RelayAllow, RelayNever,
	// RelayAlways), for the device's ICE settings.
	Relay string `json:"relay,omitempty"`

	// signal: a pipe.Signal, moved untouched between the two ends.
	Signal json.RawMessage `json:"signal,omitempty"`

	// established
	Path string `json:"path,omitempty"`

	// stats
	Stats []ConnStats `json:"stats,omitempty"`

	// denied, dial_error, closed
	Reason string `json:"reason,omitempty"`
}

// ConnStats is one connection as one of its ends sees it.
type ConnStats struct {
	Conn          string `json:"conn"`
	Path          string `json:"path"`
	BytesSent     uint64 `json:"bytes_sent"`
	BytesReceived uint64 `json:"bytes_received"`
	RTTMillis     int64  `json:"rtt_ms,omitempty"`
}
