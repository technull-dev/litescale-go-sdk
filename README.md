# litescale Go SDK

[![Go Reference](https://pkg.go.dev/badge/litescale.io/sdk.svg)](https://pkg.go.dev/litescale.io/sdk)

Peer-to-peer connections between the devices of your platform. Your backend
creates peers and mints tokens; your devices connect with a token and get
plain `net.Conn`s to each other, direct when the network allows it and
through litescale's TURN relay when it does not.

```sh
go get litescale.io/sdk
```

Requires Go 1.27 or later.

## How it fits together

| Where | Holds | Uses |
|---|---|---|
| Your backend | the project's **secret key** (`sk_...`) | `litescale.Client`: peers, groups, tokens, webhooks |
| Each device | a short-lived **peer token** from your backend | `litescale.Node`: `Dial`, `Listen`, presence |

Peers can only reach peers they share a **group** with. The secret key never
leaves your servers.

## Backend: create peers and tokens

```go
package main

import (
	"context"
	"os"
	"time"

	"litescale.io/sdk"
)

func main() {
	ctx := context.Background()
	c := litescale.NewClient(os.Getenv("LITESCALE_SECRET_KEY"))

	// One peer per device or user session. Metadata comes back with the
	// peer and in its webhook events.
	peer, err := c.CreatePeer(ctx, litescale.CreatePeerParams{
		Metadata: map[string]string{"user_id": "u_123"},
		Groups:   []string{"team_42"},
	})
	if err != nil {
		panic(err)
	}

	// Hand this token to the device (1 minute to 7 days; 0 means 24h).
	tok, err := c.CreateToken(ctx, peer.ID, 24*time.Hour)
	if err != nil {
		panic(err)
	}
	_ = tok.Token
}
```

Groups can change at any time with `AddToGroup`, `RemoveFromGroup` and
`GroupPeers`. API errors match `ErrUnauthorized`, `ErrNotFound`, `ErrInvalid`
and `ErrPlanLimit` with `errors.Is`.

## Device: connect to other peers

```go
node, err := litescale.Connect(ctx, litescale.WithToken(token))
if err != nil {
	return err
}
defer node.Close()

// Accept connections from peers in your groups.
ln, err := node.Listen() // net.Listener
go func() {
	for {
		conn, err := ln.Accept() // net.Conn
		if err != nil {
			return
		}
		go handle(conn)
	}
}()

// Or dial one.
conn, err := node.Dial(ctx, otherPeerID) // net.Conn
```

Because these are ordinary `net.Conn`s and a `net.Listener`, anything built
on them works peer to peer: `http.Serve(ln, mux)`, gRPC, your own protocol.

Devices that run longer than one token lives should fetch fresh tokens from
your backend:

```go
node, err := litescale.Connect(ctx, litescale.WithTokenSource(
	litescale.TokenFunc(func(ctx context.Context) (string, error) {
		return fetchTokenFromMyBackend(ctx)
	}),
))
```

The node asks for a new token before the current one expires and on every
reconnect, and keeps open connections across TURN credential rotations.

Other things a `Node` does:

- `node.Presence(ctx, peerID)` and `node.Watch(peerID, fn)`: whether a peer is online.
- `node.Links()`: open connections and whether each is direct or relayed.
- Options: `WithAllowPeer` (filter inbound peers), `WithRelayOnly`,
  `WithDialTimeout`, `WithLogger`, `WithServer` (self-hosted server).

## Webhooks: presence on your backend

litescale tells your backend when a peer comes online or goes offline. Every
webhook is signed with litescale's Ed25519 key; `ParseWebhook` fetches and
caches the public keys, checks the signature and that the event belongs to
your project:

```go
// Register once: c.CreateWebhook(ctx, "https://example.com/litescale",
//	litescale.EventPeerOnline, litescale.EventPeerOffline)

http.HandleFunc("/litescale", func(w http.ResponseWriter, r *http.Request) {
	ev, err := c.ParseWebhook(r)
	if err != nil {
		http.Error(w, "bad signature", http.StatusBadRequest)
		return
	}
	switch ev.Type {
	case litescale.EventPeerOnline:
		// ev.Data.PeerID, ev.Data.Metadata
	case litescale.EventPeerOffline:
	}
	w.WriteHeader(http.StatusNoContent)
})
```

Events can arrive more than once or out of order: keep the highest
`ev.Data.Seq` per peer and ignore lower ones. Key rotations are handled by
the SDK. Call `c.LoadWebhookKeys(ctx)` at startup to fetch keys early.

## Packages

| Import | Contents |
|---|---|
| `litescale.io/sdk` | `Client`, `Node`, webhooks, token sources |
| `litescale.io/sdk/protocol` | the wire contract with the server: API types, peer token claims, webhook signatures |

## Versioning

Releases are tagged `vX.Y.Z` in this repository; `litescale.Version` holds
the current one. Before v1, minor versions may change the API.

## License

Apache License 2.0. See [LICENSE](LICENSE).
