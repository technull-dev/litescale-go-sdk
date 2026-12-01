# litescale Go SDK

[![Go Reference](https://pkg.go.dev/badge/litescale.io/sdk.svg)](https://pkg.go.dev/litescale.io/sdk)

Peer-to-peer connections between your users' devices, with **your backend as
the only authority**. litescale stores no users: when a device connects, it
asks your backend who it is; when a device dials another, it asks your backend
whether they may connect, now. Devices get plain `net.Conn`s, direct when the
network allows it and through litescale's relay when it does not.

```sh
go get litescale.io/sdk
```

Requires Go 1.27 or later.

## How it fits together

| Where | Holds | Uses |
|---|---|---|
| Your backend | the project's **secret key** (`sk_...`) | `litescale.Client`: one `Handler` answering litescale, plus list and terminate |
| Each device | the project's **publishable key** (`pk_...`, public) and **your own credential** (your JWT, session token) | `litescale.Node`: `Connect`, `Dial`, `Listen` |

```
device ──hello {pk, your credential}──▶ litescale ──authorize.session──▶ your backend
device ──dial "user_7"────────────────▶ litescale ──authorize.connection─▶ your backend
device ◀═════════ direct (or relayed) net.Conn ═════════▶ device
                                         litescale ──events──▶ your backend
```

No answer from your backend is a deny: litescale fails closed.

## Your backend

```go
client := litescale.NewClient(os.Getenv("LITESCALE_SECRET_KEY"))

http.Handle("/litescale", client.Handler(litescale.Hooks{
	// A device connects: who is it? Name the peer and set its limits.
	AuthorizeSession: func(ctx context.Context, r *litescale.SessionRequest) litescale.SessionDecision {
		user, err := auth.Verify(r.Credential) // whatever your app gave the device
		if err != nil {
			return litescale.DenySession("not logged in")
		}
		d := litescale.AllowSession(user.ID)
		d.Limits = litescale.SessionLimits{MaxConnections: 8, RelayBandwidth: 1 << 20}
		return d
	},
	// A device dials another: may they connect, now?
	AuthorizeConnection: func(ctx context.Context, r *litescale.ConnectionRequest) litescale.ConnectionDecision {
		if !friends(r.From, r.To) {
			return litescale.DenyConnection("not friends")
		}
		return litescale.AllowConnection()
	},
	// After the fact: signed, retried until a 2xx, possibly repeated.
	OnEvent: func(ctx context.Context, ev *litescale.Event) {
		log.Println(ev.Type, ev.Data.ConnID, ev.Data.Path, ev.Data.Reason)
	},
}))

// Once: tell litescale where to ask, and where to send events.
url := "https://api.example.com/litescale"
client.UpdateProject(ctx, litescale.UpdateProject{AuthURL: &url})
client.CreateWebhook(ctx, url)
```

The Handler checks every request's Ed25519 signature (it fetches and caches
litescale's public keys) and that it is for your project.

At any moment:

```go
live, _ := client.Connections(ctx, "user_42")    // direct or relayed, bytes, rate, RTT
client.TerminateConnection(ctx, live[0].ID)      // both devices close it; relayed traffic stops at once
client.TerminateSession(ctx, "user_42")          // disconnect a device (it may reconnect: asked again)
closed, _ := client.ClosedConnections(ctx, "", 100)
```

## A device

```go
node, err := litescale.Connect(ctx,
	litescale.ProjectKey("pk_..."),
	litescale.Credential(func(ctx context.Context) (string, error) {
		return app.SessionToken(ctx) // asked again on every reconnect
	}),
)

conn, err := node.Dial(ctx, "user_7", litescale.WithPayload("room-42"))
switch {
case errors.Is(err, litescale.ErrDenied):      // your backend said no
case errors.Is(err, litescale.ErrPeerOffline): // user_7 has no session
}

ln, _ := node.Listen() // the other side: a net.Listener
in, _ := ln.Accept()
```

A `*litescale.Conn` is a `net.Conn` (so `net/http`, gRPC, TLS work over it),
plus `ID()`, `Peer()`, `Path()` (`direct` or `relayed`), `Payload()`,
`Done()` and `Err()` (`ErrTerminated` when your backend ended it). Every dial
is a new question to your backend: to talk again after a connection closes,
the initiator dials again.

The node reconnects by itself (with a fresh credential) when its session
drops, and reports telemetry; `WithAllowPeer` adds the device's own filter on
inbound connections.

## Limits, set by your backend

| Field | On | Effect |
|---|---|---|
| `MaxConnections` | session | connections open at once, dialed and accepted |
| `RelayBandwidth` | session, connection | bytes/s per direction on relayed traffic; direct is never limited |
| `Relay` | session, connection | `RelayAllow` (default), `RelayNever` (direct only), `RelayAlways` (hide addresses) |

A connection's decision can only tighten its sessions' limits.

## Events

`session.started`, `session.ended`, `connection.established`,
`connection.failed`, `connection.status` (every project interval, and at once
when the path changes), `connection.closed`. Dedupe by `ev.ID`; keep the
highest `ev.Data.Seq` per session or connection.

## Packages

| Import | Contents |
|---|---|
| `litescale.io/sdk` | `Client` (backend), `Handler`, `Node` and `Conn` (devices) |
| `litescale.io/sdk/protocol` | the wire contract: authorization calls and decisions, the device protocol, events, signatures |

## Versioning

Releases are tagged `vX.Y.Z` in this repository; `litescale.Version` holds
the current one. Before v1, minor versions may change the API: v0.2.0 moved
authority to your backend (no more peers, groups or peer tokens).

## License

Apache License 2.0. See [LICENSE](LICENSE).
