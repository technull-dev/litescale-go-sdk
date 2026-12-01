// Package litescale connects the devices of any platform peer to peer, with
// the platform's own backend as the only authority on who may connect.
//
// litescale stores no users. When a device connects, litescale asks the
// backend who it is (AuthorizeSession); when it dials another device,
// litescale asks the backend whether they may connect, now
// (AuthorizeConnection). The backend answers through one http.Handler:
//
//	client := litescale.NewClient(os.Getenv("LITESCALE_SECRET_KEY"))
//	http.Handle("/litescale", client.Handler(litescale.Hooks{
//		AuthorizeSession: func(ctx context.Context, r *litescale.SessionRequest) litescale.SessionDecision {
//			user, err := auth.Verify(r.Credential) // your own credential
//			if err != nil {
//				return litescale.DenySession("not logged in")
//			}
//			return litescale.AllowSession(user.ID)
//		},
//		AuthorizeConnection: func(ctx context.Context, r *litescale.ConnectionRequest) litescale.ConnectionDecision {
//			if !friends(r.From, r.To) {
//				return litescale.DenyConnection("not friends")
//			}
//			return litescale.AllowConnection()
//		},
//		OnEvent: func(ctx context.Context, ev *litescale.Event) { ... },
//	}))
//
// A device connects with the project's publishable key and the credential
// your app gave it, and gets net.Conns to other devices, direct when the
// network allows it and through litescale's relay when it does not:
//
//	node, err := litescale.Connect(ctx,
//		litescale.ProjectKey("pk_..."),
//		litescale.Credential(func(ctx context.Context) (string, error) { return app.Token(ctx) }))
//	conn, err := node.Dial(ctx, "user_7") // asks your backend first
//	ln, err := node.Listen()              // the other side: ln.Accept()
//
// The backend sees and controls everything: litescale sends signed events
// (session.started, connection.established, connection.status,
// connection.closed...), and Client lists sessions and connections and
// ends any of them (TerminateConnection, TerminateSession). Nothing is
// reusable: every Dial is a new question to the backend.
package litescale
