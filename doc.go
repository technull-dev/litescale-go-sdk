// Package litescale connects the devices of any platform peer to peer.
//
// A platform's backend holds the secret key and uses a Client: it creates a
// peer for each device or user session, puts peers that may talk to each
// other in a group, and mints short-lived tokens for its devices.
//
//	c := litescale.NewClient(os.Getenv("LITESCALE_SECRET_KEY"))
//	peer, err := c.CreatePeer(ctx, litescale.CreatePeerParams{
//		Metadata: map[string]string{"user_id": user.ID},
//		Groups:   []string{"team_42"},
//	})
//	tok, err := c.CreateToken(ctx, peer.ID, 24*time.Hour)
//
// A device connects with its token and gets net.Conns to the other peers,
// direct when the network allows it and through litescale's TURN relay
// when it does not:
//
//	node, err := litescale.Connect(ctx, litescale.WithToken(tok.Token))
//	ln, err := node.Listen()            // net.Listener
//	conn, err := node.Dial(ctx, otherID) // net.Conn
//
// litescale tells the backend when a peer comes online or goes offline by
// webhook; Client.ParseWebhook checks that litescale signed it, with
// litescale's public keys, which it fetches and caches itself.
package litescale
