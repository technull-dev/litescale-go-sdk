// The chat's backend: it holds the secret key, gives clients a login token,
// and tells litescale who they are and that anyone may talk to anyone.
//
//	LITESCALE_SECRET_KEY=sk_... go run ./examples/chat/server -public https://chat.example.com
package main

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"strings"

	litescale "litescale.io/sdk"
)

var secret = os.Getenv("LITESCALE_SECRET_KEY")

// token is "name.signature": the client can show it, but not forge it.
func token(name string) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(name))
	return name + "." + hex.EncodeToString(mac.Sum(nil))
}

func main() {
	addr := flag.String("addr", ":9000", "listen address")
	public := flag.String("public", "http://localhost:9000", "URL litescale reaches this server at")
	server := flag.String("litescale", litescale.DefaultBaseURL, "litescale server")
	flag.Parse()
	if secret == "" {
		log.Fatal("set LITESCALE_SECRET_KEY")
	}

	client := litescale.NewClient(secret, litescale.WithBaseURL(*server))

	// Tell litescale where to ask us.
	authURL := *public + "/litescale"
	if _, err := client.UpdateProject(context.Background(), litescale.UpdateProject{AuthURL: &authURL}); err != nil {
		log.Fatal(err)
	}

	// Clients log in here: GET /login?name=alice -> a token.
	http.HandleFunc("GET /login", func(w http.ResponseWriter, r *http.Request) {
		name := r.URL.Query().Get("name")
		if name == "" || strings.Contains(name, ".") {
			http.Error(w, "need ?name=", http.StatusBadRequest)
			return
		}
		fmt.Fprint(w, token(name))
	})

	// litescale asks here.
	http.Handle("/litescale", client.Handler(litescale.Hooks{
		AuthorizeSession: func(ctx context.Context, r *litescale.SessionRequest) litescale.SessionDecision {
			name, _, _ := strings.Cut(r.Credential, ".")
			if r.Credential != token(name) {
				return litescale.DenySession("bad token")
			}
			log.Printf("%s connected", name)
			return litescale.AllowSession(name)
		},
		AuthorizeConnection: func(ctx context.Context, r *litescale.ConnectionRequest) litescale.ConnectionDecision {
			log.Printf("%s -> %s", r.From, r.To)
			return litescale.AllowConnection()
		},
	}))

	log.Printf("listening on %s, litescale asks %s", *addr, authURL)
	log.Fatal(http.ListenAndServe(*addr, nil))
}
