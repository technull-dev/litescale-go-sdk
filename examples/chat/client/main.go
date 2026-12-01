// The chat's client: it logs in to the chat server, connects to litescale
// with the project's pk and that token, and chats with one other client.
// One waits, the other calls:
//
//	go run ./examples/chat/client -pk pk_... -name bob
//	go run ./examples/chat/client -pk pk_... -name alice -to bob
package main

import (
	"bufio"
	"context"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"

	litescale "litescale.io/sdk"
)

func main() {
	pk := flag.String("pk", "", "the project's publishable key (pk_...)")
	name := flag.String("name", "", "your name")
	to := flag.String("to", "", "who to call (leave empty to wait for a call)")
	server := flag.String("server", "http://localhost:9000", "the chat server")
	ls := flag.String("litescale", litescale.DefaultBaseURL, "litescale server")
	flag.Parse()
	if *pk == "" || *name == "" {
		log.Fatal("need -pk and -name")
	}
	ctx := context.Background()

	// 1. Log in to the chat server: it gives us a token.
	resp, err := http.Get(*server + "/login?name=" + url.QueryEscape(*name))
	if err != nil {
		log.Fatal(err)
	}
	tok, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		log.Fatalf("login: %s", tok)
	}

	// 2. Connect to litescale with the pk and the token.
	node, err := litescale.Connect(ctx,
		litescale.WithServer(*ls),
		litescale.ProjectKey(*pk),
		litescale.StaticCredential(string(tok)))
	if err != nil {
		log.Fatal(err)
	}
	defer node.Close()

	// 3. Call someone, or wait for a call.
	var conn net.Conn
	if *to != "" {
		conn, err = node.Dial(ctx, *to)
	} else {
		fmt.Println("waiting for a call...")
		ln, _ := node.Listen()
		conn, err = ln.Accept()
	}
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("connected. type and press enter.")

	// 4. Chat: their lines to the screen, ours to them.
	go func() {
		lines := bufio.NewScanner(conn)
		for lines.Scan() {
			fmt.Println(">", lines.Text())
		}
		fmt.Println("they left")
		os.Exit(0)
	}()
	lines := bufio.NewScanner(os.Stdin)
	for lines.Scan() {
		fmt.Fprintln(conn, lines.Text())
	}
}
