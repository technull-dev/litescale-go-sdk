// Package protocol is the wire contract between the litescale server and its
// SDKs: the REST types, the authorization calls to the platform's backend
// and their decisions, the device websocket's messages, events and webhook
// signatures. The server imports it, so both sides change together.
package protocol
