// Command devserver is the ingestion double: a real HTTP endpoint that takes
// what the relay agent sends, stores it, and shows it. It exists so the whole
// loop can be watched rather than asserted.
//
// It is not a server. It keeps everything in memory, it has one shared key, and
// later it grows a fault-injection API whose entire purpose is to misbehave. It
// refuses to listen anywhere but loopback for that reason.
package main

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"time"
)

// envAPIKey is the same variable the agent reads, so one export configures both
// ends of the demo and neither can drift from the other.
const envAPIKey = "ALUMIA_UPLOAD_API_KEY"

func main() {
	addr := flag.String("addr", "127.0.0.1:8099", "loopback address to listen on")
	flag.Parse()

	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))

	if err := run(*addr, log); err != nil {
		log.Error("devserver stopped", "err", err)
		os.Exit(1)
	}
}

func run(addr string, log *slog.Logger) error {
	if err := loopbackOnly(addr); err != nil {
		return err
	}

	key, generated := apiKey()
	if generated {
		log.Warn("no "+envAPIKey+" set, generated one for this run", "key", key)
	}

	mem := newMemory()
	mux, _ := newMux(mem, key, log)

	srv := &http.Server{
		Addr:    addr,
		Handler: mux,
		// Long enough that a slow client is not mistaken for a stuck one, short
		// enough that a stuck one does not hold a connection for ever.
		//
		// There is deliberately no WriteTimeout. The board is a server-sent
		// event stream that stays open for the length of a race, and a
		// WriteTimeout would cut it at that interval — the page would go dark
		// on a working server, reconnect, and do it again, which reads exactly
		// like the fault the drills are meant to be showing.
		ReadHeaderTimeout: 10 * time.Second,
	}
	log.Info("listening", "board", "http://"+addr+"/", "ingest", "POST http://"+addr+ingestPath)

	if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

// newMux is the routing table, and it exists as its own function so the tests
// reach the real one.
//
// A test that builds its own mux tests its own mux. The path would then live in
// two places, and a typo in this one would 404 at the demo with every test
// still green.
func newMux(mem *memory, key string, log *slog.Logger) (*http.ServeMux, *board) {
	fs := &faults{}
	b := newBoard(mem, fs)

	mux := http.NewServeMux()
	// The method belongs in the pattern, so the mux answers 405 and sets Allow
	// without the handler having to.
	mux.Handle("POST "+ingestPath, &ingester{
		mem: mem, board: b, faults: fs, key: key, log: log, maxBody: defaultMaxBody,
	})

	// The board is deliberately unauthenticated and deliberately read-only. It
	// is reachable from loopback and nowhere else, and the alternative — a
	// second credential to paste before you can watch anything — is the kind of
	// friction that ends with somebody turning the check off.
	mux.HandleFunc("GET /{$}", b.page)
	mux.HandleFunc("GET /api/state", b.state)
	mux.HandleFunc("GET /api/ids", b.ids)

	// The reconciliation contract, alongside the ingest path rather than under
	// /api, because it is something the real server has to implement and the
	// rest of /api is this double's own furniture.
	mux.HandleFunc("GET "+ingestPath+"/ids", b.ids)
	mux.HandleFunc("GET /events", b.stream)

	// The one endpoint here that changes what the server does, and the reason
	// loopbackOnly stopped being prudence and became the only control there is.
	mux.HandleFunc("POST /api/fault", faultHandler(fs, b))
	return mux, b
}

// ingestPath is where the agent posts. One constant, so main, the log line and
// the tests cannot disagree about it.
const ingestPath = "/v1/passings"

// loopbackOnly refuses to start on an address anything else can reach.
//
// This program has one shared key, keeps everything in memory, and is about to
// grow an endpoint whose only job is to make it fail on demand. Every one of
// those is fine on a developer's machine and none of them is fine anywhere
// else, and "we would never deploy it" is not a control. The agent already
// takes the same line about plain HTTP, so this is the same rule pointing the
// other way.
//
// An empty host is the trap worth naming: ":8099" is not shorthand for
// localhost, it is every interface the machine has.
func loopbackOnly(addr string) error {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf("addr %q: %w", addr, err)
	}
	if host == "" {
		return fmt.Errorf("addr %q listens on every interface; use 127.0.0.1", addr)
	}
	if host == "localhost" {
		return nil
	}
	ip := net.ParseIP(host)
	if ip == nil {
		return fmt.Errorf("addr %q: %q is not an IP address or localhost", addr, host)
	}
	if !ip.IsLoopback() {
		return fmt.Errorf("addr %q is not loopback; devserver is a development tool", addr)
	}
	return nil
}

// apiKey prefers the environment and invents one otherwise.
//
// Inventing beats defaulting to empty, which would mean a server with the
// authorisation check switched off and nothing saying so — and the agent's
// bearer token would then never be checked by anything, which is the one thing
// this double is here to prevent.
func apiKey() (key string, generated bool) {
	if k := os.Getenv(envAPIKey); k != "" {
		return k, false
	}
	b := make([]byte, 16)
	rand.Read(b)
	return "dev-" + hex.EncodeToString(b), true
}
