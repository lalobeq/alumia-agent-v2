package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"
)

// demoserver stands in for the Alumia web server when there is no Alumia web
// server to talk to: for developing against something that looks like the real
// thing, and for showing the agent to somebody who has not seen it work.
//
// It is not devserver. devserver is a double, built to be stricter than the
// real server so that it finds bugs; this is a stand-in, built to be forgiving
// so that it finds none. Two programs with opposite jobs, deliberately not one
// program with a flag.
//
// It is not the real server either, and the difference that matters is that
// everything here is in memory. Stop it and the race is gone.

const envAPIKey = "ALUMIA_UPLOAD_API_KEY"

func main() {
	var (
		addr    = flag.String("addr", "127.0.0.1:8099", "address to listen on")
		name    = flag.String("race", "Alumia Race Test", "the name shown on the page")
		matList = flag.String("mats", "START,5KM,10KM,HALF,30KM,FINISH", "the mats, in course order")
		gunAt   = flag.String("gun", "", "official start as hh:mm:ss; empty means chip times only")
		every   = flag.Duration("refresh", 500*time.Millisecond, "how often the page may repaint")
		open    = flag.Bool("open", false, "serve on a non-loopback address")
		list    = flag.String("startlist", "", "CSV of bib,name[,category]; invented names if empty")
	)
	flag.Parse()

	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
	if err := run(*addr, *name, *matList, *gunAt, *list, *every, *open, log); err != nil {
		log.Error("demoserver stopped", "err", err)
		os.Exit(1)
	}
}

func run(addr, name, matList, gunAt, list string, every time.Duration, open bool, log *slog.Logger) error {
	// Loopback unless asked, the same rule the agent's own status page follows.
	// The page shows live race data, and a demonstration laptop on a venue's
	// wifi would otherwise publish it to everyone there with nothing saying so.
	// A demo often does want a second machine watching, so this is permission
	// rather than a prohibition.
	if !open {
		if err := loopbackOnly(addr); err != nil {
			return err
		}
	}

	mats := splitMats(matList)
	if len(mats) == 0 {
		return errors.New("-mats needs at least one mat")
	}

	var gun time.Duration
	if gunAt != "" {
		g, err := parseTimeOfDay(gunAt)
		if err != nil {
			return fmt.Errorf("-gun: %w", err)
		}
		gun = g
	}

	key, generated := apiKey()
	if generated {
		log.Warn("no "+envAPIKey+" set, generated one for this run", "key", key)
	}

	entrants := startList()
	if list != "" {
		loaded, err := loadStartList(list)
		if err != nil {
			return fmt.Errorf("-startlist: %w", err)
		}
		entrants = loaded
		log.Info("start list loaded", "file", list, "entrants", len(entrants))
	}

	r := newRace(name, mats, gun, entrants)
	b := newBoard(r, log)
	o := &outage{log: log}

	mux := http.NewServeMux()
	// One ingester for both routes. The second one used to be built inline for
	// the ids handler, with no board in it — harmless, because ids does not
	// touch the board, and exactly the shape of a nil dereference waiting for
	// somebody to add a line to it.
	in := &ingester{race: r, board: b, outage: o, key: key, log: log}
	mux.Handle("POST /v1/passings", in)
	mux.HandleFunc("GET /v1/passings/ids", in.ids)
	mux.HandleFunc("GET /{$}", page)
	mux.HandleFunc("GET /api/state", b.state)
	// The table: a window into the standings, optionally filtered. Search and
	// paging are one endpoint because they are one operation — see race.rows.
	mux.HandleFunc("GET /api/rows", b.rows)
	mux.HandleFunc("GET /events", b.stream)
	// Deliberately not linked from the results page. See outage.go.
	mux.HandleFunc("/control", o.control)

	srv := &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
		// No WriteTimeout: /events is a stream that stays open for the length
		// of a race, and a write timeout would cut it at that interval.
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	go b.Run(ctx, every)

	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("listening on %s: %w", addr, err)
	}
	log.Info("demoserver", "race", name, "mats", mats,
		"results", "http://"+ln.Addr().String()+"/",
		"presenter", "http://"+ln.Addr().String()+"/control")

	go func() {
		<-ctx.Done()
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdown)
	}()

	if err := srv.Serve(ln); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

func splitMats(s string) []string {
	var out []string
	for _, m := range strings.Split(s, ",") {
		if m = strings.TrimSpace(m); m != "" {
			out = append(out, m)
		}
	}
	return out
}

func loopbackOnly(addr string) error {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf("%q is not host:port: %w", addr, err)
	}
	if host == "" {
		return fmt.Errorf("%q listens on every interface; pass -open if you mean it", addr)
	}
	if host == "localhost" || net.ParseIP(host).IsLoopback() {
		return nil
	}
	return fmt.Errorf("%q is not loopback; pass -open if you mean it", addr)
}

// apiKey matches devserver's behaviour so the two are interchangeable in a
// config file: the same variable the agent reads, or one generated and printed.
func apiKey() (key string, generated bool) {
	if k := os.Getenv(envAPIKey); k != "" {
		return k, false
	}
	b := make([]byte, 16)
	_, _ = rand.Read(b)
	return "demo-" + hex.EncodeToString(b), true
}
