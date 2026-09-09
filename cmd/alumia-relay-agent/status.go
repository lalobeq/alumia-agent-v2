package main

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"time"
)

//go:embed status.html
var statusHTML []byte

// statusServer answers "is it working?" for whoever is standing there.
type statusServer struct {
	h       *health
	agentID string
	log     *slog.Logger
	srv     *http.Server
	ln      net.Listener
}

// bindStatus starts the page, and never stops the relay from starting.
//
// This is the leniency the plan settled on 29 Aug, applied where it was meant
// to be: at validate time a human has the file open and every problem is
// reported at once, but at runtime nobody is watching and a passing is worth
// more than a feature. A status page that cannot bind — the port taken by
// something else on a machine nobody controls — is a line in the log, not a
// reason to stop relaying. Refusing to start here would mean losing a race
// because a diagnostic could not open a socket.
func bindStatus(cfg statusConfig, h *health, log *slog.Logger) *statusServer {
	if cfg.Listen == "" {
		log.Info("the status page is switched off (status.listen is empty)")
		return nil
	}

	s := &statusServer{h: h, agentID: cfg.AgentID, log: log}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", s.page)
	mux.HandleFunc("GET /api/status", s.json)

	ln, err := net.Listen("tcp", cfg.Listen)
	if err != nil {
		log.Error("the status page could not bind; relaying anyway",
			"listen", cfg.Listen, "err", err)
		return nil
	}
	s.ln = ln
	s.srv = &http.Server{Handler: mux, ReadHeaderTimeout: 10 * time.Second}

	log.Info("status page", "url", "http://"+ln.Addr().String()+"/")
	return s
}

type statusConfig struct {
	Listen  string
	AgentID string
}

// Serve runs until ctx ends. A nil server is one that was switched off or could
// not bind, and running it is a no-op rather than a special case at the call
// site.
func (s *statusServer) Serve(ctx context.Context) {
	if s == nil {
		return
	}
	defer context.AfterFunc(ctx, func() { s.srv.Close() })()

	if err := s.srv.Serve(s.ln); !errors.Is(err, http.ErrServerClosed) {
		s.log.Error("the status page stopped; relaying continues", "err", err)
	}
}

// Addr is where the page actually is, which is not always where it was asked to
// be: a test asks for port 0.
func (s *statusServer) Addr() string {
	if s == nil || s.ln == nil {
		return ""
	}
	return s.ln.Addr().String()
}

func (s *statusServer) page(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Write(statusHTML)
}

// json is the same reading as the page, for the health ping, for CI, and for
// anyone who would rather ask with curl than open a browser.
func (s *statusServer) json(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	json.NewEncoder(w).Encode(s.h.view(s.agentID, time.Now()))
}
