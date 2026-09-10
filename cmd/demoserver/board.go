package main

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"strconv"
	"sync"
	"time"
)

// board pushes snapshots to every open page over server-sent events.
//
// SSE rather than a websocket because the traffic is one-way and SSE reconnects
// by itself: a laptop lid closed and reopened mid-demonstration puts the page
// back without anybody touching it.
type board struct {
	race *race
	log  *slog.Logger

	mu      sync.Mutex
	clients map[chan []byte]struct{}

	wakeCh chan struct{}
}

func newBoard(r *race, log *slog.Logger) *board {
	return &board{
		race: r, log: log,
		clients: map[chan []byte]struct{}{},
		wakeCh:  make(chan struct{}, 1),
	}
}

// wake says something changed. It never blocks, because its caller is the
// ingestion handler and a page nobody is watching must not be able to slow down
// the acceptance of passings.
func (b *board) wake() {
	select {
	case b.wakeCh <- struct{}{}:
	default:
	}
}

// Run coalesces changes into at most one snapshot per interval.
//
// Without this, a batch of two hundred passings would render two hundred
// snapshots and the page would spend the race repainting. The interval is what
// makes a burst — which is exactly what arrives when an outage ends — look like
// a burst rather than a freeze.
func (b *board) Run(ctx context.Context, every time.Duration) {
	t := time.NewTicker(every)
	defer t.Stop()

	dirty := false
	for {
		select {
		case <-ctx.Done():
			return
		case <-b.wakeCh:
			dirty = true
		case <-t.C:
			if !dirty {
				continue
			}
			dirty = false
			b.publish()
		}
	}
}

func (b *board) publish() {
	body, err := json.Marshal(b.race.snapshot())
	if err != nil {
		b.log.Error("encoding the snapshot", "err", err)
		return
	}
	msg := append(append([]byte("data: "), body...), '\n', '\n')

	b.mu.Lock()
	defer b.mu.Unlock()
	for ch := range b.clients {
		// Discard the stale one, then send. A page whose reader has stalled
		// gets the newest snapshot rather than a queue of old ones, and a
		// snapshot is safe to drop precisely because it is whole.
		select {
		case <-ch:
		default:
		}
		select {
		case ch <- msg:
		default:
		}
	}
}

func (b *board) stream(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")

	ch := make(chan []byte, 1)
	b.mu.Lock()
	b.clients[ch] = struct{}{}
	b.mu.Unlock()
	defer func() {
		b.mu.Lock()
		delete(b.clients, ch)
		b.mu.Unlock()
	}()

	// The current state immediately, so a page that opens mid-race is not blank
	// until the next change.
	if body, err := json.Marshal(b.race.snapshot()); err == nil {
		_, _ = w.Write(append(append([]byte("data: "), body...), '\n', '\n'))
		flusher.Flush()
	}

	keep := time.NewTicker(20 * time.Second)
	defer keep.Stop()
	for {
		select {
		case <-r.Context().Done():
			return
		case msg := <-ch:
			if _, err := w.Write(msg); err != nil {
				return
			}
			flusher.Flush()
		case <-keep.C:
			// A comment line. Proxies and laptops close a connection that has
			// been silent, and a quiet stretch between waves is silent.
			if _, err := w.Write([]byte(": keepalive\n\n")); err != nil {
				return
			}
			flusher.Flush()
		}
	}
}

// state is the same snapshot over a plain request, for anyone who would rather
// look at JSON than a page.
func (b *board) state(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(b.race.snapshot())
}

// rows serves the table: a window into the standings, optionally filtered.
//
// A request rather than part of the broadcast, because what it returns is one
// viewer's choice. The snapshot on the stream is identical for everybody and
// stays small; which slice of four hundred runners you are reading, and what
// you typed in the search box, is yours.
func (b *board) rows(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	offset := atoiOr(q.Get("offset"), 0)
	limit := atoiOr(q.Get("limit"), 50)
	if limit < 1 || limit > 500 {
		// Bounded so a mistyped URL cannot ask for a megabyte of table on
		// every tick. 500 is far more than a screen holds.
		limit = 50
	}

	got, total := b.race.rows(q.Get("q"), offset, limit)
	if got == nil {
		got = []standing{}
	}

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"rows":   got,
		"total":  total,
		"offset": offset,
		"limit":  limit,
	})
}

func atoiOr(s string, def int) int {
	n, err := strconv.Atoi(s)
	if err != nil {
		return def
	}
	return n
}
