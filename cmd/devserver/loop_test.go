package main

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lalobeq/alumia-agent-v2/internal/protocol"
	"github.com/lalobeq/alumia-agent-v2/internal/store"
	"github.com/lalobeq/alumia-agent-v2/internal/upload"
)

// This file is the only place the two halves of the contract meet, and it is
// why the server's types were written out by hand instead of imported. The
// server side of the wire was written from the documented shape; the agent side
// encodes from its own struct. If they agree here, that is evidence. If the
// server had imported upload.Payload they would agree by construction and this
// test would be worth nothing.

const settle = 5 * time.Second

func agentStore(t *testing.T, recs ...protocol.Record) *store.Store {
	t.Helper()
	s, err := store.Open(filepath.Join(t.TempDir(), "outbox.db"))
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() { s.Close() })
	for i, r := range recs {
		if _, err := s.Append(context.Background(), "10KM", protocol.FuncPassing, []protocol.Record{r}, nil); err != nil {
			t.Fatalf("Append %d: %v", i, err)
		}
		time.Sleep(time.Millisecond) // so the claim order is the append order
	}
	return s
}

func passing(c string) protocol.Record {
	return protocol.Record{"c": c, "t": "13:11:30.904", "d": "120606"}
}

func sender(t *testing.T, srv string, key string) *upload.HTTPSender {
	t.Helper()
	h, err := upload.NewHTTPSender(upload.HTTPConfig{
		Endpoint: srv + ingestPath,
		APIKey:   key,
		Timeout:  2 * time.Second,
		Attempts: 3,
		RetryMin: 5 * time.Millisecond,
		RetryMax: 50 * time.Millisecond,
	}, quietLog())
	if err != nil {
		t.Fatalf("NewHTTPSender: %v", err)
	}
	return h
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(settle)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("%s did not happen within %v", what, settle)
}

func pending(t *testing.T, s *store.Store) int {
	t.Helper()
	n, err := s.Pending(context.Background())
	if err != nil {
		t.Fatalf("Pending: %v", err)
	}
	return n
}

func quarantined(t *testing.T, s *store.Store) int {
	t.Helper()
	n, err := s.Quarantined(context.Background())
	if err != nil {
		t.Fatalf("Quarantined: %v", err)
	}
	return n
}

// The contract holds. Nothing here asserts a shape — the agent encodes, the
// server decodes with unknown fields refused, and the passing comes out the
// other end with its fields intact.
func TestTheAgentsPayloadIsReadableByAnIndependentReader(t *testing.T) {
	srv, mem := newServer(t)
	st := agentStore(t, passing("0000041"))

	u := mustUploader(t, st, sender(t, srv.URL, testKey), "venue-42", 10, 20*time.Millisecond, time.Millisecond, 10*time.Millisecond, quietLog())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go u.Run(ctx, upload.NewWake())

	waitFor(t, "the passing to arrive", func() bool { return mem.snapshot().Stored == 1 })

	got := mem.latest(1)[0]
	if got.Location != "10KM" || got.Type != typePassing {
		t.Errorf("arrived as %+v", got)
	}
	if got.Record["c"] != "0000041" || got.Record["d"] != "120606" {
		t.Errorf("the vendor's keys did not survive the trip: %v", got.Record)
	}
	if got.Received.IsZero() {
		t.Errorf("no received_at")
	}
	if got.ID != store.EventID("10KM", protocol.FuncPassing, passing("0000041")) {
		t.Errorf("id %q is not the outbox's identity for this record", got.ID)
	}
	// Waited for, not checked once. The server stores the passing before it
	// answers, and the agent marks it delivered only after the answer comes
	// back, so the line above can be true while this is not yet. On Windows,
	// 20 Nov 2026, it was checked inside that gap and failed.
	waitFor(t, "the outbox to mark it delivered", func() bool { return pending(t, st) == 0 })
}

// The headline drill, end to end over real HTTP: one passing the server will
// never accept, seven that are fine. The seven have to arrive and the one has
// to end up quarantined — the agent finding it by halving, with nothing in the
// answer but a status and a sentence.
func TestAPoisonedPassingIsQuarantinedAndTheRestArrive(t *testing.T) {
	srv, mem := newServer(t)

	recs := make([]protocol.Record, 0, 8)
	for i := range 8 {
		r := passing("000004" + string(rune('0'+i)))
		if i == 5 {
			// A Passing with no chip code. Nothing on the agent's side objects
			// to it — the relay does not interpret what it carries — and the
			// server will not take it at any price.
			delete(r, "c")
		}
		recs = append(recs, r)
	}
	st := agentStore(t, recs...)
	poison := store.EventID("10KM", protocol.FuncPassing, recs[5])

	u := mustUploader(t, st, sender(t, srv.URL, testKey), "venue-42", 8, 20*time.Millisecond, time.Millisecond, 10*time.Millisecond, quietLog())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go u.Run(ctx, upload.NewWake())

	waitFor(t, "the queue to clear", func() bool { return pending(t, st) == 0 })

	if n := quarantined(t, st); n != 1 {
		t.Fatalf("quarantined %d, want exactly the poisoned passing", n)
	}
	q, err := st.Quarantines(context.Background(), 10)
	if err != nil {
		t.Fatalf("Quarantines: %v", err)
	}
	if q[0].ID != poison {
		t.Errorf("quarantined %q, want the poisoned one %q", q[0].ID, poison)
	}
	// The reason travelled from the server's handler into the outbox, which is
	// the only explanation whoever finds this row will ever get.
	if !strings.Contains(q[0].Reason, "chip code") {
		t.Errorf("the quarantine reason does not say why: %q", q[0].Reason)
	}

	if got := mem.snapshot(); got.Stored != 7 {
		t.Errorf("the server stored %d passings, want the 7 that were good: %+v", got.Stored, got)
	}
}

// A wrong key must quarantine nothing. This is the failure mode that would have
// made bisection worse than the problem it solves.
// mustUploader is upload.New for a test that means to build a working one.
func mustUploader(t *testing.T, st *store.Store, send upload.Sender, agentID string, batch int,
	wait, retryMin, retryMax time.Duration, log *slog.Logger) *upload.Uploader {
	t.Helper()
	u, err := upload.New(st, send, agentID, batch, wait, retryMin, retryMax, log)
	if err != nil {
		t.Fatalf("upload.New: %v", err)
	}
	return u
}

func TestAWrongKeyStopsEverythingAndDiscardsNothing(t *testing.T) {
	srv, mem := newServer(t)
	st := agentStore(t, passing("0000041"), passing("0000042"), passing("0000043"))

	u := mustUploader(t, st, sender(t, srv.URL, "sk-wrong"), "venue-42", 8, 10*time.Millisecond, time.Millisecond, 10*time.Millisecond, quietLog())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go u.Run(ctx, upload.NewWake())

	// Long enough for many passes to have run and done their worst.
	time.Sleep(300 * time.Millisecond)

	if n := quarantined(t, st); n != 0 {
		t.Errorf("quarantined %d passings over a bad credential", n)
	}
	if n := pending(t, st); n != 3 {
		t.Errorf("%d passings still queued, want all 3", n)
	}
	if got := mem.snapshot(); got.Stored != 0 {
		t.Errorf("the server stored %d passings without a valid key", got.Stored)
	}
}

// At-least-once, seen from both ends at once: the agent is made to send the
// same batch again, and the server absorbs it rather than refusing it.
func TestARepeatedDeliveryIsAbsorbed(t *testing.T) {
	srv, mem := newServer(t)
	st := agentStore(t, passing("0000041"), passing("0000042"))

	send := sender(t, srv.URL, testKey)
	events, err := st.Claim(context.Background(), 10)
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	p, bad := upload.NewPayload("venue-42", events)
	if len(bad) != 0 {
		t.Fatalf("NewPayload rejected %d good events", len(bad))
	}

	for i := 1; i <= 3; i++ {
		if err := send.Send(context.Background(), p); err != nil {
			t.Fatalf("send %d: %v — a re-send must not be a refusal", i, err)
		}
	}

	got := mem.snapshot()
	if got.Stored != 2 || got.Duplicates != 4 {
		t.Errorf("stats %+v, want 2 stored and 4 duplicates", got)
	}
}

// The strictness has to reach the real encoder, not just hand-written JSON: if
// the agent grew a field the server had never heard of, this is what would
// notice.
func TestAnUnknownFieldFromTheRealEncoderIsRefused(t *testing.T) {
	srv, _ := newServer(t)
	st := agentStore(t, passing("0000041"))

	events, _ := st.Claim(context.Background(), 10)
	p, _ := upload.NewPayload("venue-42", events)

	raw, err := json.Marshal(p)
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	var loose map[string]any
	json.Unmarshal(raw, &loose)
	loose["race_id"] = "a field nobody agreed to"
	withExtra, _ := json.Marshal(loose)

	resp := post(t, srv, testKey, "application/json", string(withExtra))
	if resp.StatusCode != http.StatusBadRequest {
		t.Errorf("status %s, want 400 — an unknown field must not be swallowed", resp.Status)
	}
}
