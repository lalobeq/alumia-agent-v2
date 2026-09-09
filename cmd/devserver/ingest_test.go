package main

import (
	"bytes"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

const testKey = "sk-dev-not-a-real-key"

func quietLog() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

// newServer uses the real routing table, so the path and the method live in one
// place and a typo in main cannot pass here.
func newServer(t *testing.T) (*httptest.Server, *memory) {
	t.Helper()
	srv, mem, _ := newServerWithBoard(t)
	return srv, mem
}

func newServerWithBoard(t *testing.T) (*httptest.Server, *memory, *board) {
	t.Helper()
	mem := newMemory()
	mux, b := newMux(mem, testKey, quietLog())
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv, mem, b
}

func goodEvent() event {
	return event{
		ID:       strings.Repeat("a", idLen),
		Location: "10KM",
		Type:     typePassing,
		Record:   map[string]string{"c": "0000041", "t": "13:11:30.904"},
		Received: time.Date(2026, 9, 8, 13, 11, 31, 0, time.UTC),
	}
}

// post sends a raw body so a test can send things the agent's encoder could
// never produce.
func post(t *testing.T, srv *httptest.Server, key, contentType, body string) *http.Response {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, srv.URL+ingestPath, strings.NewReader(body))
	if err != nil {
		t.Fatalf("building the request: %v", err)
	}
	if key != "" {
		req.Header.Set("Authorization", "Bearer "+key)
	}
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	resp, err := srv.Client().Do(req)
	if err != nil {
		t.Fatalf("posting: %v", err)
	}
	t.Cleanup(func() { resp.Body.Close() })
	return resp
}

func postPayload(t *testing.T, srv *httptest.Server, key string, p payload) *http.Response {
	t.Helper()
	b, err := json.Marshal(p)
	if err != nil {
		t.Fatalf("marshalling: %v", err)
	}
	return post(t, srv, key, "application/json", string(b))
}

func TestAGoodBatchIsStored(t *testing.T) {
	srv, mem := newServer(t)
	resp := postPayload(t, srv, testKey, payload{AgentID: "venue-42", Events: []event{goodEvent()}})

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status %s, want 200", resp.Status)
	}
	if got := mem.snapshot(); got.Stored != 1 || got.Received != 1 {
		t.Errorf("stats %+v, want 1 received and 1 stored", got)
	}
}

// The property the whole identity design exists for, seen from the other end.
// The agent re-sends on purpose, and a re-send has to be a success — anything
// else comes back as a refusal and is treated as poison.
func TestAResendIsASuccessAndIsCounted(t *testing.T) {
	srv, mem := newServer(t)
	p := payload{AgentID: "venue-42", Events: []event{goodEvent()}}

	for i := 1; i <= 3; i++ {
		resp := postPayload(t, srv, testKey, p)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("send %d: status %s, want 200 — a duplicate is not a failure", i, resp.Status)
		}
	}

	got := mem.snapshot()
	if got.Stored != 1 {
		t.Errorf("stored %d, want 1", got.Stored)
	}
	if got.Duplicates != 2 {
		t.Errorf("duplicates %d, want 2 — an invisible duplicate proves nothing", got.Duplicates)
	}
	if got.Conflicts != 0 {
		t.Errorf("conflicts %d, want 0", got.Conflicts)
	}
}

// The same id carrying different content cannot happen honestly under
// content-derived identity, so it means a collision or a bug upstream.
func TestSameIdDifferentContentIsAConflict(t *testing.T) {
	srv, mem := newServer(t)

	first := goodEvent()
	postPayload(t, srv, testKey, payload{AgentID: "venue-42", Events: []event{first}})

	second := goodEvent()
	second.Record = map[string]string{"c": "0000099", "t": "13:11:30.904"}
	postPayload(t, srv, testKey, payload{AgentID: "venue-42", Events: []event{second}})

	got := mem.snapshot()
	if got.Conflicts != 1 {
		t.Errorf("conflicts %d, want 1", got.Conflicts)
	}
	if got.Stored != 1 {
		t.Errorf("stored %d, want 1 — the first copy is kept", got.Stored)
	}
	if kept := mem.latest(1); len(kept) != 1 || kept[0].Record["c"] != "0000041" {
		t.Errorf("the second copy replaced the first: %+v", kept)
	}
}

// Every status here is an instruction to the agent, not a description. 401 and
// 415 mean "you are misconfigured, throw nothing away"; 400 means "one of these
// events is bad, go and find it". Getting them backwards would tell the agent
// to quarantine a race one good passing at a time.
func TestRefusalsUseTheStatusTheAgentReads(t *testing.T) {
	good := payload{AgentID: "venue-42", Events: []event{goodEvent()}}
	body, _ := json.Marshal(good)

	cases := []struct {
		name        string
		key         string
		contentType string
		body        string
		want        int
	}{
		{"no token", "", "application/json", string(body), http.StatusUnauthorized},
		{"wrong token", "sk-wrong", "application/json", string(body), http.StatusUnauthorized},
		{"wrong content type", testKey, "text/plain", string(body), http.StatusUnsupportedMediaType},
		{"not JSON", testKey, "application/json", "{", http.StatusBadRequest},
		{"unknown field", testKey, "application/json",
			`{"agent_id":"v","events":[],"race_id":"oops"}`, http.StatusBadRequest},
		{"no events", testKey, "application/json",
			`{"agent_id":"venue-42","events":[]}`, http.StatusBadRequest},
		{"no agent_id", testKey, "application/json",
			`{"agent_id":"","events":[]}`, http.StatusBadRequest},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			srv, _ := newServer(t)
			resp := post(t, srv, c.key, c.contentType, c.body)
			if resp.StatusCode != c.want {
				t.Errorf("status %s, want %d", resp.Status, c.want)
			}
		})
	}
}

// A double more forgiving than the real server teaches nothing. Each of these
// is something the agent should never send, so refusing it is how the agent
// finds out that it did.
func TestBadEventsAreRefused(t *testing.T) {
	cases := []struct {
		name string
		mut  func(*event)
	}{
		{"short id", func(e *event) { e.ID = "abc" }},
		{"uppercase id", func(e *event) { e.ID = strings.Repeat("A", idLen) }},
		{"non-hex id", func(e *event) { e.ID = strings.Repeat("z", idLen) }},
		{"no location", func(e *event) { e.Location = "" }},
		{"unknown type", func(e *event) { e.Type = "Heartbeat" }},
		{"empty record", func(e *event) { e.Record = map[string]string{} }},
		{"no received_at", func(e *event) { e.Received = time.Time{} }},
		{"passing with no chip code", func(e *event) { e.Record = map[string]string{"t": "13:11:30.904"} }},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			srv, mem := newServer(t)
			e := goodEvent()
			c.mut(&e)
			resp := postPayload(t, srv, testKey, payload{AgentID: "venue-42", Events: []event{e}})

			if resp.StatusCode != http.StatusBadRequest {
				t.Fatalf("status %s, want 400", resp.Status)
			}
			if got := mem.snapshot(); got.Stored != 0 {
				t.Errorf("stored %d events from a refused batch", got.Stored)
			}
		})
	}
}

// A Marker has no chip code and must not be held to the Passing rule.
func TestAMarkerNeedsNoChipCode(t *testing.T) {
	srv, mem := newServer(t)
	e := goodEvent()
	e.Type = typeMarker
	e.Record = map[string]string{"n": "start"}

	resp := postPayload(t, srv, testKey, payload{AgentID: "venue-42", Events: []event{e}})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status %s, want 200", resp.Status)
	}
	if got := mem.snapshot(); got.Stored != 1 {
		t.Errorf("stored %d, want 1", got.Stored)
	}
}

// The refusal's body becomes the agent's quarantine reason, and it is the only
// explanation whoever finds that row will ever get.
func TestARefusalSaysWhatWasWrong(t *testing.T) {
	srv, _ := newServer(t)
	e := goodEvent()
	e.Record = map[string]string{"t": "13:11:30.904"}

	resp := postPayload(t, srv, testKey, payload{AgentID: "venue-42", Events: []event{e}})
	body, _ := io.ReadAll(resp.Body)

	if !bytes.Contains(body, []byte("chip code")) {
		t.Errorf("the refusal does not say what was wrong: %q", body)
	}
	if !bytes.Contains(body, []byte("events[0]")) {
		t.Errorf("the refusal does not say which event: %q", body)
	}
}

func TestWrongMethod(t *testing.T) {
	srv, _ := newServer(t)
	resp, err := srv.Client().Get(srv.URL + ingestPath)
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Errorf("status %s, want 405", resp.Status)
	}
}

// ":8099" is not shorthand for localhost. It is every interface the machine has.
func TestItRefusesToListenOffLoopback(t *testing.T) {
	ok := []string{"127.0.0.1:8099", "localhost:8099", "[::1]:8099"}
	bad := []string{":8099", "0.0.0.0:8099", "192.168.1.10:8099", "example.com:8099", "8099"}

	for _, a := range ok {
		if err := loopbackOnly(a); err != nil {
			t.Errorf("loopbackOnly(%q) = %v, want nil", a, err)
		}
	}
	for _, a := range bad {
		if err := loopbackOnly(a); err == nil {
			t.Errorf("loopbackOnly(%q) = nil; it would be reachable from off the machine", a)
		}
	}
}

func TestAKeyIsInventedRatherThanLeftEmpty(t *testing.T) {
	t.Setenv(envAPIKey, "")
	key, generated := apiKey()
	if !generated || key == "" {
		t.Errorf("apiKey() = %q, %v; an empty key is an unauthenticated server", key, generated)
	}

	t.Setenv(envAPIKey, "sk-from-the-environment")
	if key, generated := apiKey(); generated || key != "sk-from-the-environment" {
		t.Errorf("apiKey() = %q, %v; want the environment's", key, generated)
	}
}

// A body big enough to be a weapon gets 413 rather than being read. The agent's
// answer to 413 is to halve the batch, which is the right one — so this refusal
// has to keep that status and not become a 400.
func TestATooLargeBodyIsRefusedWithoutBeingRead(t *testing.T) {
	mem := newMemory()
	mux := http.NewServeMux()
	mux.Handle("POST "+ingestPath, &ingester{
		mem: mem, board: newBoard(mem, &faults{}), faults: &faults{},
		key: testKey, log: quietLog(), maxBody: 512,
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	events := make([]event, 20)
	for i := range events {
		events[i] = goodEvent()
	}
	body, _ := json.Marshal(payload{AgentID: "venue-42", Events: events})
	if len(body) <= 512 {
		t.Fatalf("the fixture is only %d bytes and cannot exceed the limit", len(body))
	}

	resp := post(t, srv, testKey, "application/json", string(body))
	if resp.StatusCode != http.StatusRequestEntityTooLarge {
		t.Errorf("status %s, want 413", resp.Status)
	}
	if got := mem.snapshot(); got.Stored != 0 {
		t.Errorf("stored %d events from a body it refused to read", got.Stored)
	}
}

// The board asks for more than there is, on an empty server and a nearly empty
// one. Getting this wrong is a panic on the first page load.
func TestLatestNeverReadsPastWhatIsThere(t *testing.T) {
	m := newMemory()
	if got := m.latest(10); len(got) != 0 {
		t.Errorf("latest(10) on an empty store returned %d", len(got))
	}

	e := goodEvent()
	m.add(e)
	if got := m.latest(10); len(got) != 1 || got[0].ID != e.ID {
		t.Errorf("latest(10) with one event returned %+v", got)
	}
	if got := m.latest(0); len(got) != 0 {
		t.Errorf("latest(0) returned %d", len(got))
	}
}

// Newest first, because that is the end of a race somebody is watching.
func TestLatestIsNewestFirst(t *testing.T) {
	m := newMemory()
	for i := range 3 {
		e := goodEvent()
		e.ID = strings.Repeat(string(rune('a'+i)), idLen)
		e.Record = map[string]string{"c": string(rune('1' + i))}
		m.add(e)
	}
	got := m.latest(2)
	if len(got) != 2 || got[0].Record["c"] != "3" || got[1].Record["c"] != "2" {
		t.Errorf("latest(2) = %+v, want the third and second", got)
	}
}
