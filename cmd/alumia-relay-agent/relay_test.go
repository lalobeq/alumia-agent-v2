package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lalobeq/alumia-agent-v2/internal/config"
	"github.com/lalobeq/alumia-agent-v2/internal/protocol"
	"github.com/lalobeq/alumia-agent-v2/internal/store"
)

func quietLog() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func slogTo(w io.Writer) *slog.Logger {
	return slog.New(slog.NewTextHandler(w, &slog.HandlerOptions{Level: slog.LevelDebug}))
}

// received is what the web server got, so a test can wait for a passing to
// arrive at the far end rather than guess how long the trip takes.
type received struct {
	mu     sync.Mutex
	bodies []string
}

func (r *received) add(s string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.bodies = append(r.bodies, s)
}

func (r *received) all() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.bodies...)
}

func webServer(t *testing.T, status int) (*httptest.Server, *received) {
	t.Helper()
	got := &received{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		got.add(string(b))
		w.WriteHeader(status)
	}))
	t.Cleanup(srv.Close)
	return srv, got
}

// testConfig is a whole working configuration, with a long batch interval on
// purpose: anything that reaches the server quickly can only have got there
// because the wake fired, which is otherwise invisible.
func testConfig(t *testing.T, endpoint string) config.Config {
	t.Helper()
	cfg := config.Defaults()
	cfg.AgentID = "venue-42"
	cfg.Sources = []config.Source{{Name: "start-finish", Listen: "127.0.0.1:0"}}
	cfg.Store.Path = filepath.Join(t.TempDir(), "outbox.db")
	cfg.Store.RetentionDays = 14
	cfg.Upload.Endpoint = endpoint
	cfg.Upload.APIKey = config.Secret("sk-not-a-real-key")
	cfg.Upload.BatchMaxEvents = 100
	cfg.Upload.BatchMaxWait = config.Duration(time.Minute)
	cfg.Upload.Timeout = config.Duration(2 * time.Second)
	cfg.Upload.RetryMin = config.Duration(5 * time.Millisecond)
	cfg.Upload.RetryMax = config.Duration(20 * time.Millisecond)
	cfg.Feed.IdleTimeout = config.Duration(time.Minute)
	return cfg
}

// start assembles and runs a relay, and returns the address Timing & Scoring
// would dial.
func start(t *testing.T, cfg config.Config) (*relay, string) {
	t.Helper()
	r, err := assemble(cfg, quietLog())
	if err != nil {
		t.Fatalf("assemble: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- r.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("Run: %v", err)
			}
		case <-time.After(10 * time.Second):
			t.Errorf("Run did not return within 10s of cancellation")
		}
	})
	return r, r.Addrs()[0]
}

// exporter is the Timing & Scoring side, kept deliberately small: dial, say
// Pong, read the version, send passings, read acknowledgements.
//
// It buffers by hand rather than using a bufio.Scanner, and that is not
// fastidiousness. These tests have to assert that nothing arrives — which needs
// a read deadline — and then carry on reading. A Scanner whose Scan has
// returned false is finished for good: every later call returns false without
// touching the socket, so "the connection was dropped" is what a healthy link
// looks like through one. That is exactly how the first version of
// TestTheConnectionSurvivesAFailedStore failed, blaming the agent for the
// test's own bookkeeping.
type exporter struct {
	t    *testing.T
	conn net.Conn
	buf  []byte
}

func dialAgent(t *testing.T, addr string) *exporter {
	t.Helper()
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { conn.Close() })
	return &exporter{t: t, conn: conn}
}

func (e *exporter) send(msg string) {
	e.t.Helper()
	if _, err := io.WriteString(e.conn, msg); err != nil {
		e.t.Fatalf("write: %v", err)
	}
}

// reply reads one message, or reports that nothing arrived before the deadline.
// Anything already buffered survives a timeout, so silence can be asserted and
// then reading resumed.
func (e *exporter) reply(within time.Duration) (string, bool) {
	e.t.Helper()
	e.conn.SetReadDeadline(time.Now().Add(within))
	defer e.conn.SetReadDeadline(time.Time{})

	for {
		if i := bytes.Index(e.buf, []byte("@$")); i >= 0 {
			msg := string(e.buf[:i])
			e.buf = e.buf[i+2:]
			return msg, true
		}
		var tmp [4096]byte
		n, err := e.conn.Read(tmp[:])
		e.buf = append(e.buf, tmp[:n]...)
		if err != nil {
			return "", false
		}
	}
}

func (e *exporter) handshake() {
	e.t.Helper()
	e.send("Finish@Pong@$")
	got, ok := e.reply(5 * time.Second)
	if !ok {
		e.t.Fatalf("no answer to Pong")
	}
	if got != "venue-42@AckPong@Version2.1" {
		e.t.Fatalf("handshake answered %q", got)
	}
}

const onePassing = "10KM@Passing@t=13:11:30.904|c=0000041|ct=UH|d=120606|" +
	"l=13|dv=4|re=0|an=00001111|g=0|b=41|n=41@1016@$"

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("%s did not happen within 10s", what)
}

// The whole program, for the first time: a passing arrives on a socket, is
// stored, is acknowledged, and reaches the web server.
func TestAPassingGoesAllTheWayThrough(t *testing.T) {
	web, got := webServer(t, http.StatusOK)
	_, addr := start(t, testConfig(t, web.URL))

	ts := dialAgent(t, addr)
	ts.handshake()
	ts.send(onePassing)

	ack, ok := ts.reply(5 * time.Second)
	if !ok {
		t.Fatal("the passing was not acknowledged")
	}
	if ack != "venue-42@AckPassing@1016" {
		t.Errorf("acknowledged with %q", ack)
	}

	waitFor(t, "the passing to reach the web server", func() bool { return len(got.all()) > 0 })

	var payload struct {
		AgentID string `json:"agent_id"`
		Events  []struct {
			Location string            `json:"location"`
			Type     string            `json:"type"`
			Record   map[string]string `json:"record"`
		} `json:"events"`
	}
	if err := json.Unmarshal([]byte(got.all()[0]), &payload); err != nil {
		t.Fatalf("the server got something that is not the payload: %v", err)
	}
	if payload.AgentID != "venue-42" {
		t.Errorf("agent_id %q", payload.AgentID)
	}
	if len(payload.Events) != 1 || payload.Events[0].Record["c"] != "0000041" {
		t.Fatalf("the passing did not survive the trip: %+v", payload.Events)
	}
	if payload.Events[0].Location != "10KM" || payload.Events[0].Type != "Passing" {
		t.Errorf("arrived as %+v", payload.Events[0])
	}
}

// The rule the whole project is built on, asserted end to end. With the outbox
// gone the passing is not stored, so it must not be acknowledged — Timing &
// Scoring holds it and sends it again, and nothing is lost. An agent that
// acknowledged here would be telling the truth's exact opposite, and the
// passing would be discarded at the far end and gone for good.
func TestNothingIsAcknowledgedWhenTheOutboxIsGone(t *testing.T) {
	web, got := webServer(t, http.StatusOK)
	r, addr := start(t, testConfig(t, web.URL))

	ts := dialAgent(t, addr)
	ts.handshake()

	// The disk goes away.
	if err := r.store.Close(); err != nil {
		t.Fatalf("closing the outbox: %v", err)
	}

	ts.send(onePassing)

	if ack, ok := ts.reply(1500 * time.Millisecond); ok {
		t.Fatalf("acknowledged %q for a passing that was never stored", ack)
	}
	if n := len(got.all()); n != 0 {
		t.Errorf("the web server received %d payloads from an outbox that is gone", n)
	}
}

// The connection survives it, too. A failed store is not the peer's fault, and
// dropping the link would cost every passing already in flight on it.
func TestTheConnectionSurvivesAFailedStore(t *testing.T) {
	web, _ := webServer(t, http.StatusOK)
	r, addr := start(t, testConfig(t, web.URL))

	ts := dialAgent(t, addr)
	ts.handshake()
	r.store.Close()

	ts.send(onePassing)
	if _, ok := ts.reply(500 * time.Millisecond); ok {
		t.Fatal("acknowledged an unstored passing")
	}

	// Still readable: a Ping gets its answer.
	ts.send("Finish@Ping@$")
	got, ok := ts.reply(3 * time.Second)
	if !ok {
		t.Fatal("the connection was dropped over a storage failure")
	}
	if !strings.Contains(got, "AckPing") {
		t.Errorf("answered %q, want an AckPing", got)
	}
}

// The wake, which is otherwise invisible. batch_max_wait is a minute, so a
// passing that reaches the server in under a second cannot have been carried
// there by the interval.
func TestTheWakeSendsWithoutWaitingForTheInterval(t *testing.T) {
	web, got := webServer(t, http.StatusOK)
	_, addr := start(t, testConfig(t, web.URL))

	ts := dialAgent(t, addr)
	ts.handshake()

	began := time.Now()
	ts.send(onePassing)
	waitFor(t, "the passing to reach the web server", func() bool { return len(got.all()) > 0 })

	if took := time.Since(began); took > 5*time.Second {
		t.Errorf("the passing took %v, which is the interval rather than the wake", took)
	}
}

// syncBuf is a log sink a test can read while the program is still writing.
type syncBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuf) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuf) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

// Everything that can fail must fail before a port is held. A relay that binds
// one mat and then discovers it cannot open its outbox has taken the socket the
// operator will try to use when they restart it.
func TestABadNameIsRefusedBeforeAnythingIsBound(t *testing.T) {
	web, _ := webServer(t, http.StatusOK)
	cfg := testConfig(t, web.URL)

	port := freePortFor(t)
	cfg.Sources = []config.Source{{Name: "start-finish", Listen: port}}
	// A structural character: it would go on the wire in front of every reply,
	// with no escaping to fall back on.
	cfg.AgentID = "venue@42"

	if _, err := assemble(cfg, quietLog()); err == nil {
		t.Fatal("assembled a relay whose every reply would be unparseable")
	}

	// And the port is still free, which is the actual claim.
	ln, err := net.Listen("tcp", port)
	if err != nil {
		t.Fatalf("the failed assembly left %s bound: %v", port, err)
	}
	ln.Close()
}

// There is deliberately no test that a failed assembly releases the outbox,
// though the code does it. SQLite permits opening a database that is already
// open, so reopening it here succeeds whether the handle was released or not —
// the test that was here passed with the cleanup deleted, which makes it worse
// than nothing. The leak is invisible from outside the function, and the gap is
// recorded on the wiki page rather than papered over with an assertion that
// cannot fail.

// The outbox closes last, after every connection has finished. Closing it while
// a goroutine is inside Append would not lose a passing — a failed Append means
// no acknowledgement, and Timing & Scoring resends — but it would turn an
// orderly stop into a burst of errors at the one moment somebody is reading the
// log to find out whether it stopped cleanly.
func TestShutdownWaitsForEverythingBeforeClosingTheOutbox(t *testing.T) {
	web, _ := webServer(t, http.StatusOK)
	r, err := assemble(testConfig(t, web.URL), quietLog())
	if err != nil {
		t.Fatalf("assemble: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- r.Run(ctx) }()

	ts := dialAgent(t, r.Addrs()[0])
	ts.handshake()
	ts.send(onePassing)
	if _, ok := ts.reply(5 * time.Second); !ok {
		t.Fatal("the passing was not acknowledged")
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Run did not return within 10s of cancellation")
	}

	// Closed, and closed exactly once: Run returning nil is the claim that it
	// got there in order.
	if _, err := r.store.Pending(context.Background()); err == nil {
		t.Error("the outbox is still open after Run returned")
	}
}

// The key is revealed once, in assemble, and from there it lives in an
// Authorization header and nowhere else. This is the assembled-program end of
// the chain config.Secret exists for: a server that fails makes the sender log
// its retries, and that is the most likely place for a credential to escape.
func TestTheAPIKeyNeverReachesTheLog(t *testing.T) {
	const key = "sk-live-MUST-NOT-BE-LOGGED"
	web, _ := webServer(t, http.StatusInternalServerError)

	cfg := testConfig(t, web.URL)
	cfg.Upload.APIKey = config.Secret(key)

	logs := &syncBuf{}
	log := slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug}))

	r, err := assemble(cfg, log)
	if err != nil {
		t.Fatalf("assemble: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- r.Run(ctx) }()

	ts := dialAgent(t, r.Addrs()[0])
	ts.handshake()
	ts.send(onePassing)
	ts.reply(5 * time.Second)

	// Long enough for the sender to have exhausted its attempts and logged
	// every retry, which is the interesting output.
	time.Sleep(500 * time.Millisecond)
	cancel()
	<-done

	if strings.Contains(logs.String(), key) {
		t.Errorf("the API key is in the log:\n%s", logs.String())
	}
	if !strings.Contains(logs.String(), "500") {
		t.Errorf("the test never provoked a failure, so it proves nothing:\n%s", logs.String())
	}
}

// Nothing called Prune until now, so an outbox grew for as long as the agent
// did. It runs once at startup as well as on the ticker, because an agent
// restarted daily would otherwise never reach the first tick.
func TestPruneRunsAtStartupAndDeletesOnlyDeliveredEvents(t *testing.T) {
	// A server that refuses everything, so the passing this test wants to keep
	// stays undelivered. Run starts the uploader as well as the pruner, and
	// with a working server it delivered that passing out from under the
	// assertion — the test then reported that pruning had taken it.
	web, _ := webServer(t, http.StatusInternalServerError)
	cfg := testConfig(t, web.URL)
	r, err := assemble(cfg, quietLog())
	if err != nil {
		t.Fatalf("assemble: %v", err)
	}

	ctx := context.Background()
	rec := protocol.Record{"c": "0000041", "t": "13:11:30.904"}
	if err := r.store.Append(ctx, "10KM", protocol.FuncPassing, []protocol.Record{rec}); err != nil {
		t.Fatalf("Append: %v", err)
	}
	undelivered := protocol.Record{"c": "0000099", "t": "13:12:30.904"}
	if err := r.store.Append(ctx, "10KM", protocol.FuncPassing, []protocol.Record{undelivered}); err != nil {
		t.Fatalf("Append: %v", err)
	}
	if err := r.store.MarkDelivered(ctx, []string{store.EventID("10KM", protocol.FuncPassing, rec)}); err != nil {
		t.Fatalf("MarkDelivered: %v", err)
	}

	// Retain for almost nothing, and give the clock a tick to pass.
	r.keep = time.Millisecond
	time.Sleep(5 * time.Millisecond)

	// Through Run, not by calling prune directly. Calling it directly proves
	// prune works and says nothing about whether anything starts it — and
	// deleting the goroutine from Run left that version of this test green.
	//
	// A live context, too: Prune runs its DELETE through ExecContext, so a
	// cancelled one kills the query rather than merely ending the loop, and an
	// earlier version proved only that a dead context prunes nothing.
	running, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- r.Run(running) }()

	waitFor(t, "the startup prune", func() bool {
		n, err := r.store.Count(ctx)
		return err == nil && n == 1
	})

	// Checked while it is still running: Run closes the outbox on the way out,
	// so anything asked afterwards is asked of a closed database.
	pending, err := r.store.Pending(ctx)
	if err != nil {
		t.Fatalf("Pending: %v", err)
	}
	if pending != 1 {
		t.Errorf("pending %d; pruning took an undelivered passing", pending)
	}

	cancel()
	<-done
}

// freePortFor is main_test's helper, restated here so relay_test reads on its
// own; both want a port nothing is using.
func freePortFor(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("finding a free port: %v", err)
	}
	defer ln.Close()
	return ln.Addr().String()
}
