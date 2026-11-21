package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lalobeq/alumia-agent-v2/internal/config"
	"github.com/lalobeq/alumia-agent-v2/internal/listener"
	"github.com/lalobeq/alumia-agent-v2/internal/protocol"
	"github.com/lalobeq/alumia-agent-v2/internal/store"
	"github.com/lalobeq/alumia-agent-v2/internal/upload"
	"gopkg.in/natefinch/lumberjack.v2"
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
	if _, err := r.store.Append(ctx, "10KM", protocol.FuncPassing, []protocol.Record{rec}, nil); err != nil {
		t.Fatalf("Append: %v", err)
	}
	undelivered := protocol.Record{"c": "0000099", "t": "13:12:30.904"}
	if _, err := r.store.Append(ctx, "10KM", protocol.FuncPassing, []protocol.Record{undelivered}, nil); err != nil {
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

// The file is what makes a service observable, so it has to get everything —
// and a console, when there is one, has to get it too. Both rather than
// either: a person in a terminal wants to watch it happen and wants the record
// afterwards.
func TestTheLogGoesToTheFileAndTheConsole(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "relay.log")

	cfg := config.Defaults()
	cfg.Log.File = path
	cfg.Log.Level = "info"

	var console strings.Builder
	log, closer := logger(cfg, &console)
	log.Info("a passing arrived", "chip", "0000041")
	if err := closer.Close(); err != nil {
		t.Fatalf("closing the log: %v", err)
	}

	onDisk, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("the log file was never written: %v", err)
	}
	if !strings.Contains(string(onDisk), "a passing arrived") {
		t.Errorf("the file does not have the line: %q", onDisk)
	}
	if !strings.Contains(console.String(), "a passing arrived") {
		t.Errorf("the console does not have the line: %q", console.String())
	}
}

// CI found this on 10 Sep and this machine never has: a prune interrupted by
// shutdown logged ERROR "pruning failed: context canceled". On macOS the
// startup prune of a small database always finished before the signal, so the
// window never opened; on a loaded runner under -race it did. A clean stop
// that ends in an ERROR line is how a log stops being read.
func TestShutdownDuringAPruneIsNotAnError(t *testing.T) {
	web, _ := webServer(t, http.StatusOK)
	cfg := testConfig(t, web.URL)
	// Port 0, not the default 8090. assemble binds the status page, and a
	// port already in use logs an ERROR of its own — which this test would
	// then read as the failure it is looking for.
	cfg.Status.Listen = "127.0.0.1:0"

	var logged bytes.Buffer
	r, err := assemble(cfg, slogTo(&logged))
	if err != nil {
		t.Fatalf("assemble: %v", err)
	}
	defer r.store.Close()

	// Cancelled before prune is entered, so the very first Prune fails this
	// way every time rather than when the scheduler happens to allow it.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	done := make(chan struct{})
	go func() { r.prune(ctx); close(done) }()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("prune did not return on a cancelled context")
	}

	if strings.Contains(logged.String(), "level=ERROR") {
		t.Errorf("a cancelled prune logged an error:\n%s", logged.String())
	}
}

// deadHandle is a writer that is not there: every write fails, the way
// os.Stderr does in a process the Service Control Manager started. It counts
// its writes so a test can prove it was actually reached — a test that fails
// to fail proves nothing.
type deadHandle struct {
	err    error
	writes int
}

func (d *deadHandle) Write(p []byte) (int, error) {
	d.writes++
	return 0, d.err
}

// The regression CI found on 9 Sep, and the only test here that could have
// caught it. Every other log test runs on a machine where stderr always
// works, so they pass whether the two writers are chained by an io.MultiWriter
// — where the first failure skips the rest — or fanned out. This one makes the
// console fail the way a service's does.
func TestADeadConsoleDoesNotSilenceTheFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "relay.log")

	cfg := config.Defaults()
	cfg.Log.File = path
	cfg.Log.Level = "info"

	console := &deadHandle{err: errors.New("write /dev/stderr: The handle is invalid.")}
	log, closer := logger(cfg, console)
	log.Info("a passing arrived", "chip", "0000041")
	log.Warn("and the one after it")
	if err := closer.Close(); err != nil {
		t.Fatalf("closing the log: %v", err)
	}

	if console.writes == 0 {
		t.Fatal("the console was never written to, so nothing here was tested")
	}

	onDisk, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("a failing console stopped the file existing at all: %v", err)
	}
	// Both lines: a first write that got through before the console was
	// touched would look like success if only one were checked.
	for _, want := range []string{"a passing arrived", "and the one after it"} {
		if !strings.Contains(string(onDisk), want) {
			t.Errorf("the file is missing %q: %q", want, onDisk)
		}
	}
}

// The error that comes back is the record's. A console that has gone away is
// not news and there is nowhere to report it to; a file that cannot be written
// is the thing that matters.
func TestTheRecordsErrorIsTheOneReturned(t *testing.T) {
	var file strings.Builder
	dead := &deadHandle{err: errors.New("The handle is invalid.")}
	if _, err := (logWriter{record: &file, console: dead}).Write([]byte("x\n")); err != nil {
		t.Errorf("a healthy file with a dead console reported %v", err)
	}
	if file.String() != "x\n" {
		t.Errorf("the file got %q", file.String())
	}

	full := errors.New("no space left on device")
	var console strings.Builder
	w := logWriter{record: &deadHandle{err: full}, console: &console}
	if _, err := w.Write([]byte("x\n")); !errors.Is(err, full) {
		t.Errorf("the record's error did not come back: %v", err)
	}
	if console.String() != "x\n" {
		t.Errorf("a failing record stopped the console: %q", console.String())
	}

	// The console is the optional half, so a logWriter without one has to
	// write rather than panic.
	var alone strings.Builder
	if _, err := (logWriter{record: &alone}).Write([]byte("x\n")); err != nil {
		t.Errorf("with no console at all: %v", err)
	}
	if alone.String() != "x\n" {
		t.Errorf("the file got %q with no console", alone.String())
	}
}

// With no file configured, nothing is created and the console still works —
// which is `run` in a terminal, and every test in this package.
func TestWithNoFileNothingIsCreated(t *testing.T) {
	dir := t.TempDir()

	cfg := config.Defaults()
	cfg.Log.File = ""

	var console strings.Builder
	log, closer := logger(cfg, &console)
	log.Info("hello")
	if err := closer.Close(); err != nil {
		t.Errorf("closing a log with no file: %v", err)
	}
	if !strings.Contains(console.String(), "hello") {
		t.Errorf("the console got nothing: %q", console.String())
	}

	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("reading the directory: %v", err)
	}
	if len(entries) != 0 {
		t.Errorf("%d files appeared with no log.file set", len(entries))
	}
}

// The level is honoured on the file as well as the console: a service running
// at info must not be filling a disk with debug lines nobody asked for.
func TestTheLevelAppliesToTheFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "relay.log")

	cfg := config.Defaults()
	cfg.Log.File = path
	cfg.Log.Level = "warn"

	log, closer := logger(cfg, io.Discard)
	log.Info("routine")
	log.Warn("worth knowing")
	closer.Close()

	onDisk, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading the log: %v", err)
	}
	if strings.Contains(string(onDisk), "routine") {
		t.Errorf("an info line reached a warn-level log: %q", onDisk)
	}
	if !strings.Contains(string(onDisk), "worth knowing") {
		t.Errorf("the warning did not reach the log: %q", onDisk)
	}
}

// The rotation settings have to arrive, or a busy race fills a disk. What
// cannot be checked here is a rotation actually happening on Windows, where
// renaming a file the process holds open is the hard part.
func TestTheRotationSettingsAreCarried(t *testing.T) {
	path := filepath.Join(t.TempDir(), "relay.log")

	cfg := config.Defaults()
	cfg.Log.File = path
	if cfg.Log.MaxSizeMB == 0 || cfg.Log.Keep == 0 {
		t.Fatalf("the defaults are zero, so this test proves nothing: %+v", cfg.Log)
	}

	_, closer := logger(cfg, io.Discard)
	defer closer.Close()

	file, ok := closer.(*keepLogging)
	if !ok {
		t.Fatalf("the closer is %T, not the log file", closer)
	}
	rotating := file.rotating
	if rotating.MaxSize != cfg.Log.MaxSizeMB {
		t.Errorf("max size %d, want %d", rotating.MaxSize, cfg.Log.MaxSizeMB)
	}
	if rotating.MaxBackups != cfg.Log.Keep {
		t.Errorf("keep %d, want %d", rotating.MaxBackups, cfg.Log.Keep)
	}
	// Age is deliberately not set: a quiet season would delete the record of
	// the last race that mattered, and size and count already bound it.
	if rotating.MaxAge != 0 {
		t.Errorf("MaxAge is %d; logs would be deleted by age", rotating.MaxAge)
	}
}

// The acknowledgement that follows a nil from the sink covers the whole
// message, so the sink must store the records in it that could not be read as
// well as the rest. Passing them nil instead compiles, and every other test
// stays green, while the listener acknowledges records that are not on disk.
func TestTheSinkStoresTheUnreadableRecordsToo(t *testing.T) {
	web, _ := webServer(t, http.StatusOK)
	cfg := testConfig(t, web.URL)
	cfg.Status.Listen = "127.0.0.1:0"

	r, err := assemble(cfg, quietLog())
	if err != nil {
		t.Fatalf("assemble: %v", err)
	}
	defer r.store.Close()

	into := sink(r.store, newHealth(), upload.NewWake())
	batch := listener.Batch{
		Location:   "5KM",
		Function:   protocol.FuncPassing,
		Records:    []protocol.Record{{"c": "0000041", "t": "13:11:30.904"}},
		Unreadable: []protocol.Unreadable{{Raw: "c=0000042|garbage"}},
	}
	ctx := context.Background()
	if err := into(ctx, batch); err != nil {
		t.Fatalf("sink: %v", err)
	}

	total, err := r.store.Count(ctx)
	if err != nil {
		t.Fatalf("Count: %v", err)
	}
	quarantined, err := r.store.Quarantined(ctx)
	if err != nil {
		t.Fatalf("Quarantined: %v", err)
	}
	if total != 2 || quarantined != 1 {
		t.Errorf("stored %d with %d quarantined, want 2 with 1: the unreadable record "+
			"was not kept, and the message would be acknowledged anyway", total, quarantined)
	}
}

// The store counts what was new; this is the wire that carries the answer to
// the page, and it had no test until removing it changed nothing.
//
// Deleting the h.deduplicated call left every test in the project green while
// the status page quietly went back to being unable to tell a race from a
// replay — which is the exact failure the counter was added for.
func TestTheSinkReportsWhatWasAlreadyHeld(t *testing.T) {
	web, _ := webServer(t, http.StatusOK)
	cfg := testConfig(t, web.URL)
	cfg.Status.Listen = "127.0.0.1:0" // assemble binds it; a busy 8090 is not this test's business

	r, err := assemble(cfg, quietLog())
	if err != nil {
		t.Fatalf("assemble: %v", err)
	}
	defer r.store.Close()

	h := newHealth()
	into := sink(r.store, h, upload.NewWake())

	batch := listener.Batch{
		Location: "5KM",
		Function: protocol.FuncPassing,
		Records: []protocol.Record{
			{"c": "0000041", "t": "13:11:30.904"},
			{"c": "0000042", "t": "13:11:31.221"},
			{"c": "0000043", "t": "13:11:31.998"},
		},
	}

	ctx := context.Background()
	if err := into(ctx, batch); err != nil {
		t.Fatalf("first append: %v", err)
	}
	if got := h.view("venue-42", time.Now()).Duplicates; got != 0 {
		t.Errorf("a fresh outbox reported %d already held, want 0", got)
	}

	// The same batch again: every record is already on disk. The sink must
	// still return nil — they are durable, which is what the acknowledgement
	// promises — and the page must be able to say why nothing will be sent.
	if err := into(ctx, batch); err != nil {
		t.Fatalf("replay: %v", err)
	}
	v := h.view("venue-42", time.Now())
	if v.Duplicates != 3 {
		t.Errorf("replaying three held records reported %d already held, want 3", v.Duplicates)
	}
	if v.Passings != 0 {
		t.Errorf("the sink is counting passings itself; that is watchSink's job (got %d)", v.Passings)
	}
}

// fillLog writes to the log until the file is just short of 1MB, so that the
// next few lines make it rotate.
func fillLog(t *testing.T, write func(), file string) {
	t.Helper()
	for {
		write()
		fi, err := os.Stat(file)
		if err != nil {
			t.Fatal(err)
		}
		if fi.Size() > (1<<20)-8*1024 {
			return
		}
	}
}

// logFiles reads every file in dir: the log, and any old ones rotation made.
func logFiles(t *testing.T, dir string) (all string, backups int) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var b strings.Builder
	for _, e := range entries {
		data, err := os.ReadFile(filepath.Join(dir, e.Name()))
		if err != nil {
			t.Fatal(err)
		}
		b.Write(data)
		if e.Name() != "relay.log" {
			backups++
		}
	}
	return b.String(), backups
}

// One failed rotation silenced the log file. The rotation library closes the
// file before it renames it, and if the rename fails, every later write fails
// until a rename works; slog drops each error, and a service has no console.
// On Windows the rename fails while another program holds the file open.
// Found by the verifier, 20 Nov 2026: 7 of 20 error lines were written.
func TestAFailedRotationKeepsTheLogGoing(t *testing.T) {
	cfg := config.Defaults()
	cfg.Log.File = filepath.Join(t.TempDir(), "relay.log")
	cfg.Log.MaxSizeMB = 1
	cfg.Log.Keep = 2
	log, closer := logger(cfg, io.Discard)
	defer closer.Close()

	pad := strings.Repeat("x", 1000)
	fillLog(t, func() { log.Info("filler", "pad", pad) }, cfg.Log.File)
	release := blockRename(t, cfg.Log.File)
	for range 20 {
		log.Error("a passing could not be stored", "marker", "WHILE-ROTATION-FAILS", "pad", pad)
	}
	release()

	all, _ := logFiles(t, filepath.Dir(cfg.Log.File))
	if n := strings.Count(all, "WHILE-ROTATION-FAILS"); n != 20 {
		t.Errorf("%d of 20 lines written while the rename failed reached a file", n)
	}
	if n := strings.Count(all, "writing the log failed"); n != 1 {
		t.Errorf("the failure is reported %d times, want once:\n%s", n, lastLines(all, 5))
	}
}

// After a failed rotation it is tried again, not on every line but once a
// minute, and the file it was appending to is closed first: on Windows the
// agent's own handle would otherwise be the one stopping the rename.
func TestRotationIsTriedAgainAndResumes(t *testing.T) {
	dir := t.TempDir()
	name := filepath.Join(dir, "relay.log")
	now := time.Now()
	w := &keepLogging{
		rotating: &lumberjack.Logger{Filename: name, MaxSize: 1, MaxBackups: 2},
		now:      func() time.Time { return now },
		note: func(w io.Writer, msg string, args ...any) {
			fmt.Fprintln(w, append([]any{msg}, args...)...)
		},
	}
	defer w.Close()

	line := strings.Repeat("x", 1000) + "\n"
	fillLog(t, func() { io.WriteString(w, line) }, name)
	release := blockRename(t, name)
	for range 10 {
		io.WriteString(w, "WHILE-ROTATION-FAILS "+line)
	}
	// A retry that fails too goes on appending, and says nothing new.
	now = now.Add(rotationRetry + time.Second)
	for range 10 {
		io.WriteString(w, "WHILE-ROTATION-FAILS "+line)
	}
	release()

	io.WriteString(w, "BEFORE-THE-RETRY\n")
	if _, backups := logFiles(t, dir); backups != 0 {
		t.Errorf("rotated before the retry was due")
	}
	now = now.Add(rotationRetry + time.Second)
	io.WriteString(w, "AFTER-THE-RETRY\n")

	all, backups := logFiles(t, dir)
	if backups != 1 {
		t.Errorf("%d old files after the retry, want 1: rotation did not resume", backups)
	}
	current, _ := os.ReadFile(name)
	if !strings.Contains(string(current), "AFTER-THE-RETRY") || !strings.Contains(string(current), "works again") {
		t.Errorf("the new file does not start with the line after the retry and a note:\n%s", current)
	}
	for _, want := range []string{"BEFORE-THE-RETRY", "writing the log failed"} {
		if !strings.Contains(all, want) {
			t.Errorf("%q is in no file", want)
		}
	}
	if n := strings.Count(all, "WHILE-ROTATION-FAILS"); n != 20 {
		t.Errorf("%d of 20 lines reached a file", n)
	}
	if n := strings.Count(all, "writing the log failed"); n != 1 {
		t.Errorf("the failure is reported %d times across a failed retry, want once", n)
	}
}

// A write that fails for a reason other than a rename, a full disk say, left
// lumberjack's file open at the position its own writes had reached. The lines
// that came next were added to the end through a second handle, and after the
// retry lumberjack wrote at its old position, over all of them. The note saying
// why was lost too, written while nothing fitted. Found by the verifier on 21
// Nov 2026, on a disk that was really full.
func TestAFullDiskDoesNotCostTheLinesAfterIt(t *testing.T) {
	dir := t.TempDir()
	name := filepath.Join(dir, "relay.log")
	now := time.Now()
	w := &keepLogging{
		rotating: &lumberjack.Logger{Filename: name, MaxSize: 1, MaxBackups: 2},
		now:      func() time.Time { return now },
		note: func(w io.Writer, msg string, args ...any) {
			fmt.Fprintln(w, append([]any{msg}, args...)...)
		},
	}
	defer w.Close()

	io.WriteString(w, "FIRST\n")
	free := fillDisk(t, name)
	_, err := io.WriteString(w, "WHILE-THE-DISK-IS-FULL\n")
	free()
	if err == nil {
		t.Fatal("a write with the disk full did not fail, so this proves nothing")
	}
	for i := range 5 {
		fmt.Fprintf(w, "AFTER-SPACE-WAS-FREED-%d\n", i)
	}
	now = now.Add(rotationRetry + time.Second)
	for i := range 5 {
		fmt.Fprintf(w, "AFTER-THE-RETRY-%d\n", i)
	}
	w.Close()

	all, _ := logFiles(t, dir)
	want := []string{"FIRST"}
	for i := range 5 {
		want = append(want, fmt.Sprintf("AFTER-SPACE-WAS-FREED-%d", i))
	}
	for i := range 5 {
		want = append(want, fmt.Sprintf("AFTER-THE-RETRY-%d", i))
	}
	want = append(want, "writing the log failed", "works again")
	for _, line := range want {
		if !strings.Contains(all, line) {
			t.Errorf("%q is in no file:\n%s", line, all)
		}
	}
	if !strings.Contains(all, "file too large") {
		t.Errorf("the note does not say why writing failed:\n%s", all)
	}
}

// A disk full for the whole minute lets no line through to say why writing
// failed. It is said when writing works again, before saying that it does.
func TestAFailureNoLineGotPastIsSaidWhenWritingWorks(t *testing.T) {
	dir := t.TempDir()
	name := filepath.Join(dir, "relay.log")
	now := time.Now()
	w := &keepLogging{
		rotating: &lumberjack.Logger{Filename: name, MaxSize: 1, MaxBackups: 2},
		now:      func() time.Time { return now },
		note: func(w io.Writer, msg string, args ...any) {
			fmt.Fprintln(w, append([]any{msg}, args...)...)
		},
	}
	defer w.Close()

	io.WriteString(w, "FIRST\n")
	free := fillDisk(t, name)
	_, err := io.WriteString(w, "WHILE-THE-DISK-IS-FULL\n")
	now = now.Add(rotationRetry + time.Second)
	free()
	if err == nil {
		t.Fatal("a write with the disk full did not fail, so this proves nothing")
	}
	io.WriteString(w, "AFTER-THE-RETRY\n")
	w.Close()

	all, _ := logFiles(t, dir)
	failed, works := strings.Index(all, "writing the log failed"), strings.Index(all, "works again")
	if failed < 0 || works < failed || !strings.Contains(all, "file too large") {
		t.Errorf("want why writing failed, then that it works again:\n%s", all)
	}
}

func lastLines(s string, n int) string {
	lines := strings.Split(strings.TrimRight(s, "\n"), "\n")
	if len(lines) > n {
		lines = lines[len(lines)-n:]
	}
	return strings.Join(lines, "\n")
}
