package listener

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lalobeq/alumia-agent-v2/internal/protocol"
)

func quietLog() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func testEncoder(t *testing.T) *protocol.Encoder {
	t.Helper()
	e, err := protocol.NewEncoder("Test")
	if err != nil {
		t.Fatalf("NewEncoder: %v", err)
	}
	return e
}

// connPair returns a connected client and server over loopback.
//
// Real sockets rather than net.Pipe, which is not a faithful stand-in once
// deadlines are involved: a pipe reports io.ErrClosedPipe from SetReadDeadline
// as soon as either end closes, where a socket accepts the deadline and lets
// the following read return a clean EOF. The idle watchdog sets a deadline
// before every read, so the difference is the whole behaviour under test.
func connPair(t *testing.T) (client *net.TCPConn, server net.Conn) {
	t.Helper()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listening: %v", err)
	}
	defer ln.Close()

	accepted := make(chan net.Conn, 1)
	go func() {
		c, err := ln.Accept()
		if err != nil {
			close(accepted)
			return
		}
		accepted <- c
	}()

	c, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("dialling: %v", err)
	}
	server = <-accepted
	if server == nil {
		t.Fatal("the listener never accepted")
	}
	return c.(*net.TCPConn), server
}

type syncBuf struct {
	mu sync.Mutex
	b  strings.Builder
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

// session runs a handler against a live connection and collects both what was
// written back to the peer and what was logged.
type harness struct {
	client  *net.TCPConn
	server  net.Conn
	replies *syncBuf
	logs    *syncBuf
	done    <-chan struct{}
	reading <-chan struct{}
}

func start(t *testing.T, sink Sink, idle time.Duration) *harness {
	t.Helper()

	logs := &syncBuf{}
	log := slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug}))

	client, server := connPair(t)
	done := make(chan struct{})
	go func() {
		defer close(done)
		Handle(sink, testEncoder(t), idle, log)(context.Background(), server)
	}()

	replies := &syncBuf{}
	reading := make(chan struct{})
	go func() {
		defer close(reading)
		io.Copy(replies, client)
	}()

	return &harness{
		client: client, server: server, replies: replies,
		logs: logs, done: done, reading: reading,
	}
}

// finish half-closes the write side so the handler sees a clean end of stream,
// then waits for it and for every reply to have been read back.
func (h *harness) finish(t *testing.T) (replies, logs string) {
	t.Helper()

	h.client.CloseWrite()
	select {
	case <-h.done:
	case <-time.After(settle):
		t.Fatal("the handler did not finish")
	}

	// In production the accept loop closes the connection once the handler
	// returns. This stands in for it; without it the reader below never sees
	// EOF and the test hangs rather than failing.
	h.server.Close()

	select {
	case <-h.reading:
	case <-time.After(settle):
		t.Fatal("the replies were never read back")
	}
	h.client.Close()
	return h.replies.String(), h.logs.String()
}

func noSink(context.Context, Batch) error { return nil }

// The reply that makes this a conversation. Without Version2.1 the link stays
// in V1, where chip records are fixed-width and nothing that follows is
// readable — and Timing & Scoring gives no other sign of which it is speaking.
func TestPongIsAnsweredWithTheVersion(t *testing.T) {
	h := start(t, noSink, time.Minute)
	io.WriteString(h.client, "Finish@Pong@$")
	replies, _ := h.finish(t)

	if want := "Test@AckPong@Version2.1@$"; replies != want {
		t.Errorf("replied %q, want %q", replies, want)
	}
}

func TestPingIsAnswered(t *testing.T) {
	h := start(t, noSink, time.Minute)
	io.WriteString(h.client, "T&S@Ping@$")
	replies, _ := h.finish(t)

	if want := "Test@AckPing@$"; replies != want {
		t.Errorf("replied %q, want %q", replies, want)
	}
}

func TestPassingIsStoredThenAcknowledged(t *testing.T) {
	var got []Batch
	var mu sync.Mutex

	h := start(t, func(_ context.Context, b Batch) error {
		mu.Lock()
		got = append(got, b)
		mu.Unlock()
		return nil
	}, time.Minute)

	io.WriteString(h.client, "10KM@Passing@t=13:11:30.904|c=0000041@t=13:12:21.830|c=0000039@1016@$")
	replies, _ := h.finish(t)

	if want := "Test@AckPassing@1016@$"; replies != want {
		t.Errorf("replied %q, want %q", replies, want)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(got) != 1 {
		t.Fatalf("the sink saw %d batches, want 1", len(got))
	}
	b := got[0]
	if b.Location != "10KM" {
		t.Errorf("Location = %q, want 10KM", b.Location)
	}
	if b.Function != protocol.FuncPassing {
		t.Errorf("Function = %q, want %q", b.Function, protocol.FuncPassing)
	}
	if len(b.Records) != 2 {
		t.Fatalf("got %d records, want 2", len(b.Records))
	}
	if b.Records[0]["c"] != "0000041" || b.Records[1]["c"] != "0000039" {
		t.Errorf("records are wrong or out of order: %v", b.Records)
	}
}

// A Marker answered with AckPassing is a well-formed reply that acknowledges
// nothing, and the sender goes on resending it every twenty seconds.
func TestMarkerIsAcknowledgedAsAMarker(t *testing.T) {
	h := start(t, noSink, time.Minute)
	io.WriteString(h.client, "Finish@Marker@t=11:03:40.347|mt=Gunshot|n=Gunshot 1@4@$")
	replies, _ := h.finish(t)

	if want := "Test@AckMarker@4@$"; replies != want {
		t.Errorf("replied %q, want %q", replies, want)
	}
}

// The one rule. An acknowledgement says the data is on disk; if it is not,
// there must be no acknowledgement.
func TestNothingIsAcknowledgedWhenTheSinkFails(t *testing.T) {
	h := start(t, func(context.Context, Batch) error {
		return errors.New("disk full")
	}, time.Minute)

	io.WriteString(h.client, "10KM@Passing@t=13:11:30.904|c=0000041@1016@$")
	replies, logs := h.finish(t)

	if replies != "" {
		t.Errorf("replied %q, want nothing at all", replies)
	}
	if !strings.Contains(logs, "not acknowledging") {
		t.Errorf("the log does not say the passings went unstored:\n%s", logs)
	}
}

// A failing sink must not end the connection. The peer has done nothing wrong,
// the disk may come back, and the sender stalls at ten unacknowledged messages
// rather than discarding anything.
func TestAFailingSinkDoesNotEndTheConnection(t *testing.T) {
	var calls int
	var mu sync.Mutex

	h := start(t, func(context.Context, Batch) error {
		mu.Lock()
		calls++
		mu.Unlock()
		return errors.New("disk full")
	}, time.Minute)

	io.WriteString(h.client, "10KM@Passing@t=13:11:30.904|c=1@1@$10KM@Passing@t=13:11:30.904|c=2@2@$T&S@Ping@$")
	replies, _ := h.finish(t)

	mu.Lock()
	defer mu.Unlock()
	if calls != 2 {
		t.Errorf("the sink was called %d times, want 2 — reading stopped early", calls)
	}
	if want := "Test@AckPing@$"; replies != want {
		t.Errorf("replied %q, want only the ping answered: %q", replies, want)
	}
}

// Ordering, not just outcome: the acknowledgement must not be on the wire until
// the sink has returned. A handler that replied first and stored afterwards
// would pass every test above.
func TestTheAcknowledgementWaitsForTheSink(t *testing.T) {
	release := make(chan struct{})
	entered := make(chan struct{})

	h := start(t, func(context.Context, Batch) error {
		close(entered)
		<-release
		return nil
	}, time.Minute)

	io.WriteString(h.client, "10KM@Passing@t=13:11:30.904|c=0000041@1016@$")

	select {
	case <-entered:
	case <-time.After(settle):
		t.Fatal("the sink was never called")
	}

	// The sink is still running. Nothing may have been promised yet.
	time.Sleep(50 * time.Millisecond)
	if early := h.replies.String(); early != "" {
		t.Fatalf("acknowledged %q before the sink returned", early)
	}

	close(release)
	replies, _ := h.finish(t)
	if want := "Test@AckPassing@1016@$"; replies != want {
		t.Errorf("replied %q, want %q", replies, want)
	}
}

func TestUnknownFunctionIsIgnoredWithoutReplying(t *testing.T) {
	h := start(t, noSink, time.Minute)
	io.WriteString(h.client, "Finish@Frobnicate@x@$T&S@Ping@$")
	replies, _ := h.finish(t)

	if want := "Test@AckPing@$"; replies != want {
		t.Errorf("replied %q, want the unknown function ignored and the ping answered", replies)
	}
}

// Ignored, as the specification asks, but said at Warn, once per function on a
// connection. Timing & Scoring sends nothing on its own that this agent does
// not implement, so a function it does not know is either the vendor adding
// one, worth one line, or a location name with an "@" in it, which the next
// test is about.
func TestAnUnknownFunctionIsWarnedOncePerConnection(t *testing.T) {
	h := start(t, noSink, time.Minute)
	io.WriteString(h.client, "Finish@Frobnicate@x@$Finish@Frobnicate@y@$T&S@Ping@$")
	replies, logs := h.finish(t)

	if want := "Test@AckPing@$"; replies != want {
		t.Errorf("replied %q, want the unknown function ignored and the ping answered", replies)
	}
	if n := strings.Count(logs, "level=WARN"); n != 1 {
		t.Errorf("%d warnings for one unknown function sent twice, want 1:\n%s", n, logs)
	}
	if !strings.Contains(logs, "function=Frobnicate") {
		t.Errorf("the warning does not name the function:\n%s", logs)
	}
}

// The functions warned about are remembered for the connection, so a peer
// that sends a new name in every message would grow that set without end. It
// stops at unknownFunctionsWarned, and the rest go to debug.
func TestUnknownFunctionWarningsAreBounded(t *testing.T) {
	h := start(t, noSink, time.Minute)
	for i := range unknownFunctionsWarned + 5 {
		io.WriteString(h.client, fmt.Sprintf("Finish@Frob%d@x@$", i))
	}
	_, logs := h.finish(t)

	if n := strings.Count(logs, "level=WARN"); n != unknownFunctionsWarned {
		t.Errorf("%d warnings for %d different unknown functions, want %d", n, unknownFunctionsWarned+5, unknownFunctionsWarned)
	}
}

// A location name with an "@" in it moves every field one place right, since
// the format cannot escape one: Fin@ish reads as location Fin sending a
// function called ish. Everything that location sent was ignored, its Pong
// included, so nothing was answered or stored, and the log said nothing at
// info. Nothing is lost, since the sender keeps what is not acknowledged, but
// the location never reached the server and nobody was told why. Found by the
// verifier on 22 Nov 2026.
func TestALocationNameWithAnAtIsSaidToHaveOne(t *testing.T) {
	h := start(t, noSink, time.Minute)
	io.WriteString(h.client, "Fin@ish@Pong@$Fin@ish@Passing@t=13:11:30.904|c=0000041@7@$")
	replies, logs := h.finish(t)

	if replies != "" {
		t.Errorf("replied %q, want nothing: the messages cannot be read as what they are", replies)
	}
	var warn string
	for _, line := range strings.Split(logs, "\n") {
		if strings.Contains(line, "level=WARN") {
			warn = line
		}
	}
	if !strings.Contains(warn, "location=Fin@ish") || !strings.Contains(warn, "function=Pong") {
		t.Errorf("no warning naming the location as Fin@ish and the function as Pong:\n%s", logs)
	}
}

// A message that cannot be read costs that message and nothing else. Killing
// the connection would throw away every passing queued behind it.
func TestMalformedMessageIsSkipped(t *testing.T) {
	h := start(t, noSink, time.Minute)
	io.WriteString(h.client, "Finish@Pong@$@$T&S@Ping@$")
	replies, logs := h.finish(t)

	if want := "Test@AckPong@Version2.1@$Test@AckPing@$"; replies != want {
		t.Errorf("replied %q, want both good messages answered: %q", replies, want)
	}
	if !strings.Contains(logs, "discarding a message") {
		t.Errorf("the bad message was not reported:\n%s", logs)
	}
}

// A framing failure is different in kind: this format has no resynchronisation
// marker, so the next apparent boundary would be a guess.
func TestTruncatedStreamEndsTheConnection(t *testing.T) {
	h := start(t, noSink, time.Minute)
	io.WriteString(h.client, "Finish@Pong@$10KM@Passing@c=1")
	replies, logs := h.finish(t)

	if want := "Test@AckPong@Version2.1@$"; replies != want {
		t.Errorf("replied %q, want only the complete message answered", replies)
	}
	if !strings.Contains(logs, "dropping the connection") || !strings.Contains(logs, "mid-message") {
		t.Errorf("the log does not say why the connection dropped:\n%s", logs)
	}
}

func TestOversizeMessageEndsTheConnection(t *testing.T) {
	h := start(t, noSink, time.Minute)
	io.WriteString(h.client, "Finish@Pong@$"+strings.Repeat("A", protocol.MaxMessageSize+1)+"@$T&S@Ping@$")
	replies, _ := h.finish(t)

	if want := "Test@AckPong@Version2.1@$"; replies != want {
		t.Errorf("replied %q, want only the message before the oversize one", replies)
	}
}

// A clean end of stream is not a failure and must not be logged as one.
func TestCleanCloseIsSilent(t *testing.T) {
	h := start(t, noSink, time.Minute)
	io.WriteString(h.client, "Finish@Pong@$")
	_, logs := h.finish(t)

	if strings.Contains(logs, "level=ERROR") || strings.Contains(logs, "level=WARN") {
		t.Errorf("a clean close was reported as a problem:\n%s", logs)
	}
}

func TestHandleAcceptsANilLogger(t *testing.T) {
	client, server := connPair(t)
	defer client.Close()

	done := make(chan struct{})
	var calls int
	go func() {
		defer close(done)
		Handle(func(context.Context, Batch) error { calls++; return nil },
			testEncoder(t), time.Minute, nil)(context.Background(), server)
	}()

	io.WriteString(client, "10KM@Passing@t=13:11:30.904|c=1@1@$")
	client.CloseWrite()

	select {
	case <-done:
	case <-time.After(settle):
		t.Fatal("the handler did not finish")
	}
	if calls != 1 {
		t.Errorf("the sink was called %d times, want 1", calls)
	}
}

func TestSurvivable(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{"unsupported", protocol.ErrUnsupported, true},
		{"malformed", protocol.ErrMalformed, true},
		{"truncated", protocol.ErrTruncated, false},
		{"closed from this side", net.ErrClosed, false},
		{"something from nowhere", errors.New("boom"), false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := survivable(quietLog(), "peer", tc.err); got != tc.want {
				t.Errorf("survivable(%v) = %v, want %v", tc.err, got, tc.want)
			}
		})
	}
}

// A Passing with one record that will not parse is handed to the sink whole:
// the good records as records, the bad one as it arrived. Once the sink has
// stored both, it is acknowledged. It used to cost the whole message, on the
// grounds that the sender would send it again; but the sender resends the same
// bytes, so the same record failed every time and the good ones beside it were
// never stored.
//
// The bad record is logged as a warning, with the message number, so the line
// can be matched to what Timing & Scoring shows.
func TestPassingWithABadRecordIsStoredWhole(t *testing.T) {
	var got []Batch
	var mu sync.Mutex

	h := start(t, func(_ context.Context, b Batch) error {
		mu.Lock()
		got = append(got, b)
		mu.Unlock()
		return nil
	}, time.Minute)

	io.WriteString(h.client, "10KM@Passing@t=13:11:30.904|c=1@c=2|garbage@t=13:11:30.904|c=3@1016@$T&S@Ping@$")
	replies, logs := h.finish(t)

	mu.Lock()
	defer mu.Unlock()
	if len(got) != 1 {
		t.Fatalf("the sink was called %d times, want once", len(got))
	}
	if n := len(got[0].Records); n != 2 {
		t.Errorf("%d readable records reached the sink, want 2", n)
	}
	if u := got[0].Unreadable; len(u) != 1 || u[0].Raw != "c=2|garbage" {
		t.Errorf("unreadable records %v, want only %q", u, "c=2|garbage")
	}
	if want := "Test@AckPassing@1016@$Test@AckPing@$"; replies != want {
		t.Errorf("replied %q, want %q", replies, want)
	}
	if !strings.Contains(logs, "could not be read") || !strings.Contains(logs, "number=1016") {
		t.Errorf("the bad record was not reported with its message number:\n%s", logs)
	}
}

// A sender that leaves the message number off puts its last record where the
// number goes. Taken as the number, it was acknowledged, and that record was
// never stored: the one acknowledgement this package sent for data it did not
// have. Now nothing reaches the sink and nothing is acknowledged.
func TestALastFieldThatIsARecordIsNotTakenAsTheNumber(t *testing.T) {
	var calls int
	var mu sync.Mutex

	h := start(t, func(context.Context, Batch) error {
		mu.Lock()
		calls++
		mu.Unlock()
		return nil
	}, time.Minute)

	io.WriteString(h.client, "10KM@Passing@t=13:11:30.904|c=0000041@t=13:11:30.904|c=0000039@$T&S@Ping@$")
	replies, _ := h.finish(t)

	mu.Lock()
	defer mu.Unlock()
	if calls != 0 {
		t.Errorf("the sink was called %d times for a message with no number", calls)
	}
	if want := "Test@AckPing@$"; replies != want {
		t.Errorf("replied %q, want only the ping answered", replies)
	}
}

// Stored, but the message number carries a character the format gives meaning
// to, so no acknowledgement can be built for it. The passings are safe and the
// sender does not know: it will send them again, and they will be stored twice.
// That duplicate is what content-derived identity in Phase 3 is for.
func TestStoredButUnacknowledgeable(t *testing.T) {
	var calls int
	var mu sync.Mutex

	h := start(t, func(context.Context, Batch) error {
		mu.Lock()
		calls++
		mu.Unlock()
		return nil
	}, time.Minute)

	// The number here is "a$b". It frames cleanly, because the "$" is not
	// preceded by an "@", but it cannot be written back out.
	io.WriteString(h.client, "10KM@Passing@t=13:11:30.904|c=1@a$b@$")
	replies, logs := h.finish(t)

	mu.Lock()
	defer mu.Unlock()
	if calls != 1 {
		t.Errorf("the sink was called %d times, want 1 — it should still be stored", calls)
	}
	if replies != "" {
		t.Errorf("replied %q, want nothing", replies)
	}
	if !strings.Contains(logs, "cannot be acknowledged") {
		t.Errorf("the log does not say it was stored but unacknowledgeable:\n%s", logs)
	}
}

// At debug, the wire is recorded in both directions -- and a message the parser
// rejects is recorded in full.
//
// This exists for the first meeting with a real exporter. Until then every
// message this agent has ever seen was produced by a program in this
// repository, written from the same manual; the first thing a real one sends
// that nobody anticipated is the most valuable line in the log, and before this
// it survived only as a 64-character excerpt inside an error.
func TestAtDebugTheWireIsRecordedBothWays(t *testing.T) {
	h := start(t, func(context.Context, Batch) error { return nil }, time.Second)

	// One that parses, and one that cannot.
	//
	// The unreadable one took two attempts to get right, and both failures are
	// worth leaving written down.
	//
	// It must be longer than the 64 characters a parse error quotes back, with
	// its distinguishing part past that point: a shorter one fits inside the
	// excerpt and the test then passes whether the raw line is written before
	// parsing or after it.
	//
	// And it must genuinely fail to parse. The second attempt was
	// "garbage=yes|...TAIL@1", which looks like nonsense and is not: the
	// envelope is source@function, so it parsed cleanly with a silly source
	// name and function "1". No "@" at all is what the parser actually refuses.
	junk := strings.Repeat("x", 80) + "TAIL_PAST_THE_EXCERPT@$"
	io.WriteString(h.client, "MAT1@Passing@t=13:11:04.123|c=0001011@7@$")
	io.WriteString(h.client, junk)
	_, logs := h.finish(t)

	if !strings.Contains(logs, "c=0001011") {
		t.Errorf("the received message was not logged in full:\n%s", logs)
	}
	if !strings.Contains(logs, "AckPassing") {
		t.Errorf("the reply was not logged:\n%s", logs)
	}
	// The whole point: the one it could not read is there whole, rather than as
	// an excerpt of an error message.
	if !strings.Contains(logs, "TAIL_PAST_THE_EXCERPT") {
		t.Errorf("a message that failed to parse was not recorded past the "+
			"64-character excerpt:\n%s", logs)
	}
}

// And at info it costs nothing: nothing from the wire reaches the log.
//
// A race is thousands of messages. An agent writing every one of them to disk
// at a venue would bury the lines that say something went wrong under the
// passings it is already storing correctly, and rotate them away.
func TestAtInfoTheWireIsNotRecorded(t *testing.T) {
	logs := &syncBuf{}
	log := slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelInfo}))

	client, server := connPair(t)
	done := make(chan struct{})
	go func() {
		defer close(done)
		Handle(func(context.Context, Batch) error { return nil },
			testEncoder(t), time.Second, log)(context.Background(), server)
	}()
	go io.Copy(io.Discard, client)

	if _, err := io.WriteString(client, "MAT1@Passing@t=13:11:04.123|c=0001011@7@$"); err != nil {
		t.Fatalf("write: %v", err)
	}
	client.CloseWrite()
	select {
	case <-done:
	case <-time.After(settle):
		t.Fatal("the handler did not finish")
	}
	server.Close()

	if out := logs.String(); strings.Contains(out, "c=0001011") || strings.Contains(out, "raw=") {
		t.Errorf("the wire reached the log at info level:\n%s", out)
	}
}

// The warning that an unreadable record is being kept was logged before the
// sink ran, so it said "keeping it as it arrived" when the write then failed
// and nothing was kept. Found by the verifier on 21 Nov 2026. It is said once
// the record is stored, and not when it is not.
func TestAnUnreadableRecordIsSaidToBeKeptOnlyOnceItIs(t *testing.T) {
	h := start(t, func(context.Context, Batch) error {
		return errors.New("disk full")
	}, time.Minute)

	io.WriteString(h.client, "10KM@Passing@t=13:11:30.904|c=1@c=2|garbage@1016@$")
	replies, logs := h.finish(t)

	if replies != "" {
		t.Errorf("replied %q to a message that was not stored", replies)
	}
	if strings.Contains(logs, "keeping it as it arrived") {
		t.Errorf("the log says the unreadable record is kept, and the write failed:\n%s", logs)
	}
	if !strings.Contains(logs, "not acknowledging") {
		t.Errorf("the failed write is not in the log:\n%s", logs)
	}
}
