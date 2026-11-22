package listener

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// watch runs a handler against a live connection with a given idle timeout and
// hands back the connection so the test can drive it directly. Unlike the
// harness in conn_test.go it does not half-close: the whole point of most of
// these is what happens when nothing is said at all.
//
// Through Handle, the one the program calls, so a test using watch sees the
// floor the program gets, and fails if Handle stops passing it.
func watch(t *testing.T, idle time.Duration, sink Sink) (client *net.TCPConn, logs *syncBuf, done <-chan struct{}) {
	t.Helper()
	return serve(t, func(log *slog.Logger) Handler {
		return Handle(sink, testEncoder(t), idle, log)
	})
}

// watchWithFloor is watch with the message limit's floor given. The tests of
// the limit pass 0, so that it is four times their idle timeout; with the
// floor of production they would wait ten minutes, or pass without testing
// anything.
func watchWithFloor(t *testing.T, idle, floor time.Duration, sink Sink) (client *net.TCPConn, logs *syncBuf, done <-chan struct{}) {
	t.Helper()
	return serve(t, func(log *slog.Logger) Handler {
		return handle(sink, testEncoder(t), idle, floor, log)
	})
}

// serve runs the Handler that h builds, with a log the test can read, against
// one end of a live connection, and hands back the other end.
func serve(t *testing.T, h func(*slog.Logger) Handler) (client *net.TCPConn, logs *syncBuf, done <-chan struct{}) {
	t.Helper()

	logs = &syncBuf{}
	log := slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug}))

	c, server := connPair(t)
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		defer server.Close()
		h(log)(context.Background(), server)
	}()
	return c, logs, finished
}

func mustReturn(t *testing.T, done <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(settle):
		t.Fatalf("%s did not finish within %v", what, settle)
	}
}

// A peer that says nothing holds a connection slot. TCP keepalive finds one
// whose machine has gone, in about two and a half minutes, but not one whose
// program has hung while the machine answers the probes. A timeout sees both.
func TestWatchdogClosesASilentConnection(t *testing.T) {
	client, logs, done := watch(t, 80*time.Millisecond, noSink)
	defer client.Close()

	start := time.Now()
	mustReturn(t, done, "a handler on a silent connection")

	if waited := time.Since(start); waited > settle/2 {
		t.Errorf("took %v to notice silence", waited)
	}
	if out := logs.String(); !strings.Contains(out, "stopped responding") {
		t.Errorf("the log does not name the timeout:\n%s", out)
	}
}

// The trap this watchdog is named for. A hundred-record Passing arriving over a
// slow link takes far longer than the idle timeout and is the healthiest thing
// that can happen here. What is bounded is the pause between arrivals.
func TestWatchdogDoesNotPunishASlowMessage(t *testing.T) {
	const idle = 150 * time.Millisecond
	msg := "10KM@Passing@t=13:11:30.904|c=0000041@1016@$"

	var mu sync.Mutex
	var batches int

	client, logs, done := watch(t, idle, func(context.Context, Batch) error {
		mu.Lock()
		batches++
		mu.Unlock()
		return nil
	})
	defer client.Close()

	for _, chunk := range splitInto(msg, 6) {
		if _, err := io.WriteString(client, chunk); err != nil {
			t.Fatalf("writing: %v", err)
		}
		time.Sleep(idle / 3)
	}
	client.CloseWrite()
	mustReturn(t, done, "a handler fed a slow message")

	mu.Lock()
	defer mu.Unlock()
	if batches != 1 {
		t.Errorf("the sink saw %d batches, want 1 — the slow arrival was cut off:\n%s",
			batches, logs.String())
	}
	if out := logs.String(); strings.Contains(out, "stopped responding") {
		t.Errorf("a message arriving in pieces was treated as silence:\n%s", out)
	}
}

func splitInto(s string, n int) []string {
	size := (len(s) + n - 1) / n
	var out []string
	for i := 0; i < len(s); i += size {
		out = append(out, s[i:min(i+size, len(s))])
	}
	return out
}

// Our own close of the connection must not be reported as a failure. It is the
// same trap the accept loop has, arriving by another route.
func TestClosingFromThisSideIsNotAFailure(t *testing.T) {
	var server net.Conn
	logs := &syncBuf{}
	log := slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug}))

	client, srv := connPair(t)
	defer client.Close()
	server = srv

	delivered := make(chan struct{}, 1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		Handle(func(context.Context, Batch) error { delivered <- struct{}{}; return nil },
			testEncoder(t), time.Minute, log)(context.Background(), server)
	}()

	io.WriteString(client, "10KM@Passing@t=13:11:30.904|c=1@1@$")
	select {
	case <-delivered:
	case <-time.After(settle):
		t.Fatal("the passing was never delivered")
	}

	server.Close()
	mustReturn(t, done, "a handler whose connection was closed from this side")

	if out := logs.String(); strings.Contains(out, "level=ERROR") {
		t.Errorf("closing the connection ourselves was logged as a failure:\n%s", out)
	}
}

// A connection closed from this side while a message is being handled, here
// from inside the sink, is not a failure: the reply's deadline call fails on
// it, and that is not logged as an error. This test was named for the read's
// deadline call and never reached it, since the reply comes first; that one is
// TestAFailedReadDeadlineIsReturnedNotReadPast.
func TestAConnectionClosedWhileHandlingIsNotAFailure(t *testing.T) {
	logs := &syncBuf{}
	log := slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug}))

	client, server := connPair(t)
	defer client.Close()

	done := make(chan struct{})
	go func() {
		defer close(done)
		// Closing from inside the sink means the next loop iteration calls
		// SetReadDeadline on a connection that is already gone.
		Handle(func(context.Context, Batch) error { server.Close(); return nil },
			testEncoder(t), time.Minute, log)(context.Background(), server)
	}()

	io.WriteString(client, "10KM@Passing@t=13:11:30.904|c=1@1@$T&S@Ping@$")
	mustReturn(t, done, "a handler whose deadline call failed")

	if out := logs.String(); strings.Contains(out, "level=ERROR") {
		t.Errorf("a connection closed from this side was logged as a failure:\n%s", out)
	}
}

func TestEmptyStreamDeliversNothing(t *testing.T) {
	var mu sync.Mutex
	var batches int

	client, _, done := watch(t, time.Minute, func(context.Context, Batch) error {
		mu.Lock()
		batches++
		mu.Unlock()
		return nil
	})
	client.CloseWrite()
	mustReturn(t, done, "a handler on an empty stream")
	client.Close()

	mu.Lock()
	defer mu.Unlock()
	if batches != 0 {
		t.Errorf("the sink saw %d batches from nothing", batches)
	}
}

// stallConn is a peer that has stopped reading: it delivers one message and
// then refuses every write with a timeout.
//
// A fake rather than a real socket, because filling loopback buffers to force a
// genuine write stall is not reproducible — the kernel resizes them, and
// whether the read or the write blocks first is not something this test
// controls. Whether a deadline is enforced is the standard library's business;
// what belongs here is that one is set, and that a write timeout ends the
// connection saying which direction failed.
type stallConn struct {
	net.Conn
	once      sync.Once
	deadlines int32
}

func (c *stallConn) Read(p []byte) (int, error) {
	first := false
	c.once.Do(func() { first = true })
	if !first {
		return 0, io.EOF
	}
	return copy(p, "T&S@Ping@$"), nil
}

func (c *stallConn) Write([]byte) (int, error)       { return 0, os.ErrDeadlineExceeded }
func (c *stallConn) SetReadDeadline(time.Time) error { return nil }
func (c *stallConn) SetWriteDeadline(time.Time) error {
	atomic.AddInt32(&c.deadlines, 1)
	return nil
}
func (c *stallConn) Close() error { return nil }
func (c *stallConn) RemoteAddr() net.Addr {
	return &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 3097}
}

// The watchdog has to bound both directions. A peer that stops reading blocks a
// write exactly as thoroughly as a peer that stops sending blocks a read, and a
// goroutine stuck in Write holds a connection slot just the same.
func TestWatchdogBoundsRepliesToo(t *testing.T) {
	logs := &syncBuf{}
	log := slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug}))

	conn := &stallConn{}
	done := make(chan struct{})
	go func() {
		defer close(done)
		Handle(noSink, testEncoder(t), 250*time.Millisecond, log)(context.Background(), conn)
	}()
	mustReturn(t, done, "a handler whose reply timed out")

	if n := atomic.LoadInt32(&conn.deadlines); n == 0 {
		t.Error("no write deadline was set before replying")
	}
	out := logs.String()
	if !strings.Contains(out, "stopped responding") {
		t.Errorf("the log does not name the timeout:\n%s", out)
	}
	if !strings.Contains(out, "writing a reply") {
		t.Errorf("the log does not say it was the write that stalled:\n%s", out)
	}
}

// A peer that keeps sending, a byte at a time, and never finishes a message
// was never cut: each byte reset the silence limit, so the connection slot was
// held until 256 KB had arrived, which at a byte every few minutes is years.
// The message limit, a multiple of the idle timeout, bounds that, and the log
// says which limit it was.
func TestWatchdogClosesAPeerThatNeverFinishesAMessage(t *testing.T) {
	const idle = 100 * time.Millisecond
	client, logs, done := watchWithFloor(t, idle, 0, noSink)
	defer client.Close()

	stop := make(chan struct{})
	defer close(stop)
	go func() {
		tick := time.NewTicker(idle / 2)
		defer tick.Stop()
		for {
			select {
			case <-stop:
				return
			case <-tick.C:
				if _, err := io.WriteString(client, "x"); err != nil {
					return
				}
			}
		}
	}()

	start := time.Now()
	mustReturn(t, done, "a handler fed a message that never ends")
	if waited := time.Since(start); waited > 10*idle {
		t.Errorf("took %v to close it, want soon after %v", waited, messageLimitFactor*idle)
	}
	// The message line itself, not the words anywhere: the error carried in
	// the silence limit's line contains them too, so a check on the words
	// passed with the message limit logged as "stopped responding".
	out := logs.String()
	if !strings.Contains(out, `msg="closing a connection that has completed no message for too long"`) {
		t.Errorf("the log does not name the message limit:\n%s", out)
	}
	if strings.Contains(out, "stopped responding") {
		t.Errorf("a peer that was sending was reported as silent:\n%s", out)
	}
}

// The message limit restarts with every message. Three slow messages in a
// row, each arriving over about twice the idle timeout, take longer together
// than the limit, and every one of them is healthy.
func TestTheMessageLimitRestartsWithEachMessage(t *testing.T) {
	const idle = 100 * time.Millisecond
	var batches atomic.Int32
	client, logs, done := watchWithFloor(t, idle, 0, func(context.Context, Batch) error {
		batches.Add(1)
		return nil
	})
	defer client.Close()
	go io.Copy(io.Discard, client) // take the acknowledgements

	for i := range 3 {
		msg := "10KM@Passing@t=13:11:30.904|c=000004" + string(rune('1'+i)) + "@101" + string(rune('6'+i)) + "@$"
		for _, chunk := range splitInto(msg, 6) {
			if _, err := io.WriteString(client, chunk); err != nil {
				t.Fatalf("writing: %v", err)
			}
			time.Sleep(idle / 3)
		}
	}
	client.CloseWrite()
	mustReturn(t, done, "a handler fed three slow messages")

	if n := batches.Load(); n != 3 {
		t.Errorf("the sink saw %d messages, want 3:\n%s", n, logs.String())
	}
	if out := logs.String(); strings.Contains(out, "completed no message") {
		t.Errorf("slow, complete messages were cut by the message limit:\n%s", out)
	}
}

// Time the agent spends on a message, in a slow sink, is not the sender's.
// The limit restarts once a message has been handled, so a write that takes
// five idle timeouts does not cut the connection the next message arrives on.
func TestTheAgentsOwnWorkDoesNotCountAgainstTheSender(t *testing.T) {
	const idle = 100 * time.Millisecond
	var batches atomic.Int32
	client, logs, done := watchWithFloor(t, idle, 0, func(context.Context, Batch) error {
		if batches.Add(1) == 1 {
			time.Sleep(5 * idle) // a slow disk
		}
		return nil
	})
	defer client.Close()

	io.WriteString(client, "10KM@Passing@t=13:11:30.904|c=0000041@1016@$")
	ack := "Test@AckPassing@1016@$"
	client.SetReadDeadline(time.Now().Add(settle))
	if _, err := io.ReadFull(client, make([]byte, len(ack))); err != nil {
		t.Fatalf("reading the first acknowledgement: %v\n%s", err, logs.String())
	}
	io.WriteString(client, "10KM@Passing@t=13:11:30.904|c=0000042@1017@$")
	client.CloseWrite()
	mustReturn(t, done, "a handler behind a slow sink")

	if n := batches.Load(); n != 2 {
		t.Errorf("the sink saw %d messages, want 2: the slow write was counted against the sender:\n%s",
			n, logs.String())
	}
}

// The message limit has a floor, so a short idle timeout does not make it a
// limit on how long a healthy message may take. Four times idle_timeout was
// all it was: at a 10 s setting, which the drills use, 40 s, while a 50 KB
// message at 1 KB/s needs 50. The sender resends the same bytes at the same
// speed, so the cut came back on every connection and the message never
// arrived. Found by the verifier on 21 Nov 2026. Through Handle, with the floor
// it has in production; scaled down, a message over twice the old limit whose
// bytes never pause for a third of the idle timeout.
func TestAShortIdleTimeoutDoesNotCutASlowHealthyMessage(t *testing.T) {
	const idle = 100 * time.Millisecond
	var batches atomic.Int32
	client, logs, done := watch(t, idle, func(context.Context, Batch) error {
		batches.Add(1)
		return nil
	})
	defer client.Close()
	go io.Copy(io.Discard, client)

	msg := "10KM@Passing@t=13:11:30.904|c=0000041@1016@$"
	for _, chunk := range splitInto(msg, 25) { // about 25 × 33 ms, over twice 4 × idle
		if _, err := io.WriteString(client, chunk); err != nil {
			t.Fatalf("writing: %v\n%s", err, logs.String())
		}
		time.Sleep(idle / 3)
	}
	client.CloseWrite()
	mustReturn(t, done, "a handler fed one slow, healthy message")

	if n := batches.Load(); n != 1 {
		t.Errorf("the sink saw %d messages, want 1: a healthy message was cut:\n%s", n, logs.String())
	}
}

// deadlineFails is a connection whose read deadline cannot be set.
type deadlineFails struct {
	net.Conn
	reads int
}

func (c *deadlineFails) SetReadDeadline(time.Time) error { return errors.New("deadline refused") }
func (c *deadlineFails) Read([]byte) (int, error)        { c.reads++; return 0, io.EOF }

// Setting the deadline is itself a call that can fail, and it happens before
// the read. Its error must be returned, not read past: reading on without a
// deadline is how a watchdog silently stops being one. No test reached this
// branch until the verifier found it unrun on 21 Nov 2026.
func TestAFailedReadDeadlineIsReturnedNotReadPast(t *testing.T) {
	c := &deadlineFails{}
	ic := &idleConn{Conn: c, idle: time.Minute, limit: time.Hour}
	ic.waiting()
	_, err := ic.Read(make([]byte, 8))
	if err == nil || !strings.Contains(err.Error(), "deadline refused") {
		t.Errorf("Read = %v, want the deadline's error", err)
	}
	if c.reads != 0 {
		t.Errorf("read %d times on a connection whose deadline was not set", c.reads)
	}
}
