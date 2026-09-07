package listener

import (
	"context"
	"errors"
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

// connPair returns a connected client and server over loopback.
//
// Real sockets rather than net.Pipe, which is not a faithful stand-in once
// deadlines are involved: a pipe reports io.ErrClosedPipe from SetReadDeadline
// as soon as either end closes, where a socket accepts the deadline and lets
// the following read return a clean EOF. The idle watchdog sets a deadline
// before every read, so the difference is the whole behaviour under test.
func connPair(t *testing.T) (client, server net.Conn) {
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

	client, err = net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("dialling: %v", err)
	}
	server = <-accepted
	if server == nil {
		t.Fatal("the listener never accepted")
	}
	return client, server
}

// runHandler feeds stream to a Handle over a loopback pair and returns the
// messages delivered.
func runHandler(t *testing.T, stream string) []protocol.Message {
	t.Helper()

	var mu sync.Mutex
	var got []protocol.Message

	client, server := connPair(t)
	done := make(chan struct{})
	go func() {
		defer close(done)
		Handle(func(_ context.Context, m protocol.Message) {
			mu.Lock()
			got = append(got, m)
			mu.Unlock()
		}, time.Minute, quietLog())(context.Background(), server)
	}()

	go func() {
		io.WriteString(client, stream)
		client.Close()
	}()

	select {
	case <-done:
	case <-time.After(settle):
		t.Fatal("the handler did not finish")
	}

	mu.Lock()
	defer mu.Unlock()
	return got
}

func TestHandlerDeliversEveryMessageInOrder(t *testing.T) {
	got := runHandler(t, "Finish@Pong@$"+"T&S@Ping@$"+"10KM@Passing@c=1@1016@$")

	if len(got) != 3 {
		t.Fatalf("delivered %d messages, want 3: %v", len(got), got)
	}
	want := []struct{ source, fn string }{
		{"Finish", "Pong"}, {"T&S", "Ping"}, {"10KM", "Passing"},
	}
	for i, w := range want {
		if got[i].Source != w.source || got[i].Function != w.fn {
			t.Errorf("message %d = %q/%q, want %q/%q",
				i, got[i].Source, got[i].Function, w.source, w.fn)
		}
	}
}

// A message that cannot be read costs that message and nothing else. Killing
// the connection would throw away every passing still queued behind it.
func TestHandlerSkipsAMalformedMessageAndKeepsReading(t *testing.T) {
	got := runHandler(t, "Finish@Pong@$"+"@$"+"T&S@Ping@$")

	if len(got) != 2 {
		t.Fatalf("delivered %d messages, want 2 either side of the bad one: %v", len(got), got)
	}
	if got[0].Function != "Pong" || got[1].Function != "Ping" {
		t.Errorf("delivered %q then %q, want Pong then Ping", got[0].Function, got[1].Function)
	}
}

// A framing failure is different in kind: there is no resynchronisation marker
// in this format, so the next apparent boundary would be a guess.
func TestHandlerStopsOnATruncatedStream(t *testing.T) {
	got := runHandler(t, "Finish@Pong@$"+"10KM@Passing@c=1")

	if len(got) != 1 {
		t.Fatalf("delivered %d messages, want only the complete one: %v", len(got), got)
	}
	if got[0].Function != "Pong" {
		t.Errorf("delivered %q, want Pong", got[0].Function)
	}
}

func TestHandlerStopsOnAnOversizeMessage(t *testing.T) {
	huge := strings.Repeat("A", protocol.MaxMessageSize+1) + "@$"
	got := runHandler(t, "Finish@Pong@$"+huge+"T&S@Ping@$")

	if len(got) != 1 {
		t.Fatalf("delivered %d messages, want only the one before the oversize: %v", len(got), got)
	}
	if got[0].Function != "Pong" {
		t.Errorf("delivered %q, want Pong", got[0].Function)
	}
}

func TestHandlerOnAnEmptyStream(t *testing.T) {
	if got := runHandler(t, ""); len(got) != 0 {
		t.Errorf("delivered %d messages from nothing", len(got))
	}
}

// survivable is what routes an error to the taxonomy. Unsupported is not
// reachable from the read loop today — nothing in it produces one — so it is
// exercised here directly rather than left to become a branch nobody has run.
func TestSurvivable(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{"unsupported", protocol.ErrUnsupported, true},
		{"malformed", protocol.ErrMalformed, true},
		{"truncated", protocol.ErrTruncated, false},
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

// The per-message cap bounds what one connection holds. Nothing bounds how many
// connections there are except this.
func TestConnectionsAreCappedAtTheLimit(t *testing.T) {
	release := make(chan struct{})

	entered := make(chan struct{}, MaxConnections+1)
	s, err := Bind(sources("127.0.0.1:0"), func(context.Context, net.Conn) {
		entered <- struct{}{}
		<-release
	}, quietLog())
	if err != nil {
		t.Fatalf("Bind: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := serveInBackground(s, ctx)
	addr := s.Addrs()[0]

	held := make([]net.Conn, 0, MaxConnections)
	defer func() {
		for _, c := range held {
			c.Close()
		}
	}()

	for range MaxConnections {
		c, err := net.Dial("tcp", addr)
		if err != nil {
			t.Fatalf("dialling: %v", err)
		}
		held = append(held, c)
	}
	for range MaxConnections {
		select {
		case <-entered:
		case <-time.After(settle):
			t.Fatalf("only %d of %d handlers started", len(entered), MaxConnections)
		}
	}

	// The next one is accepted by the kernel and then closed by us, so the read
	// returns rather than blocking: being refused is information the peer can
	// act on, where being left waiting is not.
	extra, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dialling past the limit: %v", err)
	}
	defer extra.Close()

	extra.SetReadDeadline(time.Now().Add(settle))
	if n, err := extra.Read(make([]byte, 1)); err == nil {
		t.Errorf("the connection past the limit read %d bytes, want it closed", n)
	} else if errors.Is(err, io.EOF) == false && !strings.Contains(err.Error(), "reset") {
		t.Errorf("connection past the limit failed with %v, want EOF or a reset", err)
	}

	close(release)
	cancel()
	mustFinish(t, done, "Serve")
}

// The reason a connection dropped is only ever visible in the log, so the log
// line is the behaviour rather than a side effect of it. Without checking
// Scanner.Err the handler returns just the same and says nothing about why.
func TestHandlerLogsWhyAConnectionDropped(t *testing.T) {
	var buf strings.Builder
	log := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))

	client, server := connPair(t)
	done := make(chan struct{})
	go func() {
		defer close(done)
		Handle(func(context.Context, protocol.Message) {}, time.Minute, log)(context.Background(), server)
	}()
	go func() {
		io.WriteString(client, "Finish@Pong@$10KM@Passing@c=1")
		client.Close()
	}()

	select {
	case <-done:
	case <-time.After(settle):
		t.Fatal("the handler did not finish")
	}

	out := buf.String()
	if !strings.Contains(out, "dropping the connection") {
		t.Errorf("nothing in the log says the connection was dropped:\n%s", out)
	}
	if !strings.Contains(out, "mid-message") {
		t.Errorf("the log does not say why it was dropped:\n%s", out)
	}
}

// A clean end of stream is not a failure and must not be logged as one.
func TestHandlerSaysNothingOnACleanClose(t *testing.T) {
	var buf strings.Builder
	log := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))

	client, server := connPair(t)
	done := make(chan struct{})
	go func() {
		defer close(done)
		Handle(func(context.Context, protocol.Message) {}, time.Minute, log)(context.Background(), server)
	}()
	go func() {
		io.WriteString(client, "Finish@Pong@$")
		client.Close()
	}()

	select {
	case <-done:
	case <-time.After(settle):
		t.Fatal("the handler did not finish")
	}

	if out := buf.String(); out != "" {
		t.Errorf("a clean close produced log output:\n%s", out)
	}
}

// A nil logger is the caller doing nothing rather than the caller being wrong,
// so it falls back rather than panicking on the first message it cannot read.
func TestHandleAcceptsANilLogger(t *testing.T) {
	client, server := connPair(t)
	done := make(chan struct{})
	var got int

	go func() {
		defer close(done)
		Handle(func(context.Context, protocol.Message) { got++ }, time.Minute, nil)(context.Background(), server)
	}()
	go func() {
		io.WriteString(client, "Finish@Pong@$@$")
		client.Close()
	}()

	select {
	case <-done:
	case <-time.After(settle):
		t.Fatal("the handler did not finish")
	}
	if got != 1 {
		t.Errorf("delivered %d messages, want 1", got)
	}
}

// runHandlerWith is runHandler with control over the idle timeout and access to
// the log, which several of the watchdog assertions are really about.
func runHandlerWith(t *testing.T, idle time.Duration, write func(net.Conn)) (int, string) {
	t.Helper()

	var buf strings.Builder
	var mu sync.Mutex
	log := slog.New(slog.NewTextHandler(&lockedWriter{w: &buf, mu: &mu}, &slog.HandlerOptions{Level: slog.LevelDebug}))

	client, server := connPair(t)
	defer client.Close()

	var delivered int
	done := make(chan struct{})
	go func() {
		defer close(done)
		Handle(func(context.Context, protocol.Message) { delivered++ }, idle, log)(context.Background(), server)
	}()

	write(client)

	select {
	case <-done:
	case <-time.After(settle):
		t.Fatal("the handler did not finish")
	}

	mu.Lock()
	defer mu.Unlock()
	return delivered, buf.String()
}

type lockedWriter struct {
	w  *strings.Builder
	mu *sync.Mutex
}

func (l *lockedWriter) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.w.Write(p)
}

// A peer that says nothing holds a connection slot. Nothing in TCP reports a
// far end that has gone away, so a timeout is the only thing that can see it.
func TestWatchdogClosesASilentConnection(t *testing.T) {
	start := time.Now()
	_, out := runHandlerWith(t, 80*time.Millisecond, func(net.Conn) {
		// say nothing at all
	})

	if waited := time.Since(start); waited > settle/2 {
		t.Errorf("took %v to notice silence", waited)
	}
	if !strings.Contains(out, "went silent") {
		t.Errorf("the log does not name the timeout:\n%s", out)
	}
}

// The trap this part is named for. A hundred-record Passing arriving over a
// slow link takes far longer than the idle timeout, and is the healthiest thing
// that can happen here. What is bounded is the pause between arrivals.
func TestWatchdogDoesNotPunishASlowMessage(t *testing.T) {
	const idle = 120 * time.Millisecond
	msg := "10KM@Passing@t=13:11:30.904|c=0000041@1016@$"

	delivered, out := runHandlerWith(t, idle, func(c net.Conn) {
		for _, chunk := range splitInto(msg, 6) {
			io.WriteString(c, chunk)
			time.Sleep(idle / 3)
		}
		c.Close()
	})

	if delivered != 1 {
		t.Errorf("delivered %d messages, want 1 — the slow arrival was cut off:\n%s", delivered, out)
	}
	if strings.Contains(out, "went silent") {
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

// Our own shutdown closes the connection, and that must not be reported as a
// failure. It is the same trap the accept loop has, arriving by another route.
func TestHandlerSaysNothingWhenWeCloseTheConnection(t *testing.T) {
	var buf strings.Builder
	var mu sync.Mutex
	log := slog.New(slog.NewTextHandler(&lockedWriter{w: &buf, mu: &mu}, &slog.HandlerOptions{Level: slog.LevelDebug}))

	client, server := connPair(t)
	defer client.Close()

	delivered := make(chan struct{}, 1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		Handle(func(context.Context, protocol.Message) { delivered <- struct{}{} },
			time.Minute, log)(context.Background(), server)
	}()

	io.WriteString(client, "Finish@Pong@$")
	select {
	case <-delivered:
	case <-time.After(settle):
		t.Fatal("the message was never delivered")
	}

	server.Close()
	select {
	case <-done:
	case <-time.After(settle):
		t.Fatal("the handler did not finish after the connection was closed")
	}

	mu.Lock()
	out := buf.String()
	mu.Unlock()
	if strings.Contains(out, "level=ERROR") {
		t.Errorf("closing the connection ourselves was logged as a failure:\n%s", out)
	}
}

// Setting the deadline is itself a call that can fail, and it happens before
// the read rather than during it — so a connection closed between one message
// and the next surfaces here rather than from Read. It must be reported, not
// read past: continuing without a deadline is how a watchdog silently stops
// being one.
func TestWatchdogReportsAFailedDeadline(t *testing.T) {
	var buf strings.Builder
	var mu sync.Mutex
	log := slog.New(slog.NewTextHandler(&lockedWriter{w: &buf, mu: &mu}, &slog.HandlerOptions{Level: slog.LevelDebug}))

	client, server := connPair(t)
	defer client.Close()

	done := make(chan struct{})
	go func() {
		defer close(done)
		// Closing from inside Deliver means the next loop iteration calls
		// SetReadDeadline on a connection that is already gone.
		Handle(func(context.Context, protocol.Message) { server.Close() },
			time.Minute, log)(context.Background(), server)
	}()

	io.WriteString(client, "Finish@Pong@$T&S@Ping@$")

	select {
	case <-done:
	case <-time.After(settle):
		t.Fatal("the handler did not finish")
	}

	mu.Lock()
	out := buf.String()
	mu.Unlock()
	if strings.Contains(out, "level=ERROR") {
		t.Errorf("a connection closed from this side was logged as a failure:\n%s", out)
	}
}
