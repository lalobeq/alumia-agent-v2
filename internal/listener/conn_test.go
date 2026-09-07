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

// runHandler feeds stream to a Handle over an in-memory pipe and returns the
// messages delivered. net.Pipe avoids sockets entirely: this is testing the
// read loop, not the network.
func runHandler(t *testing.T, stream string) []protocol.Message {
	t.Helper()

	var mu sync.Mutex
	var got []protocol.Message

	client, server := net.Pipe()
	done := make(chan struct{})
	go func() {
		defer close(done)
		Handle(func(_ context.Context, m protocol.Message) {
			mu.Lock()
			got = append(got, m)
			mu.Unlock()
		}, quietLog())(context.Background(), server)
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

	client, server := net.Pipe()
	done := make(chan struct{})
	go func() {
		defer close(done)
		Handle(func(context.Context, protocol.Message) {}, log)(context.Background(), server)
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

	client, server := net.Pipe()
	done := make(chan struct{})
	go func() {
		defer close(done)
		Handle(func(context.Context, protocol.Message) {}, log)(context.Background(), server)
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
	client, server := net.Pipe()
	done := make(chan struct{})
	var got int

	go func() {
		defer close(done)
		Handle(func(context.Context, protocol.Message) { got++ }, nil)(context.Background(), server)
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
