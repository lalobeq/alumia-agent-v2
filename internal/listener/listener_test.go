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
	"sync/atomic"
	"testing"
	"time"

	"github.com/lalobeq/alumia-agent-v2/internal/config"
)

// Generous on purpose. Every use is an upper bound on "did this finish at
// all", so a larger value only ever delays reporting a genuine hang, while a
// tight one turns a loaded machine into a failure.
const settle = 5 * time.Second

func sources(addrs ...string) []config.Source {
	s := make([]config.Source, len(addrs))
	for i, a := range addrs {
		s[i] = config.Source{Name: "src", Listen: a}
	}
	return s
}

// serveInBackground runs Serve and returns a channel closed when it returns.
// Every shutdown assertion here is really "did this finish at all", so a test
// that simply waited would hang instead of failing.
func serveInBackground(s *Server, ctx context.Context) <-chan struct{} {
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.Serve(ctx)
	}()
	return done
}

func mustFinish(t *testing.T, done <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(settle):
		t.Fatalf("%s did not finish within %v", what, settle)
	}
}

func TestBindReportsTheAddressesItGot(t *testing.T) {
	s, err := Bind(sources("127.0.0.1:0", "127.0.0.1:0"), func(context.Context, net.Conn) {}, nil)
	if err != nil {
		t.Fatalf("Bind: %v", err)
	}
	defer s.Close()

	addrs := s.Addrs()
	if len(addrs) != 2 {
		t.Fatalf("got %d addresses, want 2", len(addrs))
	}
	for _, a := range addrs {
		if _, port, err := net.SplitHostPort(a); err != nil || port == "0" {
			t.Errorf("address %q is not a resolved host:port", a)
		}
	}
	if addrs[0] == addrs[1] {
		t.Errorf("both listeners report %q", addrs[0])
	}
}

func TestBindRejectsANilHandler(t *testing.T) {
	if s, err := Bind(sources("127.0.0.1:0"), nil, nil); err == nil {
		s.Close()
		t.Fatal("Bind with a nil handler succeeded, want an error")
	}
}

// A refused start must not keep the sockets it already opened. The first source
// binds, the second collides with a port held here, and the address the first
// one took has to be free again afterwards.
func TestBindReleasesWhatItTookWhenOneFails(t *testing.T) {
	free, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("probing for a free port: %v", err)
	}
	first := free.Addr().String()
	free.Close()

	occupied, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("occupying a port: %v", err)
	}
	defer occupied.Close()

	s, err := Bind(sources(first, occupied.Addr().String()), func(context.Context, net.Conn) {}, nil)
	if err == nil {
		s.Close()
		t.Fatal("Bind succeeded with one address already in use, want an error")
	}

	reuse, err := net.Listen("tcp", first)
	if err != nil {
		t.Fatalf("the first listener's port was not released: %v", err)
	}
	reuse.Close()
}

func TestServeHandsEveryConnectionToTheHandler(t *testing.T) {
	var mu sync.Mutex
	var got []string

	s, err := Bind(sources("127.0.0.1:0", "127.0.0.1:0"), func(_ context.Context, c net.Conn) {
		b, _ := io.ReadAll(c)
		mu.Lock()
		got = append(got, string(b))
		mu.Unlock()
	}, nil)
	if err != nil {
		t.Fatalf("Bind: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := serveInBackground(s, ctx)

	for i, addr := range s.Addrs() {
		c, err := net.Dial("tcp", addr)
		if err != nil {
			t.Fatalf("dialling %s: %v", addr, err)
		}
		if _, err := c.Write([]byte{byte('a' + i)}); err != nil {
			t.Fatalf("writing: %v", err)
		}
		c.Close()
	}

	deadline := time.Now().Add(settle)
	for {
		mu.Lock()
		n := len(got)
		mu.Unlock()
		if n == 2 || time.Now().After(deadline) {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}

	cancel()
	mustFinish(t, done, "Serve")

	mu.Lock()
	defer mu.Unlock()
	if len(got) != 2 {
		t.Fatalf("handler ran %d times, want 2 (one per listener)", len(got))
	}
	if !(got[0] == "a" && got[1] == "b") && !(got[0] == "b" && got[1] == "a") {
		t.Errorf("handlers received %q, want one \"a\" and one \"b\"", got)
	}
}

// The trap this pins: closing the listener does nothing to a handler already
// blocked reading from a peer that has gone quiet. Without cancellation
// reaching the connection, Serve waits on that goroutine for ever.
func TestShutdownDoesNotWaitOnASilentPeer(t *testing.T) {
	entered := make(chan struct{})
	var left atomic.Bool

	s, err := Bind(sources("127.0.0.1:0"), func(_ context.Context, c net.Conn) {
		close(entered)
		io.Copy(io.Discard, c) // blocks until the connection is closed
		left.Store(true)
	}, nil)
	if err != nil {
		t.Fatalf("Bind: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := serveInBackground(s, ctx)

	c, err := net.Dial("tcp", s.Addrs()[0])
	if err != nil {
		t.Fatalf("dialling: %v", err)
	}
	defer c.Close()

	select {
	case <-entered:
	case <-time.After(settle):
		t.Fatal("the handler never ran")
	}

	cancel()
	mustFinish(t, done, "Serve with a handler blocked on a silent peer")

	if !left.Load() {
		t.Error("Serve returned while the handler was still running")
	}
}

// Serve must not return until the work in flight is finished, or a connection
// could be cut off part-way through being read.
func TestServeWaitsForHandlersInFlight(t *testing.T) {
	release := make(chan struct{})
	entered := make(chan struct{})
	var finished atomic.Bool

	s, err := Bind(sources("127.0.0.1:0"), func(context.Context, net.Conn) {
		close(entered)
		<-release
		time.Sleep(20 * time.Millisecond)
		finished.Store(true)
	}, nil)
	if err != nil {
		t.Fatalf("Bind: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := serveInBackground(s, ctx)

	c, err := net.Dial("tcp", s.Addrs()[0])
	if err != nil {
		t.Fatalf("dialling: %v", err)
	}
	defer c.Close()

	select {
	case <-entered:
	case <-time.After(settle):
		t.Fatal("the handler never ran")
	}

	cancel()
	close(release)
	mustFinish(t, done, "Serve")

	if !finished.Load() {
		t.Error("Serve returned before the handler had finished")
	}
}

// A context already cancelled must still leave Serve returning rather than
// blocking in Accept.
func TestServeReturnsOnAnAlreadyCancelledContext(t *testing.T) {
	s, err := Bind(sources("127.0.0.1:0"), func(context.Context, net.Conn) {}, nil)
	if err != nil {
		t.Fatalf("Bind: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	mustFinish(t, serveInBackground(s, ctx), "Serve on a cancelled context")
}

func TestNextDelay(t *testing.T) {
	if got := nextDelay(0); got != 5*time.Millisecond {
		t.Errorf("nextDelay(0) = %v, want 5ms", got)
	}
	if got := nextDelay(5 * time.Millisecond); got != 10*time.Millisecond {
		t.Errorf("nextDelay(5ms) = %v, want 10ms", got)
	}
	if got := nextDelay(time.Second); got != time.Second {
		t.Errorf("nextDelay(1s) = %v, want it capped at 1s", got)
	}
	if got := nextDelay(2 * time.Second); got != time.Second {
		t.Errorf("nextDelay(2s) = %v, want it capped at 1s", got)
	}

	d := time.Duration(0)
	for range 20 {
		d = nextDelay(d)
	}
	if d != time.Second {
		t.Errorf("after 20 backoffs the delay is %v, want it capped at 1s", d)
	}
}

// faultyListener fails Accept a fixed number of times, then blocks until it is
// closed. It exists because the accept-retry path cannot otherwise be reached:
// provoking a genuine accept error means exhausting the process's file
// descriptors, which is a hostile thing to do to a test suite.
type faultyListener struct {
	mu       sync.Mutex
	failures int
	calls    int
	closed   chan struct{}
	once     sync.Once
}

func (l *faultyListener) Accept() (net.Conn, error) {
	l.mu.Lock()
	l.calls++
	if l.failures > 0 {
		l.failures--
		l.mu.Unlock()
		return nil, errors.New("synthetic accept failure")
	}
	l.mu.Unlock()

	<-l.closed
	return nil, net.ErrClosed
}

func (l *faultyListener) Close() error {
	l.once.Do(func() { close(l.closed) })
	return nil
}

func (l *faultyListener) Addr() net.Addr { return &net.TCPAddr{IP: net.IPv4zero, Port: 3097} }

func (l *faultyListener) seen() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.calls
}

func quietServer(ln net.Listener) *Server {
	return &Server{
		handler: func(context.Context, net.Conn) {},
		log:     slog.New(slog.NewTextHandler(io.Discard, nil)),
		sources: sources("fake"),
		lns:     []net.Listener{ln},
		slots:   make(chan struct{}, MaxConnections),
	}
}

// An accept error is transient until proven otherwise. Returning on the first
// one would leave the agent alive, listening to nothing, for the rest of the
// race — and saying nothing about it.
func TestAcceptRetriesInsteadOfDying(t *testing.T) {
	fl := &faultyListener{failures: 3, closed: make(chan struct{})}
	s := quietServer(fl)

	ctx, cancel := context.WithCancel(context.Background())
	done := serveInBackground(s, ctx)

	deadline := time.Now().Add(settle)
	for fl.seen() <= 3 && time.Now().Before(deadline) {
		time.Sleep(2 * time.Millisecond)
	}

	cancel()
	mustFinish(t, done, "Serve after transient accept errors")

	if got := fl.seen(); got <= 3 {
		t.Errorf("Accept was called %d times, want more than the 3 failures — it gave up", got)
	}
}

// Close while Serve is running is the case where the context is still live, so
// the listener is shut but nothing has been cancelled. Treating that as a
// retryable error would spin against a closed socket for ever.
//
// No connection is open here, and that matters to what it shows. Close only
// closes the listening sockets: with a connection open, Serve still waits for
// it, because nothing has cancelled it.
func TestCloseDuringServeStopsIt(t *testing.T) {
	s, err := Bind(sources("127.0.0.1:0"), func(context.Context, net.Conn) {}, nil)
	if err != nil {
		t.Fatalf("Bind: %v", err)
	}

	done := serveInBackground(s, context.Background())
	time.Sleep(20 * time.Millisecond)
	s.Close()

	mustFinish(t, done, "Serve after Close with a live context")
}

// Cancelling during a backoff must not wait the backoff out. Without the
// context arm of that select the loop sleeps to the end of a delay that grows
// to a second, which is time a service manager stopping this process does not
// necessarily have.
func TestShutdownDoesNotWaitOutABackoff(t *testing.T) {
	fl := &faultyListener{failures: 1 << 20, closed: make(chan struct{})}
	s := quietServer(fl)

	ctx, cancel := context.WithCancel(context.Background())
	done := serveInBackground(s, ctx)

	// Eight failures puts the next delay at 640ms, reached after about 315ms of
	// accumulated sleeping. Polling finely means the cancel lands near the start
	// of that sleep rather than somewhere unknown inside it.
	deadline := time.Now().Add(settle)
	for fl.seen() < 8 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if fl.seen() < 8 {
		t.Fatalf("only %d accept attempts in %v", fl.seen(), settle)
	}

	start := time.Now()
	cancel()
	mustFinish(t, done, "Serve cancelled during a backoff")

	// The backoff in flight is 640ms. The threshold is well under it and
	// well over any plausible scheduling delay, so the test distinguishes
	// the two without depending on the machine being idle.
	if waited := time.Since(start); waited > 400*time.Millisecond {
		t.Errorf("shutdown took %v — it sat out the backoff instead of cancelling it", waited)
	}
}

// The per-message cap bounds what one connection holds. Nothing bounds how many
// connections there are except MaxConnections.
func TestConnectionsAreCappedAtTheLimit(t *testing.T) {
	release := make(chan struct{})
	entered := make(chan struct{}, MaxConnections+1)

	s, err := Bind(sources("127.0.0.1:0"), func(context.Context, net.Conn) {
		entered <- struct{}{}
		<-release
	}, slog.New(slog.NewTextHandler(io.Discard, nil)))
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
	} else if !errors.Is(err, io.EOF) && !strings.Contains(err.Error(), "reset") {
		t.Errorf("connection past the limit failed with %v, want EOF or a reset", err)
	}

	close(release)
	cancel()
	mustFinish(t, done, "Serve")
}

// A stop asked for while messages are still buffered must be quiet, and must
// leave them with the sender. Every buffered message used to go to the sink
// after the stop, fail there because the stop had already cancelled the write,
// and log an ERROR each: ten lines saying passings were not stored, in the log
// somebody reads to see whether the agent stopped cleanly, and a status page
// telling them to check the disk.
//
// Nothing may be acknowledged: the sender still holds every message and sends
// them again to whoever starts next. The one in the sink when the stop arrives
// is logged at Info, not as a failure to store.
func TestAStopLeavesBufferedMessagesUnansweredAndQuiet(t *testing.T) {
	logs := &syncBuf{}
	log := slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug}))

	entered := make(chan struct{})
	var calls atomic.Int32
	// Fails the way the store does once the stop has cancelled the write, and
	// holds the first message until then: the disk is slow, the stop arrives.
	sink := func(ctx context.Context, b Batch) error {
		if calls.Add(1) == 1 {
			close(entered)
			<-ctx.Done()
		}
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("store: beginning a write: %w", err)
		}
		return nil
	}

	srv, err := Bind([]config.Source{{Name: "test", Listen: "127.0.0.1:0"}},
		Handle(sink, testEncoder(t), time.Minute, log), log)
	if err != nil {
		t.Fatalf("Bind: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := serveInBackground(srv, ctx)

	c, err := net.Dial("tcp", srv.Addrs()[0])
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer c.Close()

	// Ten messages, the whole of the sender's window, in one write, so the
	// other nine are in the buffer when the stop comes.
	var msgs strings.Builder
	for i := range 10 {
		fmt.Fprintf(&msgs, "10KM@Passing@c=%07d|t=13:11:30.904@%d@$\r\n", i, 100+i)
	}
	io.WriteString(c, msgs.String())

	select {
	case <-entered:
	case <-time.After(settle):
		t.Fatal("the sink was never called")
	}
	cancel()
	mustFinish(t, done, "Serve")

	c.SetReadDeadline(time.Now().Add(settle))
	replies, _ := io.ReadAll(c)
	if len(replies) != 0 {
		t.Errorf("replied %q during a stop, want nothing acknowledged", replies)
	}
	if n := calls.Load(); n != 1 {
		t.Errorf("the sink was called %d times, want only the message already in it", n)
	}
	if strings.Contains(logs.String(), "level=ERROR") {
		t.Errorf("an orderly stop logged errors:\n%s", logs.String())
	}
	if !strings.Contains(logs.String(), "stopping") {
		t.Errorf("the message in hand was not mentioned at the stop:\n%s", logs.String())
	}
}

// The other moment a stop can arrive: just as a write succeeds, with more
// messages still buffered behind it. The one that succeeded is stored, so its
// acknowledgement is true; but nothing after it may reach the sink, because
// the stop has been asked for. Without the check at the top of the read loop
// the next one went to the sink anyway, to fail there.
//
// Handle is driven directly, not through Serve, because Serve closes the
// connection at the stop, and whether that lands before or after the first
// acknowledgement is a race that decides the outcome on its own: through Serve
// this test failed only two runs in three with the check removed.
func TestNothingReachesTheSinkAfterTheStop(t *testing.T) {
	log := slog.New(slog.NewTextHandler(io.Discard, nil))

	entered, release := make(chan struct{}), make(chan struct{})
	var calls atomic.Int32
	sink := func(ctx context.Context, b Batch) error {
		if calls.Add(1) == 1 {
			close(entered)
			<-release // stored, but only after the stop has been asked for
			return nil
		}
		return fmt.Errorf("store: beginning a write: %w", ctx.Err())
	}

	client, server := connPair(t)
	go io.Copy(io.Discard, client) // take the acknowledgement, so it cannot block
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		Handle(sink, testEncoder(t), time.Minute, log)(ctx, server)
	}()

	io.WriteString(client, "10KM@Passing@t=13:11:30.904|c=1@101@$10KM@Passing@t=13:11:30.904|c=2@102@$10KM@Passing@t=13:11:30.904|c=3@103@$")
	select {
	case <-entered:
	case <-time.After(settle):
		t.Fatal("the sink was never called")
	}
	cancel()
	close(release)
	mustFinish(t, done, "the handler")

	if n := calls.Load(); n != 1 {
		t.Errorf("the sink was called %d times, want once: nothing after the stop", n)
	}
}
