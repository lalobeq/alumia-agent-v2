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

	"github.com/lalobeq/alumia-agent-v2/internal/config"
	"github.com/lalobeq/alumia-agent-v2/internal/protocol"
)

// exporter is a fake Timing & Scoring: it dials in, speaks V2, and can be told
// to misbehave.
//
// It reads replies as literal bytes and never touches internal/protocol. That
// is deliberate. A fake that framed our answers with our own framer would agree
// with us by construction — get the terminator wrong and both sides would get
// it wrong together, and the test would pass. Comparing bytes is the only way
// this can disagree.
type exporter struct {
	t    *testing.T
	conn *net.TCPConn
}

func dial(t *testing.T, addr string) *exporter {
	t.Helper()
	c, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dialling %s: %v", addr, err)
	}
	e := &exporter{t: t, conn: c.(*net.TCPConn)}
	t.Cleanup(func() { e.conn.Close() })
	return e
}

func (e *exporter) send(raw string) {
	e.t.Helper()
	e.conn.SetWriteDeadline(time.Now().Add(settle))
	if _, err := io.WriteString(e.conn, raw); err != nil {
		e.t.Fatalf("sending %q: %v", raw, err)
	}
}

// readReply takes exactly n bytes. It is the primitive the assertions are built
// on, and it is separate from them so that a test can check what the fake
// observes without the fake deciding whether that is correct.
func (e *exporter) readReply(n int) (string, error) {
	e.t.Helper()
	buf := make([]byte, n)
	e.conn.SetReadDeadline(time.Now().Add(settle))
	if _, err := io.ReadFull(e.conn, buf); err != nil {
		return string(buf), err
	}
	return string(buf), nil
}

// check reads a reply and reports whether it is the one wanted. It is split out
// from expect so that the comparison itself can be tested: a fake whose
// assertion always succeeds is worse than no fake, because it makes a green
// suite mean nothing.
func (e *exporter) check(want string) error {
	e.t.Helper()
	got, err := e.readReply(len(want))
	if err != nil {
		return fmt.Errorf("reading a reply: %w (got %q)", err, got)
	}
	if got != want {
		return fmt.Errorf("replied %q, want %q", got, want)
	}
	return nil
}

func (e *exporter) expect(want string) {
	e.t.Helper()
	if err := e.check(want); err != nil {
		e.t.Fatal(err)
	}
}

// expectSilence requires that nothing arrives within d — which is how "this
// message must not be acknowledged" is checked.
func (e *exporter) expectSilence(d time.Duration) {
	e.t.Helper()
	e.conn.SetReadDeadline(time.Now().Add(d))
	buf := make([]byte, 64)
	n, err := e.conn.Read(buf)
	if err == nil {
		e.t.Fatalf("expected silence, got %q", buf[:n])
	}
	var ne net.Error
	if !errors.As(err, &ne) || !ne.Timeout() {
		e.t.Fatalf("expected silence, got error %v", err)
	}
}

// expectClosed requires the far end to have hung up.
func (e *exporter) expectClosed() {
	e.t.Helper()
	e.conn.SetReadDeadline(time.Now().Add(settle))
	buf := make([]byte, 64)
	for {
		n, err := e.conn.Read(buf)
		if err == nil {
			// Replies may still be in flight; keep reading until it closes.
			if n > 0 {
				continue
			}
		}
		if errors.Is(err, io.EOF) || strings.Contains(err.Error(), "reset") {
			return
		}
		e.t.Fatalf("expected the connection to be closed, got %v", err)
	}
}

func (e *exporter) handshake() {
	e.t.Helper()
	e.send("Finish@Pong@$")
	e.expect("Test@AckPong@Version2.1@$")
}

// abruptClose is what a crashed exporter or a pulled cable looks like: a reset
// rather than an orderly shutdown. A plain Close sends FIN, which is what a
// well-behaved peer does when it is finished, and exercises a different path
// entirely — so a drill that used it would be testing politeness.
func (e *exporter) abruptClose() {
	e.t.Helper()
	if err := e.conn.SetLinger(0); err != nil {
		e.t.Fatalf("SetLinger: %v", err)
	}
	e.conn.Close()
}

// halfClose sends FIN but keeps reading, which is the half-open case: the peer
// will send nothing more but is still owed answers.
func (e *exporter) halfClose() {
	e.t.Helper()
	if err := e.conn.CloseWrite(); err != nil {
		e.t.Fatalf("CloseWrite: %v", err)
	}
}

// agent starts a real listener with the real handler and returns its address.
func agent(t *testing.T, sink Sink) (addr string, logs *syncBuf) {
	t.Helper()

	logs = &syncBuf{}
	log := slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug}))

	srv, err := Bind([]config.Source{{Name: "test", Listen: "127.0.0.1:0"}},
		Handle(sink, testEncoder(t), time.Minute, log), log)
	if err != nil {
		t.Fatalf("Bind: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := serveInBackground(srv, ctx)
	t.Cleanup(func() {
		cancel()
		mustFinish(t, done, "Serve")
	})
	return srv.Addrs()[0], logs
}

// A whole conversation, end to end, through the real listener and the real
// handler — the first time anything in this project has run both together.
func TestExporterHoldsAConversation(t *testing.T) {
	var mu sync.Mutex
	var batches []Batch

	addr, _ := agent(t, func(_ context.Context, b Batch) error {
		mu.Lock()
		batches = append(batches, b)
		mu.Unlock()
		return nil
	})

	e := dial(t, addr)
	e.handshake()

	e.send("T&S@Ping@$")
	e.expect("Test@AckPing@$")

	e.send("10KM@Passing@t=13:11:30.904|c=0000041@t=13:12:21.830|c=0000039@1016@$")
	e.expect("Test@AckPassing@1016@$")

	e.send("Finish@Marker@t=11:03:40.347|mt=Gunshot|n=Gunshot 1@4@$")
	e.expect("Test@AckMarker@4@$")

	mu.Lock()
	defer mu.Unlock()
	if len(batches) != 2 {
		t.Fatalf("the sink saw %d batches, want 2", len(batches))
	}
	if batches[0].Location != "10KM" || batches[0].Function != protocol.FuncPassing {
		t.Errorf("first batch = %q/%q, want 10KM/Passing", batches[0].Location, batches[0].Function)
	}
	if batches[1].Function != protocol.FuncMarker {
		t.Errorf("second batch = %q, want a Marker", batches[1].Function)
	}
}

// A session as the real Timing & Scoring holds one, byte for byte: taken from
// the agent's debug log of 25 Sep 2026, second run, where every "@$" was
// followed by "\r\n" — one Pong per location, a Passing, then a polite close.
// The same bytes as realExporterStream in the protocol tests; repeated here
// because this is the level at which the bug was seen.
//
// Two things went wrong on that day and this checks both. The location reached
// the sink as "\r\nStart", and the "\r\n" left over when the exporter hung up
// was logged at error as a message cut short. The order of the checks matters:
// the socket is closed only after the handler returns, so once expectClosed has
// seen the close, anything the handler was going to log is already in logs.
func TestExporterRealTimingAndScoringSession(t *testing.T) {
	var mu sync.Mutex
	var batches []Batch

	addr, logs := agent(t, func(_ context.Context, b Batch) error {
		mu.Lock()
		batches = append(batches, b)
		mu.Unlock()
		return nil
	})

	e := dial(t, addr)
	e.send("Start@Pong@$\r\n")
	e.expect("Test@AckPong@Version2.1@$")
	e.send("Meta@Pong@$\r\n")
	e.expect("Test@AckPong@Version2.1@$")
	e.send("Start@Passing@c=4600997|ct=UH|t=14:43:12.966|d=260925|l=2|dv=1|re=0|an=-1|g=46|n=46-997|b=997" +
		"@c=0000235|ct=UH|t=14:43:12.972|d=260925|l=2|dv=1|re=0|an=-1|g=0|n=235|b=235@2@$\r\n")
	e.expect("Test@AckPassing@2@$")
	e.halfClose()
	e.expectClosed()

	mu.Lock()
	defer mu.Unlock()
	if len(batches) != 1 {
		t.Fatalf("the sink saw %d batches, want 1", len(batches))
	}
	if batches[0].Location != "Start" {
		t.Errorf("location = %q, want %q", batches[0].Location, "Start")
	}
	for _, line := range strings.Split(logs.String(), "\n") {
		if strings.Contains(line, "level=ERROR") || strings.Contains(line, "level=WARN") {
			t.Errorf("a clean session logged: %s", line)
		}
	}
}

// The fake has to be able to fail, or it is decoration. This points it at a
// server that answers a Pong with the wrong thing — the V1 answer, which is the
// mistake that actually matters — and requires the fake's own comparison to
// report it.
func TestExporterNoticesAWrongReply(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listening: %v", err)
	}
	defer ln.Close()

	go func() {
		c, err := ln.Accept()
		if err != nil {
			return
		}
		defer c.Close()
		buf := make([]byte, 64)
		if _, err := c.Read(buf); err != nil {
			return
		}
		// Wrong, and deliberately the same length as the right answer. A shorter
		// one would fail the read before the comparison ever ran, and the test
		// would pass without exercising what it claims to.
		io.WriteString(c, "Test@AckPong@Version1.9@$")
	}()

	e := dial(t, ln.Addr().String())
	e.send("Finish@Pong@$")

	err = e.check("Test@AckPong@Version2.1@$")
	if err == nil {
		t.Fatal("the fake accepted a V1 answer as the V2 one")
	}
	if !strings.Contains(err.Error(), "Test@AckPong@") {
		t.Fatalf("the fake did not report what it actually read: %v", err)
	}
}

// Not acknowledging is the response to a sink that failed, and it is only
// observable as silence — so the fake has to be able to assert on nothing
// arriving, not merely on the wrong thing arriving.
func TestExporterSeesNoAcknowledgementWhenTheSinkFails(t *testing.T) {
	addr, _ := agent(t, func(context.Context, Batch) error {
		return errors.New("disk full")
	})

	e := dial(t, addr)
	e.handshake()
	e.send("10KM@Passing@t=13:11:30.904|c=0000041@1016@$")
	e.expectSilence(300 * time.Millisecond)

	// The connection is still usable, which is the other half of the rule.
	e.send("T&S@Ping@$")
	e.expect("Test@AckPing@$")
}

// A reset rather than an orderly close is what a crashed exporter or a pulled
// cable looks like. The agent must lose that one connection and nothing else —
// so a second exporter has to be able to dial in straight afterwards and hold a
// normal conversation.
func TestAbruptCloseCostsOnlyThatConnection(t *testing.T) {
	var mu sync.Mutex
	var batches int

	addr, _ := agent(t, func(context.Context, Batch) error {
		mu.Lock()
		batches++
		mu.Unlock()
		return nil
	})

	first := dial(t, addr)
	first.handshake()
	first.send("10KM@Passing@t=13:11:30.904|c=0000041@1016@$")
	first.expect("Test@AckPassing@1016@$")
	first.abruptClose()

	second := dial(t, addr)
	second.handshake()
	second.send("Finish@Passing@t=13:11:30.904|c=0000042@1017@$")
	second.expect("Test@AckPassing@1017@$")

	mu.Lock()
	defer mu.Unlock()
	if batches != 2 {
		t.Errorf("the sink saw %d batches, want 2 across both connections", batches)
	}
}
