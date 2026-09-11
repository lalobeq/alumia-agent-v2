package main

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"strings"
	"sync"
	"testing"
	"time"
)

func quietLog() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

// stubAgent is the agent's side of the wire: it accepts one connection, answers
// the Pong, and acknowledges passings only if told to. Not acknowledging is the
// interesting setting — it is what a broken disk looks like from out here.
type stubAgent struct {
	ln           net.Listener
	name         string
	version      string // what to put in the AckPong; "" makes it a version 1 link
	pongFunction string // what to answer a Pong with; defaults to AckPong

	mu       sync.Mutex
	messages []string
	ack      bool
	closed   bool
}

func newStubAgent(t *testing.T, ack bool) *stubAgent {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	a := &stubAgent{ln: ln, name: "Test", version: version2, pongFunction: "AckPong", ack: ack}
	t.Cleanup(func() { a.close() })
	go a.serve()
	return a
}

func (a *stubAgent) addr() string { return a.ln.Addr().String() }

func (a *stubAgent) close() {
	a.mu.Lock()
	defer a.mu.Unlock()
	if !a.closed {
		a.closed = true
		a.ln.Close()
	}
}

func (a *stubAgent) serve() {
	conn, err := a.ln.Accept()
	if err != nil {
		return
	}
	defer conn.Close()

	sc := newScanner(conn)
	for sc.Scan() {
		msg := sc.Text()
		a.mu.Lock()
		a.messages = append(a.messages, msg)
		ack := a.ack
		a.mu.Unlock()

		fn, number, err := parseAck(msg)
		if err != nil {
			continue
		}
		switch {
		case fn == "Pong":
			reply := a.name + fieldSep + a.pongFunction
			if a.version != "" {
				reply += "@" + a.version
			}
			io.WriteString(conn, reply+terminator)
		case fn == "Ping":
			io.WriteString(conn, a.name+"@AckPing"+terminator)
		case fn == "Passing" && ack:
			// The number is the last field before the terminator.
			fields := strings.Split(msg, fieldSep)
			number = fields[len(fields)-1]
			io.WriteString(conn, a.name+"@AckPassing@"+number+terminator)
		}
	}
}

func (a *stubAgent) received() []string {
	a.mu.Lock()
	defer a.mu.Unlock()
	return append([]string(nil), a.messages...)
}

func (a *stubAgent) passings() int {
	n := 0
	for _, m := range a.received() {
		if strings.Contains(m, "@Passing@") {
			n++
		}
	}
	return n
}

func (a *stubAgent) startAcking() {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.ack = true
}

func dialFeed(t *testing.T, a *stubAgent, window int, resend time.Duration, modes ...string) *feed {
	t.Helper()
	conn, err := net.Dial("tcp", a.addr())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { conn.Close() })

	plan, err := newFaultPlan(modes, 0)
	if err != nil {
		t.Fatalf("newFaultPlan: %v", err)
	}
	plan.bind(conn)
	return &feed{conn: conn, name: "FakeFeed", log: quietLog(), faults: plan,
		window: window, resendAfter: resend, keepalive: time.Hour}
}

// immediate builds n messages all due at once.
//
// The tests about the loop use this rather than script, because script spreads
// crossings with up to 400ms of jitter — so a test timing against a ticker was
// really timing against a random schedule, and could find nothing sent yet when
// the tick arrived. That is exactly how the resend-age falsification came back
// not caught: the break was never reached.
func immediate(n int) [][]crossing {
	out := make([][]crossing, n)
	for i := range out {
		out[i] = []crossing{{
			At:       0,
			Location: "5KM",
			Record: record{
				Time: "13:11:30.904", Chip: fmt.Sprintf("%07d", 1000+i), Type: "UH",
				Date: "120606", Lap: "1", Device: "4", Reader: "0",
				Antenna: "00001111", Gate: "0", Bib: "41", Name: "41",
			},
		}}
	}
	return out
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("%s did not happen within 5s", what)
}

// The most important behaviour in this program. The agent's safety property —
// never acknowledge before it is on disk — is only safe because the sender
// stops when it is not answered. A feed that ignored acknowledgements would
// push into an agent whose disk had gone and make the drill look like a
// success.
func TestTheFeedStallsWhenNothingIsAcknowledged(t *testing.T) {
	agent := newStubAgent(t, false)
	f := dialFeed(t, agent, 4, time.Hour)

	msgs := immediate(40)

	ctx, cancel := context.WithTimeout(context.Background(), 700*time.Millisecond)
	defer cancel()
	_ = f.Run(ctx, msgs)

	if f.sent != 4 {
		t.Errorf("sent %d messages into an agent that never acknowledged, want the window of 4", f.sent)
	}
	if got := agent.passings(); got != 4 {
		t.Errorf("the agent received %d passings, want 4", got)
	}
}

// Recovery, and it does not work the way it first looks.
//
// The disk comes back and the agent starts answering, but the messages already
// sent are not acknowledged retroactively — they cannot be, the agent no longer
// holds them. Nothing moves until the resend timer sends them again. The window
// and the resend are one mechanism, not two, and writing this test with a long
// resend interval deadlocked it exactly as the real system would.
func TestAcknowledgingReleasesTheWindow(t *testing.T) {
	agent := newStubAgent(t, false)
	f := dialFeed(t, agent, 4, 100*time.Millisecond)

	msgs := immediate(40)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	done := make(chan error, 1)
	go func() { done <- f.Run(ctx, msgs) }()

	waitFor(t, "the feed to stall at the window", func() bool { return agent.passings() == 4 })
	agent.startAcking()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("the feed did not drain after acknowledgements resumed; sent %d", f.sent)
	}

	if f.sent != len(msgs) {
		t.Errorf("sent %d of %d messages", f.sent, len(msgs))
	}
	if f.acked != f.sent {
		t.Errorf("%d sent, %d acknowledged", f.sent, f.acked)
	}
}

// Resending is what produces duplicates at the agent, and duplicates are what
// the outbox's content-derived identity exists for. Without this the dedupe is
// never exercised from the wire at all.
func TestUnacknowledgedMessagesGoAgain(t *testing.T) {
	agent := newStubAgent(t, false)
	f := dialFeed(t, agent, 10, 100*time.Millisecond)

	msgs := immediate(2)

	ctx, cancel := context.WithTimeout(context.Background(), 900*time.Millisecond)
	defer cancel()
	_ = f.Run(ctx, msgs)

	if f.resent == 0 {
		t.Fatalf("nothing was resent in %v with a %v interval", 900*time.Millisecond, 100*time.Millisecond)
	}
	if got := agent.passings(); got <= len(msgs) {
		t.Errorf("the agent saw %d passings for %d messages; none arrived twice", got, len(msgs))
	}

	// A resend carries the same message number, or the acknowledgement could
	// not be matched to it.
	seen := map[string]int{}
	for _, m := range agent.received() {
		if !strings.Contains(m, "@Passing@") {
			continue
		}
		fields := strings.Split(m, fieldSep)
		seen[fields[len(fields)-1]]++
	}
	repeated := 0
	for _, n := range seen {
		if n > 1 {
			repeated++
		}
	}
	if repeated == 0 {
		t.Errorf("no message number arrived twice: %v", seen)
	}
}

// A bare AckPong is not a failure to connect. It is the agent quietly agreeing
// to version 1, where passings are fixed-width and none of this program's
// messages mean what it thinks — a race's worth of misread data and no error
// anywhere.
func TestAVersionOneLinkIsRefused(t *testing.T) {
	agent := newStubAgent(t, true)
	agent.version = ""

	f := dialFeed(t, agent, 10, time.Hour)
	err := f.Run(context.Background(), nil)
	if err == nil {
		t.Fatal("the feed accepted a version 1 link")
	}
	if !strings.Contains(err.Error(), "version 1") {
		t.Errorf("the error does not say what happened: %v", err)
	}
}

func TestAWrongAnswerToPongIsRefused(t *testing.T) {
	agent := newStubAgent(t, true)
	agent.version = "Version1.9"

	f := dialFeed(t, agent, 10, time.Hour)
	if err := f.Run(context.Background(), nil); err == nil {
		t.Fatal("the feed accepted Version1.9 as version 2")
	}
}

// The version and the function are two checks, and the version test only
// exercises one of them: Version1.9 arrives inside a perfectly good AckPong. A
// reply carrying the right version under the wrong function gets past that one
// entirely, so it takes its own test.
func TestAReplyThatIsNotAnAckPongIsRefused(t *testing.T) {
	agent := newStubAgent(t, true)
	agent.pongFunction = "AckPing" // right version, wrong answer

	f := dialFeed(t, agent, 10, time.Hour)
	err := f.Run(context.Background(), nil)
	if err == nil {
		t.Fatal("the feed accepted an AckPing as the answer to Pong")
	}
	if !strings.Contains(err.Error(), "AckPong") {
		t.Errorf("the error does not say what was expected: %v", err)
	}
}

// The other half of the resend claim, and the half the first test cannot make:
// a message that has not been waiting long enough must not go again. Without
// this, a feed that resent everything on every tick would pass — and would
// flood the agent with copies of a race.
func TestNothingIsResentBeforeItsTime(t *testing.T) {
	agent := newStubAgent(t, false)

	// The interval has to be long enough that nothing is due and short enough
	// that the resend ticker actually fires — it runs at half the interval — or
	// the test never reaches the line it is about. With an hour, as this was
	// first written, the tick never came and dropping the age check changed
	// nothing at all.
	const resendAfter = 600 * time.Millisecond
	f := dialFeed(t, agent, 10, resendAfter)

	msgs := immediate(2)

	ctx, cancel := context.WithTimeout(context.Background(), 400*time.Millisecond)
	defer cancel()
	_ = f.Run(ctx, msgs)

	if f.resent != 0 {
		t.Errorf("resent %d messages after %v, with a %v interval — the ticker fired at %v "+
			"and nothing was old enough", f.resent, 400*time.Millisecond, resendAfter, resendAfter/2)
	}
	if got := agent.passings(); got != f.sent {
		t.Errorf("the agent saw %d passings for %d sent; something went twice", got, f.sent)
	}
}

// A real exporter connects when the crew arrives and the first runner does not
// cross for half an hour. Without a keepalive the agent's idle watchdog — three
// minutes, and right to be — would drop that link before the race started, and
// the agent would be behaving correctly.
//
// This is the behaviour that was missing entirely: the reply reader had a case
// for AckPing and nothing ever sent the Ping it answers.
func TestAQuietLinkIsKeptAlive(t *testing.T) {
	agent := newStubAgent(t, true)
	f := dialFeed(t, agent, 10, time.Hour)
	f.keepalive = 60 * time.Millisecond

	// Nothing to send for a while: the messages are all due far in the future.
	msgs := [][]crossing{{{At: 3 * time.Second, Location: "5KM", Record: record{
		Time: "13:11:30.904", Chip: "0001000", Type: "UH", Date: "120606",
		Lap: "1", Device: "4", Reader: "0", Antenna: "00001111",
		Gate: "0", Bib: "41", Name: "41"}}}}

	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	_ = f.Run(ctx, msgs)

	if f.pinged == 0 {
		t.Fatal("nothing was sent during half a second of silence; the link would go idle")
	}
	if f.ponged == 0 {
		t.Errorf("%d pings sent and none answered; the replies are not being read", f.pinged)
	}

	got := 0
	for _, m := range agent.received() {
		if strings.Contains(m, "@Ping") {
			got++
		}
	}
	if got == 0 {
		t.Errorf("the agent saw no Ping: %v", agent.received())
	}
}

// A keepalive sent alongside a stream of passings is noise: the passings are
// already telling the agent the link is alive.
func TestNoKeepaliveWhileThereIsTraffic(t *testing.T) {
	agent := newStubAgent(t, true)
	f := dialFeed(t, agent, 10, time.Hour)
	f.keepalive = 300 * time.Millisecond

	// Spread out, so the feed is still sending when the keepalive ticker fires.
	// immediate() finishes in milliseconds and the loop exits before the first
	// tick, which is how the first version of this test passed with the idle
	// check deleted.
	msgs := immediate(12)
	for i := range msgs {
		msgs[i][0].At = time.Duration(i) * 60 * time.Millisecond
	}

	ctx, cancel := context.WithTimeout(context.Background(), 700*time.Millisecond)
	defer cancel()
	_ = f.Run(ctx, msgs)

	if f.sent < 6 {
		t.Fatalf("only %d messages went; the traffic was not sustained enough to test", f.sent)
	}
	if f.pinged != 0 {
		t.Errorf("%d keepalives sent while %d messages were going", f.pinged, f.sent)
	}
}
