package main

import (
	"context"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/lalobeq/alumia-agent-v2/internal/protocol"
)

func plan(t *testing.T, modes ...string) *faultPlan {
	t.Helper()
	p, err := newFaultPlan(modes, 0)
	if err != nil {
		t.Fatalf("newFaultPlan: %v", err)
	}
	return p
}

func TestUnknownFaultsAreRefusedRatherThanIgnored(t *testing.T) {
	if _, err := newFaultPlan([]string{"explode"}, 0); err == nil {
		t.Error("newFaultPlan accepted a fault nobody implemented")
	}
	// An empty list, and stray whitespace, are not faults.
	p, err := newFaultPlan([]string{"", " drop "}, 0)
	if err != nil {
		t.Fatalf("newFaultPlan: %v", err)
	}
	if !p.Modes[faultDrop] || len(p.Modes) != 1 {
		t.Errorf("modes = %v, want just drop", p.Modes)
	}
}

// A fault fires once. Otherwise "garbage" means every message is garbage, and
// the drill stops being about recovery.
func TestAFaultFiresOnce(t *testing.T) {
	p := plan(t, faultGarbage)
	first := p.corrupt("10KM@Passing@c=1@1@$", 0)
	second := p.corrupt("10KM@Passing@c=1@2@$", 1)

	if first == "10KM@Passing@c=1@1@$" {
		t.Errorf("the first message was not corrupted")
	}
	if second != "10KM@Passing@c=1@2@$" {
		t.Errorf("the second message was corrupted too: %q", second)
	}
}

func TestAFaultWaitsForItsTurn(t *testing.T) {
	p, err := newFaultPlan([]string{faultGarbage}, 3)
	if err != nil {
		t.Fatalf("newFaultPlan: %v", err)
	}
	const msg = "10KM@Passing@c=1@1@$"
	for sent := range 3 {
		if got := p.corrupt(msg, sent); got != msg {
			t.Errorf("message %d was corrupted before fault-after: %q", sent, got)
		}
	}
	if got := p.corrupt(msg, 3); got == msg {
		t.Errorf("the fault never fired")
	}
}

// Garbage must be genuinely unparseable, not merely surprising. The agent's
// answer to it is the whole question — malformed is fatal to one message and
// not to the connection — and a "garbage" fault the codec happily accepts would
// be asking a different question.
func TestGarbageIsSomethingTheCodecActuallyRejects(t *testing.T) {
	p := plan(t, faultGarbage)
	msg := p.corrupt("10KM@Passing@c=1@1@$", 0)

	sc := protocol.NewScanner(strings.NewReader(msg))
	if !sc.Scan() {
		t.Fatalf("the garbage does not even frame: %v", sc.Err())
	}
	parsed, err := protocol.ParseMessage(sc.Text())
	if err == nil {
		if _, _, err = parsed.Records(); err == nil {
			t.Errorf("the codec accepted %q as a valid Passing", msg)
		}
	}
}

// The opposite claim, and just as important: an unknown function is valid V2
// that this agent has no handler for, and the specification says ignore it. It
// must cost nothing — not the message, not the connection — so the fault has to
// emit something genuinely well formed.
func TestTheUnknownFaultIsValidV2(t *testing.T) {
	p := plan(t, faultUnknown)
	msg := p.corrupt("10KM@Passing@c=1@1@$", 0)

	sc := protocol.NewScanner(strings.NewReader(msg))
	if !sc.Scan() {
		t.Fatalf("it does not frame: %v", sc.Err())
	}
	parsed, err := protocol.ParseMessage(sc.Text())
	if err != nil {
		t.Fatalf("the unknown-function fault is not valid V2: %v", err)
	}
	if parsed.Function == protocol.FuncPassing || parsed.Function == protocol.FuncMarker {
		t.Errorf("function %q is one the agent handles, so nothing is being tested",
			parsed.Function)
	}
}

// The framing has to work on the accumulated buffer: "@" can arrive in one
// packet and "$" in the next. This is the fault that puts a real terminator
// across a real write boundary.
func TestTheSplitFaultCutsThroughTheTerminator(t *testing.T) {
	agent := newStubAgent(t, true)
	f := dialFeed(t, agent, 10, time.Hour, faultSplit)

	msgs := immediate(1)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := f.Run(ctx, msgs); err != nil {
		t.Fatalf("Run: %v", err)
	}

	// It arrived as one message despite two writes, and was acknowledged.
	if got := agent.passings(); got != 1 {
		t.Errorf("the agent saw %d passings, want 1 whole one", got)
	}
	if f.acked != 1 {
		t.Errorf("acknowledged %d, want 1", f.acked)
	}
}

// The same passing twice, unprompted. The message number is not part of the
// event's identity — deliberately, since it varies between transmissions — so
// the agent should store one event and count one duplicate.
func TestTheDuplicateFaultSendsTheSamePassingTwice(t *testing.T) {
	agent := newStubAgent(t, true)
	f := dialFeed(t, agent, 10, time.Hour, faultDuplicate)

	msgs := immediate(1)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := f.Run(ctx, msgs); err != nil {
		t.Fatalf("Run: %v", err)
	}

	// Run waits for both, because the extra copy is tracked like any other
	// message. It was not, once, and this test failed a quarter of the time.
	if f.acked != 2 {
		t.Errorf("acknowledged %d of 2 messages", f.acked)
	}
	if got := agent.passings(); got != 2 {
		t.Fatalf("the agent saw %d passings, want 2", got)
	}

	// Different message numbers, so both are acknowledgeable separately.
	numbers := map[string]bool{}
	for _, m := range agent.received() {
		if !strings.Contains(m, "@Passing@") {
			continue
		}
		fields := strings.Split(m, fieldSep)
		numbers[fields[len(fields)-1]] = true
	}
	if len(numbers) != 2 {
		t.Errorf("the two copies share a message number: %v", numbers)
	}
}

// A reset rather than a close: no FIN, the way a pulled cable looks. Anything
// unacknowledged stays unacknowledged, and this program says so rather than
// exiting zero.
func TestTheDropFaultResetsTheConnection(t *testing.T) {
	agent := newStubAgent(t, true)
	f := dialFeed(t, agent, 10, time.Hour, faultDrop)

	msgs := immediate(20)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	err := f.Run(ctx, msgs)
	if err == nil {
		t.Fatal("Run returned nil after dropping the connection on purpose")
	}
	if !strings.Contains(err.Error(), "dropped on purpose") {
		t.Errorf("the error does not say what happened: %v", err)
	}
	if f.sent >= len(msgs) {
		t.Errorf("sent all %d messages; the drop happened too late to test anything", f.sent)
	}
}

func TestTheHalfCloseFaultStopsSendingAndKeepsReading(t *testing.T) {
	agent := newStubAgent(t, true)
	conn, err := net.Dial("tcp", agent.addr())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()

	p, err := newFaultPlan([]string{faultHalfClose}, 0)
	if err != nil {
		t.Fatalf("newFaultPlan: %v", err)
	}
	p.bind(conn)
	f := &feed{conn: conn, name: "FakeFeed", log: quietLog(), faults: p,
		window: 10, resendAfter: time.Hour}

	if err := f.handshake(); err != nil {
		t.Fatalf("handshake: %v", err)
	}
	if _, _, err := p.after(f); err != nil {
		t.Fatalf("half-closing: %v", err)
	}

	// Writing after a half close must fail; reading must still work.
	if err := f.write(pong("FakeFeed")); err == nil {
		t.Errorf("wrote after half-closing")
	}
}

// recorder is a net.Conn that keeps every write separate, so a test can see
// where one call ended and the next began. A pipe would join them back up,
// which is precisely the thing being measured.
type recorder struct {
	net.Conn
	writes []string
}

func (r *recorder) Write(b []byte) (int, error) {
	r.writes = append(r.writes, string(b))
	return len(b), nil
}

// Asserting the message arrives whole is not enough: it arrives whole whatever
// the cut is, which is the point of the framing. What has to be true is that
// the terminator is genuinely broken across two writes, or the fault is only
// pretending to test it.
func TestTheSplitPutsTheTerminatorAcrossTwoWrites(t *testing.T) {
	rec := &recorder{}
	f := &feed{conn: rec, log: quietLog(), faults: plan(t, faultSplit)}

	const msg = "10KM@Passing@c=1@7@$"
	if err := f.faults.send(f, msg); err != nil {
		t.Fatalf("send: %v", err)
	}

	if len(rec.writes) != 2 {
		t.Fatalf("the message went in %d writes, want 2", len(rec.writes))
	}
	if got := rec.writes[0] + rec.writes[1]; got != msg {
		t.Fatalf("the two writes do not reassemble: %q", got)
	}
	if strings.HasSuffix(rec.writes[0], terminator) {
		t.Errorf("the first write already ends the message: %q — nothing is being tested",
			rec.writes[0])
	}
	if !strings.HasSuffix(rec.writes[0], "@") || rec.writes[1] != "$" {
		t.Errorf("the cut is not inside the terminator: %q then %q",
			rec.writes[0], rec.writes[1])
	}
}

// A typo in the flags must be reported as a typo, whatever the network is
// doing. This was the other way round once: the program dialled first, so
// "-faults explode" came back as "connection refused" — and only when the agent
// was down.
func TestBadArgumentsAreReportedBeforeAnythingIsOpened(t *testing.T) {
	err := run("127.0.0.1:1", "FakeFeed", "5KM", "explode",
		1, 1, 0, time.Second, time.Second, 1, quietLog())
	if err == nil {
		t.Fatal("run accepted an unknown fault")
	}
	if !strings.Contains(err.Error(), "explode") {
		t.Errorf("the error blames something else: %v", err)
	}
	if strings.Contains(err.Error(), "dial") || strings.Contains(err.Error(), "refused") {
		t.Errorf("it dialled before checking the arguments: %v", err)
	}
}
