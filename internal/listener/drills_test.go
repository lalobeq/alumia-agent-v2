package listener

import (
	"context"
	"fmt"
	"math/rand"
	"strings"
	"sync"
	"testing"
	"time"
)

// stillServing is what turns "did not crash" into "still works".
//
// Every drill ends with it. Without it a drill passes just as happily when the
// agent has quietly stopped accepting connections, or has wedged every
// remaining goroutine — which are the failures that matter and the ones a
// panic-free run says nothing about.
func stillServing(t *testing.T, addr string) {
	t.Helper()
	e := dial(t, addr)
	e.handshake()
	e.send("Finish@Passing@t=13:11:30.904|c=0000099@9999@$")
	e.expect("Test@AckPassing@9999@$")
}

// countingSink records how many batches arrived, so a drill can show the agent
// acted on the fault rather than never having seen it.
func countingSink() (Sink, func() int) {
	var mu sync.Mutex
	var n int
	return func(context.Context, Batch) error {
			mu.Lock()
			n++
			mu.Unlock()
			return nil
		}, func() int {
			mu.Lock()
			defer mu.Unlock()
			return n
		}
}

// A reset arriving part-way through a message: the exporter's machine died, or
// its cable was pulled, half a Passing into the wire.
func TestDrillAbruptCloseMidMessage(t *testing.T) {
	sink, count := countingSink()
	addr, _ := agent(t, sink)

	e := dial(t, addr)
	e.handshake()
	e.send("10KM@Passing@t=13:11:30.904|c=00000") // no terminator, no end
	e.abruptClose()

	if got := count(); got != 0 {
		t.Errorf("the sink saw %d batches from half a message", got)
	}
	stillServing(t, addr)
}

// Half-open: the peer has said everything it is going to say and closed its
// writing side, but is still listening. Anything already owed to it has to
// arrive — the connection is not dead, it is one-directional.
func TestDrillHalfOpenSocket(t *testing.T) {
	sink, count := countingSink()
	addr, _ := agent(t, sink)

	e := dial(t, addr)
	e.handshake()
	e.send("10KM@Passing@t=13:11:30.904|c=0000041@1016@$")
	e.halfClose()

	// The acknowledgement is owed and must still be delivered.
	e.expect("Test@AckPassing@1016@$")
	e.expectClosed()

	if got := count(); got != 1 {
		t.Errorf("the sink saw %d batches, want 1", got)
	}
	stillServing(t, addr)
}

// Bytes with no protocol in them at all. The agent must not reply to them, must
// not wedge, and must still be there afterwards.
func TestDrillGarbage(t *testing.T) {
	sink, count := countingSink()
	addr, _ := agent(t, sink)

	r := rand.New(rand.NewSource(1))
	blob := make([]byte, 4096)
	r.Read(blob)

	e := dial(t, addr)
	e.send(string(blob))
	e.expectSilence(200 * time.Millisecond)
	e.conn.Close()

	if got := count(); got != 0 {
		t.Errorf("the sink saw %d batches of noise", got)
	}
	stillServing(t, addr)
}

// Garbage shaped like the protocol is the harder case: it frames, so it reaches
// the parser rather than dying at the boundary. Each of these is a different
// way to be wrong, and none may be answered or stored.
//
// Every one of them is a message that cannot be acknowledged at all. A Passing
// with a usable number whose records cannot be read is not on this list: it is
// kept and acknowledged, and TestDrillUnreadableRecordsAreKeptAndAcknowledged
// holds it to that.
func TestDrillStructuredNonsense(t *testing.T) {
	sink, count := countingSink()
	addr, _ := agent(t, sink)

	nonsense := []string{
		"@$",                                // empty message
		"@@$",                               // empty source and function
		"OnlyASource@$",                     // no function
		"10KM@Passing@$",                    // a Passing with no records and no number
		"10KM@Passing@t=13:11:30.904|c=1@$", // a record but no message number
		"10KM@Passing@t=13:11:30.904|c=1@t=13:11:30.904|c=2@$", // the number left off: a record where it goes
		strings.Repeat("@", 64) + "$",
	}

	e := dial(t, addr)
	for _, n := range nonsense {
		e.send(n)
	}
	e.expectSilence(200 * time.Millisecond)
	e.conn.Close()

	if got := count(); got != 0 {
		t.Errorf("the sink saw %d batches of structured nonsense", got)
	}
	stillServing(t, addr)
}

// A Passing or Marker with a usable number is acknowledged even when records in
// it cannot be read, because they are kept: the sink is handed them, and must
// store them with the rest. Refusing the message instead was a refusal for
// ever, since the sender resends the same bytes, and the good records beside a
// bad one were never stored.
func TestDrillUnreadableRecordsAreKeptAndAcknowledged(t *testing.T) {
	var mu sync.Mutex
	var batches []Batch
	sink := func(_ context.Context, b Batch) error {
		mu.Lock()
		batches = append(batches, b)
		mu.Unlock()
		return nil
	}
	addr, _ := agent(t, sink)

	tests := []struct {
		send, ack  string
		readable   int
		unreadable string
	}{
		{"10KM@Passing@||||@1016@$", "Test@AckPassing@1016@$", 0, "||||"},                                   // nothing but separators
		{"10KM@Passing@c=1|c=2@1@$", "Test@AckPassing@1@$", 0, "c=1|c=2"},                                   // a duplicate key
		{"10KM@Passing@t=13:11:30.904|c=1@c=2|x@t=13:11:30.904|c=3@7@$", "Test@AckPassing@7@$", 2, "c=2|x"}, // one bad among good
		{"Start@Marker@n=Wave 1|2@8@$", "Test@AckMarker@8@$", 0, "n=Wave 1|2"},                              // a typed "|"
		{"Start@Marker@t=11:03:40.347|mt=Marker|n=Split@km=5@9@$", "Test@AckMarker@9@$", 1, "km=5"},         // a typed "@" before an "="
	}

	e := dial(t, addr)
	e.handshake()
	for _, tc := range tests {
		e.send(tc.send)
		e.expect(tc.ack)
	}
	e.conn.Close()

	// Copied out under the lock and released at once: stillServing below sends
	// a Passing, and the sink would wait on a lock this test still held.
	mu.Lock()
	seen := append([]Batch(nil), batches...)
	mu.Unlock()

	if len(seen) != len(tests) {
		t.Fatalf("the sink saw %d batches, want %d", len(seen), len(tests))
	}
	for i, tc := range tests {
		b := seen[i]
		if len(b.Records) != tc.readable {
			t.Errorf("%q: %d readable records, want %d", tc.send, len(b.Records), tc.readable)
		}
		if len(b.Unreadable) != 1 || b.Unreadable[0].Raw != tc.unreadable {
			t.Errorf("%q: unreadable %v, want only %q", tc.send, b.Unreadable, tc.unreadable)
		}
	}
	stillServing(t, addr)
}

// A message that simply stops. There is no resynchronisation marker in this
// format, so the connection goes — but only that connection.
func TestDrillTruncation(t *testing.T) {
	sink, count := countingSink()
	addr, _ := agent(t, sink)

	e := dial(t, addr)
	e.handshake()
	e.send("10KM@Passing@t=13:11:30.904|c=0000041@1016") // one terminator short
	e.halfClose()
	e.expectClosed()

	if got := count(); got != 0 {
		t.Errorf("the sink saw %d batches from a truncated message", got)
	}
	stillServing(t, addr)
}

// Two exporters live at the same time, with their traffic interleaved rather
// than one after the other. Sequential connections would exercise none of the
// sharing this is meant to check, and would give the race detector nothing to
// look at.
func TestDrillTwoClientsAtOnce(t *testing.T) {
	sink, count := countingSink()
	addr, _ := agent(t, sink)

	a := dial(t, addr)
	b := dial(t, addr)

	a.handshake()
	b.handshake()

	const each = 20
	var wg sync.WaitGroup
	for i, e := range []*exporter{a, b} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for n := range each {
				number := fmt.Sprintf("%d%03d", i+1, n)
				e.send(fmt.Sprintf("loc%d@Passing@t=13:11:30.904|c=000004%d@%s@$", i, n%10, number))
				e.expect("Test@AckPassing@" + number + "@$")
			}
		}()
	}
	wg.Wait()

	if got := count(); got != 2*each {
		t.Errorf("the sink saw %d batches, want %d", got, 2*each)
	}
	stillServing(t, addr)
}

// One exporter misbehaving must not disturb another that is behaving. This is
// the drill that says the failures above are scoped to a connection.
func TestDrillOneClientFailingDoesNotDisturbAnother(t *testing.T) {
	sink, count := countingSink()
	addr, _ := agent(t, sink)

	good := dial(t, addr)
	good.handshake()

	bad := dial(t, addr)
	bad.send("garbage with no terminator anywhere in it")
	bad.abruptClose()

	good.send("10KM@Passing@t=13:11:30.904|c=0000041@1016@$")
	good.expect("Test@AckPassing@1016@$")

	if got := count(); got != 1 {
		t.Errorf("the sink saw %d batches, want 1", got)
	}
	stillServing(t, addr)
}
