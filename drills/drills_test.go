//go:build drill

package drills

import (
	"testing"
	"time"
)

// The claim every drill below makes, in one place: whatever was broken, every
// passing the feed sent is at the far end when it is over, none was
// quarantined, and none is still waiting.
//
// Counted as distinct passings — runners across mats — rather than messages,
// because a message is a transport detail and a passing is a runner.
func assertNothingLost(t *testing.T, w *world, passings int) {
	t.Helper()
	w.settle(t, 30*time.Second, passings)

	s := w.stats(t)
	o := w.counts(t)
	if s.Stored != passings {
		t.Errorf("the server holds %d passings, want %d (board %+v, outbox %+v)",
			s.Stored, passings, s, o)
	}
	if o.Quarantined != 0 {
		t.Errorf("%d passings were quarantined", o.Quarantined)
	}
	if o.Pending != 0 {
		t.Errorf("%d passings never left the machine", o.Pending)
	}
	if s.Conflicts != 0 {
		t.Errorf("%d events arrived with a repeated id and different content", s.Conflicts)
	}
}

// Nothing broken. If this does not pass, nothing below means anything.
func TestAQuietRace(t *testing.T) {
	w := newWorld(t)
	w.feed(t, 12, "5KM,10KM,FINISH")
	assertNothingLost(t, w, 36)

	if s := w.stats(t); s.Duplicates != 0 {
		t.Errorf("%d duplicates in a race where nothing went wrong", s.Duplicates)
	}
}

// The server is having a moment. Retried, and nothing is discarded: a 5xx says
// nothing about the data.
func TestTheServerFailsAndComesBack(t *testing.T) {
	w := newWorld(t)
	w.fault(t, `{"mode":"500","remaining":6}`)
	w.feed(t, 12, "5KM,10KM,FINISH")
	assertNothingLost(t, w, 36)
}

// A wrong credential must cost nothing. This is the failure that would have
// made bisection worse than the problem it solves: every request refused,
// including the single-event ones the drain narrows down to.
func TestAWrongCredentialQuarantinesNothing(t *testing.T) {
	w := newWorld(t)
	w.fault(t, `{"mode":"401"}`)
	w.feed(t, 12, "5KM,10KM,FINISH")

	// Long enough for many drain passes to have run and done their worst.
	time.Sleep(3 * time.Second)
	if o := w.counts(t); o.Quarantined != 0 {
		t.Fatalf("%d passings quarantined over a bad credential", o.Quarantined)
	}

	w.fault(t, `{"mode":""}`) // somebody fixes the key
	assertNothingLost(t, w, 36)
}

// The server answers late, after the agent has given up waiting. It stored the
// batch anyway, so the retry is a genuine duplicate — at-least-once delivery
// happening for real, absorbed because every event carries its own identity.
func TestASlowServerProducesDuplicatesAndLosesNothing(t *testing.T) {
	w := newWorld(t)
	w.fault(t, `{"mode":"slow","remaining":2,"delay_ms":2500}`)
	w.feed(t, 12, "5KM,10KM,FINISH")
	assertNothingLost(t, w, 36)

	if s := w.stats(t); s.Duplicates == 0 {
		t.Errorf("no duplicate appeared; the slow answer did not outlast the timeout: %+v", s)
	}
}

// The connection is reset mid-race, with no goodbye. The agent has to survive
// it and keep serving, and the feed dials in again to deliver the rest.
func TestTheFeedDropsItsConnectionMidRace(t *testing.T) {
	w := newWorld(t)
	w.feed(t, 12, "5KM,10KM,FINISH", "-faults", "drop", "-fault-after", "3")

	// The agent is still listening, and a second exporter session completes.
	w.feed(t, 12, "5KM,10KM,FINISH")
	assertNothingLost(t, w, 36)
}

// The same passing sent twice by the exporter, unprompted, with a different
// message number each time. One event is stored and one is stored — content
// decides identity, and the message number is deliberately not part of it,
// because it varies between transmissions.
//
// This is the only drill in which a passing arrives twice from the wire, and it
// is here because without it the whole point of a content-derived identity goes
// unexercised end to end: every other drill sends each passing once, so an
// identity that changed on every transmission would pass all of them.
func TestTheSamePassingSentTwice(t *testing.T) {
	w := newWorld(t)
	w.feed(t, 12, "5KM,10KM,FINISH", "-faults", "duplicate", "-fault-after", "3")

	// Still 36 passings: one message went twice, and the second copy is the
	// same runners crossing the same mat at the same moment.
	assertNothingLost(t, w, 36)

	if o := w.counts(t); o.Total != 36 {
		t.Errorf("the outbox holds %d events, want 36 — the repeat was stored as new passings",
			o.Total)
	}
	// The server never sees it at all, and that is the point: the repeat is
	// absorbed by the outbox, where ON CONFLICT DO NOTHING meets an id derived
	// from the record's own content. A duplicate reaching the far end would
	// mean the agent had failed to recognise its own data.
	if s := w.stats(t); s.Received != 36 {
		t.Errorf("the server received %d events, want 36 — the repeat was forwarded: %+v",
			s.Received, s)
	}
}

// A message that is not V2 at all costs that message and not the connection.
// The passings around it arrive, in the same session, on the same socket.
func TestGarbageOnTheWire(t *testing.T) {
	w := newWorld(t)
	w.feed(t, 12, "5KM,10KM,FINISH", "-faults", "garbage", "-fault-after", "3")
	assertNothingLost(t, w, 36)
}

// A well-formed function this agent does not implement. The specification says
// ignore it, so it must cost nothing at all — not the message, not the link.
func TestAFunctionTheAgentDoesNotImplement(t *testing.T) {
	w := newWorld(t)
	w.feed(t, 12, "5KM,10KM,FINISH", "-faults", "unknown", "-fault-after", "3")
	assertNothingLost(t, w, 36)
}

// One message delivered in two writes, through the terminator. The framing has
// to work on the accumulated buffer.
func TestAMessageSplitAcrossTwoWrites(t *testing.T) {
	w := newWorld(t)
	w.feed(t, 12, "5KM,10KM,FINISH", "-faults", "split", "-fault-after", "3")
	assertNothingLost(t, w, 36)
}

// A refusal about the data, rather than about the agent. The server says these
// events are bad; they are not, but the agent cannot know that, and it is right
// to believe the server rather than retry forever.
//
// What is being watched is the cap. The refusal is aimed at every batch, so a
// bisection without a limit would work through the whole outbox in one pass and
// quarantine a race. One per pass, with a warning each time, is what leaves
// somebody a chance to notice.
func TestAContentRefusalQuarantinesOneAndThenWaits(t *testing.T) {
	w := newWorld(t)
	w.fault(t, `{"mode":"400"}`)
	w.feed(t, 12, "5KM,10KM,FINISH")

	// One goes.
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) && w.counts(t).Quarantined < 1 {
		time.Sleep(50 * time.Millisecond)
	}
	if o := w.counts(t); o.Quarantined != 1 {
		t.Fatalf("%d quarantined, want 1: %+v", o.Quarantined, o)
	}

	// And then the clock holds the rest back. Waiting is the assertion — a test
	// that stopped at the first one would prove a quarantine happened and
	// nothing about the cap, which is the thing being tested. Ten seconds is
	// well inside the agent's interval, and the drain is woken constantly by
	// the race that just finished.
	time.Sleep(10 * time.Second)

	o := w.counts(t)
	if o.Quarantined != 1 {
		t.Errorf("%d passings quarantined after ten more seconds of the server refusing "+
			"everything; want still 1, or the cap bounds nothing: %+v", o.Quarantined, o)
	}
	if o.Pending == 0 {
		t.Errorf("nothing is left queued: the refusal took the whole outbox")
	}

	// The server stops lying, and everything still queued goes.
	w.fault(t, `{"mode":""}`)
	quarantined := w.counts(t).Quarantined

	deadline = time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) && w.counts(t).Pending > 0 {
		time.Sleep(50 * time.Millisecond)
	}

	o = w.counts(t)
	if o.Pending != 0 {
		t.Errorf("%d passings never went after the refusal stopped: %+v", o.Pending, o)
	}
	if got := w.stats(t).Stored; got != 36-quarantined {
		t.Errorf("the server holds %d passings, want %d — 36 less the %d quarantined",
			got, 36-quarantined, quarantined)
	}
}

// The agent is killed outright — no signal handler, no shutdown, nothing
// flushed. Every passing it acknowledged is on disk or it was never on disk at
// all, and the ones it had not acknowledged are still with the feed, which
// sends them again.
//
// This is the crash test from Phase 3 at process level, and it is the closest
// these drills get to the failure that matters most. What they cannot do is
// make the disk itself fail underneath a running agent: SQLite holds the file
// open, so deleting it or removing write permission changes nothing an external
// process can observe. That path — the sink refusing to acknowledge what it
// could not store — is covered in process by the relay's own tests, and the gap
// is recorded rather than pretended away.
func TestTheAgentIsKilledMidRace(t *testing.T) {
	w := newWorld(t)

	// Nothing can leave, so the outbox is holding real work when it dies.
	w.fault(t, `{"mode":"401"}`)
	w.feed(t, 12, "5KM,10KM,FINISH")

	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) && w.counts(t).Pending < 36 {
		time.Sleep(25 * time.Millisecond)
	}
	before := w.counts(t)
	if before.Pending == 0 {
		t.Fatalf("nothing was queued, so killing it proves nothing: outbox %+v, server %+v",
			before, w.stats(t))
	}

	w.killAgent()

	// Survived the kill, on disk, unchanged.
	if after := w.counts(t); after.Pending != before.Pending {
		t.Errorf("the outbox lost work to a kill: %+v then %+v", before, after)
	}

	w.startAgent()
	w.fault(t, `{"mode":""}`)
	assertNothingLost(t, w, 36)
}

// The agent is stopped and started again in the middle of a race. Everything it
// had taken responsibility for is on disk, and goes when it comes back. This is
// the drill the outbox exists for.
func TestTheAgentIsRestartedMidRace(t *testing.T) {
	w := newWorld(t)

	// Nothing can leave while the server refuses, so the outbox has a backlog
	// to carry across the restart rather than an empty queue.
	w.fault(t, `{"mode":"401"}`)
	w.feed(t, 12, "5KM,10KM,FINISH")

	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) && w.counts(t).Pending < 36 {
		time.Sleep(25 * time.Millisecond)
	}
	before := w.counts(t)
	if before.Pending == 0 {
		t.Fatalf("nothing was queued, so the restart proves nothing: outbox %+v, server %+v",
			before, w.stats(t))
	}

	w.stopAgent()
	if after := w.counts(t); after.Pending != before.Pending {
		t.Errorf("the outbox changed while the agent was stopped: %+v then %+v", before, after)
	}

	w.startAgent()
	w.fault(t, `{"mode":""}`)
	assertNothingLost(t, w, 36)
}
