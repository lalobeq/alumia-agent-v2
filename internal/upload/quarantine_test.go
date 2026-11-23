package upload

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	_ "modernc.org/sqlite"

	"github.com/lalobeq/alumia-agent-v2/internal/protocol"
	"github.com/lalobeq/alumia-agent-v2/internal/store"
)

// pickySender refuses any payload containing one of the ids it dislikes, the
// way a validator at the far end would: the answer is about the request, and
// says nothing about which event in it caused the trouble.
type pickySender struct {
	fakeSender
	poison map[string]bool
	calls  int
}

func newPicky(ids ...string) *pickySender {
	p := &pickySender{poison: map[string]bool{}}
	p.sent = make(chan struct{}, 256)
	for _, id := range ids {
		p.poison[id] = true
	}
	return p
}

func (p *pickySender) Send(ctx context.Context, pay Payload) error {
	p.mu.Lock()
	p.calls++
	for _, e := range pay.Events {
		if p.poison[e.ID] {
			p.mu.Unlock()
			return fmt.Errorf("%w: 400 Bad Request", ErrRejected)
		}
	}
	p.mu.Unlock()
	return p.fakeSender.Send(ctx, pay)
}

func (p *pickySender) requests() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.calls
}

// storeN appends n events one at a time so their ids are known and their order
// is fixed, and returns the ids in that order.
func storeN(t *testing.T, s *store.Store, n int) []string {
	t.Helper()
	ids := make([]string, n)
	for i := range n {
		rec := protocol.Record{"c": fmt.Sprintf("%07d", i), "t": "13:11:30.904"}
		if _, err := s.Append(context.Background(), "10KM", protocol.FuncPassing, []protocol.Record{rec}, nil); err != nil {
			t.Fatalf("Append %d: %v", i, err)
		}
		ids[i] = store.EventID("10KM", protocol.FuncPassing, rec)
		// No pause between them: Claim breaks a tie in received_at by rowid,
		// the order rows were stored in, so "the poison is ninth" holds even
		// when they share a millisecond.
	}
	return ids
}

func counts(t *testing.T, s *store.Store) (pending, quarantined int) {
	t.Helper()
	ctx := context.Background()
	p, err := s.Pending(ctx)
	if err != nil {
		t.Fatalf("Pending: %v", err)
	}
	q, err := s.Quarantined(ctx)
	if err != nil {
		t.Fatalf("Quarantined: %v", err)
	}
	return p, q
}

// The headline. One event the server will never take, sixteen in the batch,
// and the other fifteen have to arrive.
func TestBisectionFindsThePoisonAndSendsTheRest(t *testing.T) {
	s := openStore(t)
	ids := storeN(t, s, 16)
	send := newPicky(ids[9])
	u := mustNew(t, s, send, "venue-42", 16, settle, time.Millisecond, 10*time.Millisecond, quietLog())

	// Drains rather than one drain. A pass stops after quarantining, so the
	// events that were behind the poison one go on the next one — which is the
	// design, and asserting otherwise would be asserting against the guard.
	total := 0
	for pass := 1; pass <= 4; pass++ {
		n, err := u.drain(context.Background())
		if err != nil {
			t.Fatalf("drain %d: %v", pass, err)
		}
		total += n
		if p, _ := counts(t, s); p == 0 {
			break
		}
	}

	if total != 15 {
		t.Errorf("delivered %d events, want the 15 that were not poison", total)
	}
	pending, quarantined := counts(t, s)
	if quarantined != 1 {
		t.Fatalf("quarantined %d events, want exactly the poison one", quarantined)
	}
	if pending != 0 {
		t.Errorf("%d events still queued, want 0", pending)
	}

	list, err := s.Quarantines(context.Background(), 10)
	if err != nil {
		t.Fatalf("Quarantines: %v", err)
	}
	if list[0].ID != ids[9] {
		t.Errorf("quarantined %q, want the poison event %q", list[0].ID, ids[9])
	}
	if list[0].Reason == "" {
		t.Errorf("no reason recorded")
	}

	// The poison never reached the server, and nothing else was quarantined to
	// get there: 15 delivered plus 1 quarantined is all 16 accounted for.
	for _, p := range send.batches() {
		for _, e := range p.Events {
			if e.ID == ids[9] {
				t.Errorf("the server was told it had the poison event")
			}
		}
	}

	// Halving, not one at a time. Finding one bad event among 16 by asking
	// about each in turn costs at least 16 requests; bisection costs about
	// 2*log2(16), plus one more pass to clear what was behind it. The bound is
	// loose on purpose — the claim is the shape of the growth, not a count.
	if n := send.requests(); n > 12 {
		t.Errorf("took %d requests to find one poison event in 16; that is a linear scan", n)
	}
}

// Nothing sent, nothing quarantined, everything still owed. A wrong API key
// must not be able to spend the race one passing at a time.
func TestAMisconfiguredServerQuarantinesNothing(t *testing.T) {
	s := openStore(t)
	storeN(t, s, 8)
	send := newSender()
	send.breakIt(fmt.Errorf("%w: 401 Unauthorized", ErrMisconfigured))
	u := mustNew(t, s, send, "venue-42", 8, settle, time.Millisecond, 10*time.Millisecond, quietLog())

	if _, err := u.drain(context.Background()); err == nil {
		t.Fatal("drain returned nil against a server refusing this agent")
	}

	pending, quarantined := counts(t, s)
	if quarantined != 0 {
		t.Errorf("quarantined %d events because the credential is wrong", quarantined)
	}
	if pending != 8 {
		t.Errorf("%d events still queued, want all 8", pending)
	}
}

// The blast-radius guard, and it is a clock rather than a counter.
//
// It used to be one per drain pass, which sounded like a rate and was not: a
// pass is triggered by the wake channel, so a race produces passes as fast as
// it produces passings. A soak watching a server refuse every batch quarantined
// eighteen passings in two seconds — a cap that bounded nothing.
func TestQuarantineIsRateLimitedByTheClockNotByPasses(t *testing.T) {
	s := openStore(t)
	ids := storeN(t, s, 8)
	send := newPicky(ids...)
	u := mustNew(t, s, send, "venue-42", 8, settle, time.Millisecond, 10*time.Millisecond, quietLog())
	u.quarantineEvery = time.Hour

	// However many passes run, one goes.
	for pass := 1; pass <= 5; pass++ {
		if _, err := u.drain(context.Background()); err != nil {
			t.Fatalf("drain %d: %v", pass, err)
		}
	}
	if _, quarantined := counts(t, s); quarantined != 1 {
		t.Fatalf("%d events quarantined across five passes inside one interval, want 1",
			quarantined)
	}

	// And when the interval has passed, the next one may go.
	u.lastQuarantine = time.Now().Add(-2 * time.Hour)
	if _, err := u.drain(context.Background()); err != nil {
		t.Fatalf("drain: %v", err)
	}
	if _, quarantined := counts(t, s); quarantined != 2 {
		t.Errorf("%d quarantined after the interval passed, want 2", quarantined)
	}
}

// Nothing is lost while the clock runs. The events a refusal will eventually
// quarantine stay queued meanwhile, which is the whole reason waiting is safe.
func TestWaitingToQuarantineStrandsNothing(t *testing.T) {
	s := openStore(t)
	ids := storeN(t, s, 8)
	send := newPicky(ids...)
	u := mustNew(t, s, send, "venue-42", 8, settle, time.Millisecond, 10*time.Millisecond, quietLog())
	u.quarantineEvery = time.Hour

	for pass := range 5 {
		if _, err := u.drain(context.Background()); err != nil {
			t.Fatalf("drain %d: %v", pass, err)
		}
	}
	pending, quarantined := counts(t, s)
	if quarantined+pending != 8 {
		t.Errorf("%d queued and %d quarantined; 8 passings went in", pending, quarantined)
	}
	if pending != 7 {
		t.Errorf("%d still queued, want the 7 that were not quarantined", pending)
	}
}

// A record the outbox cannot read is poison this agent can identify without
// asking anybody. It is quarantined before the send, and the rest of the batch
// goes.
func TestAnUnreadableRecordIsQuarantinedNotSent(t *testing.T) {
	s := openStore(t)
	ids := storeN(t, s, 4)
	corrupt(t, s, ids[1])

	send := newSender()
	u := mustNew(t, s, send, "venue-42", 4, settle, time.Millisecond, 10*time.Millisecond, quietLog())

	sent, err := u.drain(context.Background())
	if err != nil {
		t.Fatalf("drain: %v", err)
	}
	if sent != 3 {
		t.Errorf("delivered %d events, want the 3 that were readable", sent)
	}

	pending, quarantined := counts(t, s)
	if quarantined != 1 || pending != 0 {
		t.Errorf("pending %d, quarantined %d; want 0 and 1", pending, quarantined)
	}
	for _, p := range send.batches() {
		for _, e := range p.Events {
			if e.ID == ids[1] {
				t.Errorf("the unreadable event was sent anyway")
			}
		}
	}
}

// The whole loop, not one drain: the poison stops blocking and everything
// behind it reaches the server on a later pass.
func TestABacklogGetsPastAPoisonedEvent(t *testing.T) {
	s := openStore(t)
	ids := storeN(t, s, 6)
	send := newPicky(ids[0]) // first in the queue, so it blocks all five behind it
	u := mustNew(t, s, send, "venue-42", 6, settle, time.Millisecond, 10*time.Millisecond, quietLog())

	for pass := 0; pass < 3; pass++ {
		if _, err := u.drain(context.Background()); err != nil {
			t.Fatalf("drain %d: %v", pass, err)
		}
	}

	pending, quarantined := counts(t, s)
	if pending != 0 {
		t.Errorf("%d events still stuck behind the poison one", pending)
	}
	if quarantined != 1 {
		t.Errorf("quarantined %d, want 1", quarantined)
	}
	if send.count() != 5 {
		t.Errorf("the server received %d events, want the 5 good ones", send.count())
	}
}

// corrupt rewrites one stored record so it will not parse, standing in for an
// outbox damaged by something outside this program. It opens the file directly
// rather than going through the store, because there is deliberately no
// supported way to store something unreadable — which is the point.
func corrupt(t *testing.T, s *store.Store, id string) {
	t.Helper()
	db, err := sql.Open("sqlite", "file:"+s.Path()+"?_pragma=busy_timeout(5000)")
	if err != nil {
		t.Fatalf("reopening the outbox: %v", err)
	}
	defer db.Close()
	res, err := db.Exec(`UPDATE events SET record = ? WHERE id = ?`, "c=1|garbage", id)
	if err != nil {
		t.Fatalf("corrupting %s: %v", id, err)
	}
	if n, _ := res.RowsAffected(); n != 1 {
		t.Fatalf("corrupting %s changed %d rows, want 1", id, n)
	}
}

// The same cap, reached the other way. A parser that started refusing every
// stored record must not be able to quarantine the backlog in one pass.
func TestUnreadableRecordsGoOneAtATime(t *testing.T) {
	s := openStore(t)
	ids := storeN(t, s, 4)
	for _, id := range ids {
		corrupt(t, s, id)
	}

	send := newSender()
	u := mustNew(t, s, send, "venue-42", 4, settle, time.Millisecond, 10*time.Millisecond, quietLog())

	// The interval is dropped to nothing here so that this test is about the
	// one-at-a-time rule alone. What the clock does to this same branch is
	// TestAnUnreadableRecordWaitsForTheClockToo, below.
	u.quarantineEvery = 0

	for pass := 1; pass <= 3; pass++ {
		sent, err := u.drain(context.Background())
		if err != nil {
			t.Fatalf("drain %d: %v", pass, err)
		}
		if sent != 0 {
			t.Errorf("pass %d sent %d unreadable events", pass, sent)
		}
		pending, quarantined := counts(t, s)
		if quarantined != pass {
			t.Fatalf("after %d passes %d are quarantined, want %d", pass, quarantined, pass)
		}
		if pending != 4-pass {
			t.Errorf("after %d passes %d are still queued, want %d", pass, pending, 4-pass)
		}
	}

	// Nothing was sent, and in particular no empty payload was sent: a batch
	// whose every event is unreadable has nothing to post.
	if len(send.batches()) != 0 {
		t.Errorf("the server was called %d times with nothing to say", len(send.batches()))
	}
}

// Delivered is recorded only after the server has them, so a failure here
// leaves them queued and they are sent again — which the server absorbs,
// because every event carries its identity. Losing them instead would be the
// one unrecoverable outcome.
func TestAFailureToRecordDeliveryLeavesThemQueued(t *testing.T) {
	s := openStore(t)
	storeN(t, s, 3)

	// A batch bigger than the outbox, so the pass ends after this one batch.
	// With a batch of exactly 3 the drain goes round again and fails on Claim
	// against the now-closed store — and the test would pass on that error
	// rather than on the one it is about.
	send := newSender()
	u := mustNew(t, s, send, "venue-42", 10, settle, time.Millisecond, 10*time.Millisecond, quietLog())

	// The store dies between the server accepting the batch and the agent
	// writing that down — a power cut, or a disk that has gone away.
	closeAfterSend := &closingSender{fakeSender: send, store: s}
	u.send = closeAfterSend

	if _, err := u.drain(context.Background()); err == nil {
		t.Fatal("drain reported success when it could not record the delivery")
	}

	// Reopened, because the assertion is about what is on disk.
	reopened, err := store.Open(s.Path())
	if err != nil {
		t.Fatalf("reopening: %v", err)
	}
	defer reopened.Close()

	pending, quarantined := counts(t, reopened)
	if pending != 3 {
		t.Errorf("%d events queued after a failed mark, want all 3", pending)
	}
	if quarantined != 0 {
		t.Errorf("quarantined %d events over a storage failure", quarantined)
	}
}

type closingSender struct {
	*fakeSender
	store *store.Store
}

func (c *closingSender) Send(ctx context.Context, p Payload) error {
	if err := c.fakeSender.Send(ctx, p); err != nil {
		return err
	}
	return c.store.Close()
}

// The clock governs the unreadable-record path as well as the refusal path, and
// that branch had no coverage under a real interval — the test above sets the
// interval to zero, which is exactly where a rate limit hides.
func TestAnUnreadableRecordWaitsForTheClockToo(t *testing.T) {
	s := openStore(t)
	ids := storeN(t, s, 4)
	for _, id := range ids {
		corrupt(t, s, id)
	}

	send := newSender()
	u := mustNew(t, s, send, "venue-42", 4, settle, time.Millisecond, 10*time.Millisecond, quietLog())
	u.quarantineEvery = time.Hour

	for pass := range 5 {
		if _, err := u.drain(context.Background()); err != nil {
			t.Fatalf("drain %d: %v", pass, err)
		}
	}

	pending, quarantined := counts(t, s)
	if quarantined != 1 {
		t.Errorf("%d unreadable records quarantined across five passes inside one "+
			"interval, want 1", quarantined)
	}
	if pending != 3 {
		t.Errorf("%d still queued, want the 3 the clock has not reached yet", pending)
	}
	if len(send.batches()) != 0 {
		t.Errorf("%d batches were sent from an outbox of unreadable records",
			len(send.batches()))
	}
}

// The point of waiting is to stop asking. A refused head used to be
// re-bisected on every wake — eight refused requests per arriving passing, for
// the whole interval, against a server already known to be unhappy.
func TestAWaitingDrainStopsAskingTheServer(t *testing.T) {
	s := openStore(t)
	ids := storeN(t, s, 8)
	send := newPicky(ids...)
	u := mustNew(t, s, send, "venue-42", 8, settle, time.Millisecond, 10*time.Millisecond, quietLog())
	u.quarantineEvery = time.Hour

	// Two passes, not one. The first finds the poison and quarantines it; the
	// second is the one that discovers the queue is blocked, because the drain
	// cannot know it is stuck until it tries. That is one bisection per outage
	// rather than one per wake, which is the whole difference.
	//
	// Blocking eagerly after a quarantine would save that second pass and cost
	// far more: with the poison just removed, everything behind it is
	// deliverable, and stalling for the interval would hold up a race for no
	// reason at all.
	for pass := range 2 {
		if _, err := u.drain(context.Background()); err != nil {
			t.Fatalf("drain %d: %v", pass, err)
		}
	}
	after := send.requests()
	if after == 0 {
		t.Fatal("the first passes asked nothing, so there is nothing to compare")
	}

	for range 20 {
		if _, err := u.drain(context.Background()); err != nil {
			t.Fatalf("drain: %v", err)
		}
	}

	if got := send.requests(); got != after {
		t.Errorf("%d requests after twenty more passes, want the %d from the first: "+
			"waiting means waiting", got, after)
	}
}

// A quarantine that failed must not spend the interval. Stamping the clock
// first meant a failed one still bought thirty seconds of silence — and with
// the waiting path deliberately quiet, the outbox stayed blocked while the log
// said nothing at all.
func TestAFailedQuarantineDoesNotSpendTheInterval(t *testing.T) {
	s := openStore(t)
	u := mustNew(t, s, newSender(), "venue-42", 8, settle, time.Millisecond, 10*time.Millisecond, quietLog())

	before := u.lastQuarantine
	err := u.quarantine(context.Background(), "no-such-event-in-the-outbox", "why")
	if err == nil {
		t.Fatal("quarantining an id that is not in the outbox succeeded")
	}
	if !u.lastQuarantine.Equal(before) {
		t.Errorf("a quarantine that failed still moved the clock: %v then %v",
			before, u.lastQuarantine)
	}
	if !u.mayQuarantine(time.Now()) {
		t.Errorf("the next quarantine is blocked by one that never happened")
	}
}

// refusing answers every payload the way a server whose validator has broken
// would, or one that refuses a location nobody has mapped yet: 400, about the
// data, so the drain splits the batch and quarantines what is left alone.
func refusing(accept *atomic.Bool) *scriptedSender {
	return &scriptedSender{result: func(context.Context) error {
		if accept != nil && accept.Load() {
			return nil
		}
		return fmt.Errorf("%w: 400 Bad Request", ErrRejected)
	}}
}

// A server that refuses everything used to empty the race into quarantine,
// one passing every 30 seconds with no ceiling, each one needing a person on
// the timing PC to get back. After three refused in a row with nothing
// accepted between, the agent cannot tell a broken server from bad data, so it
// stops deciding: it holds the queue instead.
func TestAServerRefusingEverythingQuarantinesThreeThenHolds(t *testing.T) {
	s := openStore(t)
	storeN(t, s, 10)
	u := mustNew(t, s, refusing(nil), "venue-42", 4, quarantineEvery, time.Millisecond, 10*time.Millisecond, quietLog())
	u.quarantineEvery = 0 // the clock is not what is under test

	var err error
	for range 8 {
		_, err = u.drain(context.Background())
	}
	pending, quarantined := counts(t, s)
	if quarantined != 3 {
		t.Errorf("quarantined %d, want 3 and then a hold", quarantined)
	}
	if pending != 7 {
		t.Errorf("%d still queued, want the other 7", pending)
	}
	if !errors.Is(err, errHolding) {
		t.Errorf("the drain reported %v, want the hold", err)
	}
}

// The count is of refusals with nothing accepted between them. A batch the
// server takes whole, in one request, says it takes what it is given, so the
// count starts again.
func TestADeliveryResetsTheRefusalCount(t *testing.T) {
	s := openStore(t)
	storeN(t, s, 20)
	var accept atomic.Bool
	u := mustNew(t, s, refusing(&accept), "venue-42", 4, quarantineEvery, time.Millisecond, 10*time.Millisecond, quietLog())
	u.quarantineEvery = 0
	ctx := context.Background()

	u.drain(ctx)
	u.drain(ctx)
	if _, q := counts(t, s); q != 2 {
		t.Fatalf("quarantined %d after two refused passes, want 2", q)
	}

	accept.Store(true)
	if n, err := u.drain(ctx); err != nil || n == 0 {
		t.Fatalf("the accepting pass sent %d and returned %v", n, err)
	}
	accept.Store(false)
	more := make([]protocol.Record, 10)
	for i := range more {
		more[i] = protocol.Record{"c": fmt.Sprintf("9%06d", i), "t": "13:20:00.000"}
	}
	if _, err := s.Append(ctx, "10KM", protocol.FuncPassing, more, nil); err != nil {
		t.Fatalf("Append: %v", err)
	}

	for range 8 {
		u.drain(ctx)
	}
	if _, q := counts(t, s); q != 2+3 {
		t.Errorf("quarantined %d in all, want 5: the 2 before the delivery and 3 after it", q)
	}
}

// Holding means asking once a pass, not splitting the batch again to find an
// event the agent has already decided not to quarantine: one request, against
// a server already refusing.
func TestWhileHoldingEachPassSendsOnce(t *testing.T) {
	s := openStore(t)
	storeN(t, s, 10)
	send := refusing(nil)
	u := mustNew(t, s, send, "venue-42", 4, quarantineEvery, time.Millisecond, 10*time.Millisecond, quietLog())
	u.quarantineEvery = 0
	ctx := context.Background()

	for range 4 { // three quarantines, and the pass that holds
		u.drain(ctx)
	}
	before := send.calls.Load()
	_, err := u.drain(ctx)
	if n := send.calls.Load() - before; n != 1 {
		t.Errorf("a pass while holding sent %d requests, want 1", n)
	}
	if !errors.Is(err, errHolding) {
		t.Errorf("the pass reported %v, want the hold", err)
	}
	if _, q := counts(t, s); q != 3 {
		t.Errorf("quarantined %d, want still 3", q)
	}
}

// And the hold ends by itself once the server takes the batch again, which is
// how a fixed server or a newly mapped location gets the race back without
// anybody touching the timing PC.
func TestAHoldClearsWhenTheServerAccepts(t *testing.T) {
	s := openStore(t)
	storeN(t, s, 10)
	var accept atomic.Bool
	u := mustNew(t, s, refusing(&accept), "venue-42", 4, quarantineEvery, time.Millisecond, 10*time.Millisecond, quietLog())
	u.quarantineEvery = 0
	ctx := context.Background()

	for range 5 {
		u.drain(ctx)
	}
	accept.Store(true)
	n, err := u.drain(ctx)
	if err != nil {
		t.Fatalf("the first pass after the server came back returned %v", err)
	}
	if pending, quarantined := counts(t, s); n != 7 || pending != 0 || quarantined != 3 {
		t.Errorf("sent %d, %d still queued, %d quarantined; want 7, 0 and 3", n, pending, quarantined)
	}
}

// locationRefuser refuses any payload holding a passing from one location, the
// way a server would that has not had that mat mapped yet.
type locationRefuser struct{ refuse string }

func (l *locationRefuser) Send(_ context.Context, p Payload) error {
	for _, e := range p.Events {
		if e.Location == l.refuse {
			return fmt.Errorf("%w: 422 Unprocessable Entity: unknown location %q", ErrRejected, e.Location)
		}
	}
	return nil
}

// A server that refuses one location and takes the others is the case the hold
// was written for: a mat nobody has mapped yet, at a venue with several. The
// split that finds each refused passing delivers the ones beside it first, and
// that delivery used to reset the count, so it never passed one and the hold
// never came: the verifier saw 20 of the 20 refused passings quarantined in 60
// passes. Only a batch the server takes whole now starts the count again.
func TestOneRefusedLocationAmongOthersStillHolds(t *testing.T) {
	s := openStore(t)
	ctx := context.Background()
	for i := range 40 {
		loc := "5KM"
		if i%2 == 1 {
			loc = "10KM"
		}
		rec := protocol.Record{"c": fmt.Sprintf("%07d", i), "t": "13:11:30.904"}
		if _, err := s.Append(ctx, loc, protocol.FuncPassing, []protocol.Record{rec}, nil); err != nil {
			t.Fatalf("Append: %v", err)
		}
	}
	u := mustNew(t, s, &locationRefuser{refuse: "10KM"}, "venue-42", 8, quarantineEvery, time.Millisecond, 10*time.Millisecond, quietLog())
	u.quarantineEvery = 0 // the clock is not what is under test, as in the hold tests

	var err error
	for range 60 {
		_, err = u.drain(ctx)
	}
	if _, quarantined := counts(t, s); quarantined != refusalsBeforeHolding {
		t.Errorf("quarantined %d passings from the one refused location, want %d and then a hold",
			quarantined, refusalsBeforeHolding)
	}
	if !errors.Is(err, errHolding) {
		t.Errorf("the drain reported %v, want the hold", err)
	}
}

// A batch with nothing in it the outbox can read sends nothing, and the server
// has said nothing, so the count of refusals stands. Counted as a delivery, it
// would let one unreadable record between refusals release a hold, and the
// refused passings after it would start going into quarantine again.
func TestAnUnreadableBatchDoesNotReleaseAHold(t *testing.T) {
	s := openStore(t)
	ids := storeN(t, s, 6)
	corrupt(t, s, ids[3])
	u := mustNew(t, s, refusing(nil), "venue-42", 1, quarantineEvery, time.Millisecond, 10*time.Millisecond, quietLog())
	u.quarantineEvery = 0
	ctx := context.Background()

	var err error
	for range 8 {
		_, err = u.drain(ctx)
	}
	// The three refused, then the unreadable one, which needs no server to
	// decide, and then the hold: the last two stay queued.
	if pending, quarantined := counts(t, s); quarantined != 4 || pending != 2 {
		t.Errorf("%d quarantined and %d queued, want 4 and 2", quarantined, pending)
	}
	if !errors.Is(err, errHolding) {
		t.Errorf("the drain reported %v, want the hold", err)
	}
}
