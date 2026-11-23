package upload

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/lalobeq/alumia-agent-v2/internal/protocol"
	"github.com/lalobeq/alumia-agent-v2/internal/store"
)

const settle = 5 * time.Second

func quietLog() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

// fakeSender records what it was given and fails on demand.
type fakeSender struct {
	mu       sync.Mutex
	payloads []Payload
	fail     error
	sent     chan struct{}
}

func newSender() *fakeSender { return &fakeSender{sent: make(chan struct{}, 64)} }

func (f *fakeSender) Send(_ context.Context, p Payload) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.fail != nil {
		return f.fail
	}
	f.payloads = append(f.payloads, p)
	select {
	case f.sent <- struct{}{}:
	default:
	}
	return nil
}

func (f *fakeSender) batches() []Payload {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]Payload(nil), f.payloads...)
}

func (f *fakeSender) count() int {
	n := 0
	for _, p := range f.batches() {
		n += len(p.Events)
	}
	return n
}

func (f *fakeSender) breakIt(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.fail = err
}

// mustNew is New for a test that means to build a working uploader.
func mustNew(t *testing.T, st *store.Store, send Sender, agentID string, batch int,
	wait, retryMin, retryMax time.Duration, log *slog.Logger) *Uploader {
	t.Helper()
	u, err := New(st, send, agentID, batch, wait, retryMin, retryMax, log)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return u
}

// New refuses what cannot work. A batch below one claimed nothing, so the drain
// took the outbox for empty and sent nothing, without a word: the verifier saw
// two passings still pending and no error. A wait below 10ms spins: zero was
// refused and 1ns was not, and 1ns kept a whole processor core busy claiming an
// empty outbox. A retryMax past ten minutes stops the sending for that long
// with the wakes ignored; 24h, which nothing refused, drew one wait of 23h50m.
func TestNewRefusesWhatCannotWork(t *testing.T) {
	s := openStore(t)
	for _, tc := range []struct {
		name     string
		batch    int
		wait     time.Duration
		retryMax time.Duration
	}{
		{"a batch of none", 0, time.Second, time.Minute},
		{"a negative batch", -1, time.Second, time.Minute},
		{"no wait", 200, 0, time.Minute},
		{"a negative wait", 200, -time.Second, time.Minute},
		{"a wait of 1ns", 200, time.Nanosecond, time.Minute},
		{"a wait just under 10ms", 200, 10*time.Millisecond - 1, time.Minute},
		{"a retryMax of a day", 200, time.Second, 24 * time.Hour},
		{"a retryMax just over ten minutes", 200, time.Second, 10*time.Minute + 1},
		{"a wait just over the quarantine spacing", 200, quarantineEvery + 1, time.Minute},
		{"a wait of an hour", 200, time.Hour, time.Minute},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := New(s, newSender(), "venue-42", tc.batch, tc.wait, time.Second, tc.retryMax, quietLog()); err == nil {
				t.Errorf("New accepted a batch of %d, a wait of %v and a retryMax of %v", tc.batch, tc.wait, tc.retryMax)
			}
		})
	}
	if _, err := New(s, newSender(), "venue-42", 1, 10*time.Millisecond, time.Second, 10*time.Minute, quietLog()); err != nil {
		t.Errorf("New refused the limits themselves, which work: %v", err)
	}
	if _, err := New(s, newSender(), "venue-42", 1, quarantineEvery, time.Second, time.Minute, quietLog()); err != nil {
		t.Errorf("New refused a wait of the quarantine spacing, which works: %v", err)
	}
}

func openStore(t *testing.T) *store.Store {
	t.Helper()
	s, err := store.Open(filepath.Join(t.TempDir(), "outbox.db"))
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func appendEvents(t *testing.T, s *store.Store, n int) {
	t.Helper()
	recs := make([]protocol.Record, n)
	for i := range n {
		recs[i] = protocol.Record{"c": fmt.Sprintf("%07d", i), "t": "13:11:30.904"}
	}
	if _, err := s.Append(context.Background(), "10KM", protocol.FuncPassing, recs, nil); err != nil {
		t.Fatalf("Append: %v", err)
	}
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(settle)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("%s did not happen within %v", what, settle)
}

// The point of the wake. With only the batch interval, a lone passing waits up
// to a full batch_max_wait before it reaches the board — and that is the first
// runner across, which is exactly when somebody is watching. The interval here
// is set as long as New allows, the quarantine spacing, so that anything
// arriving quickly cannot have come from the timer.
func TestAWakeSendsWithoutWaitingForTheInterval(t *testing.T) {
	s := openStore(t)
	send := newSender()
	u := mustNew(t, s, send, "venue-42", 200, quarantineEvery, time.Millisecond, 10*time.Millisecond, quietLog())

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	wake := NewWake()
	go u.Run(ctx, wake)

	// Run drains once before it waits for anything, so the outbox has to be
	// empty and that first drain finished before the event is stored. Without
	// this the initial drain races the append and can pick the event up on its
	// own — which would leave the test green whether the wake worked or not.
	time.Sleep(150 * time.Millisecond)
	if got := len(send.batches()); got != 0 {
		t.Fatalf("the first drain sent %d payloads from an empty outbox", got)
	}

	appendEvents(t, s, 1)
	Wake(wake)

	select {
	case <-send.sent:
	case <-time.After(2 * time.Second):
		t.Fatal("nothing was sent, so the wake did nothing and it is waiting " +
			"for the hour-long interval")
	}

	if got := send.count(); got != 1 {
		t.Errorf("sent %d events, want 1", got)
	}
	waitFor(t, "the event to be marked delivered", func() bool {
		n, _ := s.Pending(context.Background())
		return n == 0
	})
}

// Without any wake at all, the interval is the safety net rather than the
// mechanism: it still goes, just later.
func TestTheIntervalSendsEvenWithoutAWake(t *testing.T) {
	s := openStore(t)
	send := newSender()
	u := mustNew(t, s, send, "venue-42", 200, 20*time.Millisecond, time.Millisecond, 10*time.Millisecond, quietLog())

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go u.Run(ctx, NewWake())

	appendEvents(t, s, 1)
	waitFor(t, "the interval to send it", func() bool { return send.count() == 1 })
}

// A backlog goes in whole batches, back to back, without waiting between them.
func TestABacklogDrainsInBatches(t *testing.T) {
	s := openStore(t)
	send := newSender()
	appendEvents(t, s, 250)

	u := mustNew(t, s, send, "venue-42", 100, quarantineEvery, time.Millisecond, 10*time.Millisecond, quietLog())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	wake := NewWake()
	go u.Run(ctx, wake)
	Wake(wake)

	waitFor(t, "the backlog to drain", func() bool { return send.count() == 250 })

	batches := send.batches()
	if len(batches) != 3 {
		t.Fatalf("sent %d batches, want 3 of at most 100", len(batches))
	}
	for i, b := range batches {
		if len(b.Events) > 100 {
			t.Errorf("batch %d holds %d events, over the limit", i, len(b.Events))
		}
		if b.AgentID != "venue-42" {
			t.Errorf("batch %d has agent_id %q", i, b.AgentID)
		}
	}
	waitFor(t, "everything to be marked delivered", func() bool {
		n, _ := s.Pending(context.Background())
		return n == 0
	})
}

// A send that fails must leave everything queued. Not marking is the whole of
// requeueing, so the next drain returns exactly the same events.
func TestAFailedSendLeavesEverythingQueued(t *testing.T) {
	s := openStore(t)
	send := newSender()
	send.breakIt(errors.New("no route to host"))
	appendEvents(t, s, 5)

	u := mustNew(t, s, send, "venue-42", 200, 10*time.Millisecond, time.Millisecond, 10*time.Millisecond, quietLog())
	ctx, cancel := context.WithCancel(context.Background())
	go u.Run(ctx, NewWake())

	time.Sleep(150 * time.Millisecond)
	if n, _ := s.Pending(context.Background()); n != 5 {
		t.Errorf("pending = %d while the server is unreachable, want all 5", n)
	}
	if got := send.count(); got != 0 {
		t.Errorf("%d events were recorded as sent by a broken sender", got)
	}

	// And when the server comes back, they go.
	send.breakIt(nil)
	waitFor(t, "the backlog to go once the server returns", func() bool {
		n, _ := s.Pending(context.Background())
		return n == 0
	})
	cancel()
}

func TestNothingIsSentWhenTheOutboxIsEmpty(t *testing.T) {
	s := openStore(t)
	send := newSender()
	u := mustNew(t, s, send, "venue-42", 200, 10*time.Millisecond, time.Millisecond, 10*time.Millisecond, quietLog())

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go u.Run(ctx, NewWake())

	time.Sleep(80 * time.Millisecond)
	if got := len(send.batches()); got != 0 {
		t.Errorf("sent %d payloads with nothing to send", got)
	}
}

func TestRunReturnsWhenCancelled(t *testing.T) {
	s := openStore(t)
	u := mustNew(t, s, newSender(), "venue-42", 200, quarantineEvery, time.Millisecond, 10*time.Millisecond, quietLog())

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); u.Run(ctx, NewWake()) }()

	cancel()
	select {
	case <-done:
	case <-time.After(settle):
		t.Fatal("Run did not return on cancellation")
	}
}

// The poke comes from the goroutine that has just stored a passing. Blocking it
// would push backpressure onto Timing & Scoring for no reason, since the store
// already succeeded.
func TestWakeNeverBlocks(t *testing.T) {
	ch := NewWake()
	done := make(chan struct{})
	go func() {
		defer close(done)
		for range 1000 {
			Wake(ch)
		}
	}()
	select {
	case <-done:
	case <-time.After(settle):
		t.Fatal("Wake blocked when nobody was listening")
	}
}

func TestNilLoggerIsAccepted(t *testing.T) {
	s := openStore(t)
	send := newSender()
	u := mustNew(t, s, send, "venue-42", 200, 10*time.Millisecond, time.Millisecond, 10*time.Millisecond, nil)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go u.Run(ctx, NewWake())

	appendEvents(t, s, 1)
	waitFor(t, "the event to go", func() bool { return send.count() == 1 })
}

// An outbox that has gone away must not become a spin: every claim fails, and a
// drain that kept trying would burn a core doing it. It falls back to the
// interval instead, and still stops when told to.
func TestAnUnusableOutboxDoesNotSpin(t *testing.T) {
	s := openStore(t)
	send := newSender()
	u := mustNew(t, s, send, "venue-42", 200, 10*time.Millisecond, time.Millisecond, 10*time.Millisecond, quietLog())

	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); u.Run(ctx, NewWake()) }()

	time.Sleep(100 * time.Millisecond)
	if got := len(send.batches()); got != 0 {
		t.Errorf("sent %d payloads from an outbox that cannot be read", got)
	}

	cancel()
	select {
	case <-done:
	case <-time.After(settle):
		t.Fatal("Run did not return after the outbox failed")
	}
}
