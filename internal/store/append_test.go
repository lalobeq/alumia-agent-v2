package store

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/lalobeq/alumia-agent-v2/internal/protocol"
)

func count(t *testing.T, s *Store) int {
	t.Helper()
	n, err := s.Count(context.Background())
	if err != nil {
		t.Fatalf("Count: %v", err)
	}
	return n
}

func TestAppendStoresOneRowPerRecord(t *testing.T) {
	s := open(t)
	ctx := context.Background()

	recs := []protocol.Record{
		{"t": "13:11:30.904", "c": "0000041"},
		{"t": "13:12:21.830", "c": "0000039"},
	}
	if _, err := s.Append(ctx, "10KM", protocol.FuncPassing, recs, nil); err != nil {
		t.Fatalf("Append: %v", err)
	}
	if got := count(t, s); got != 2 {
		t.Fatalf("stored %d rows, want 2", got)
	}

	var location, function, record string
	var received int64
	var delivered any
	err := s.db.QueryRowContext(ctx,
		`SELECT location, function, record, received_at, delivered_at
		   FROM events WHERE id = ?`,
		EventID("10KM", protocol.FuncPassing, recs[0])).
		Scan(&location, &function, &record, &received, &delivered)
	if err != nil {
		t.Fatalf("reading the row back: %v", err)
	}

	if location != "10KM" || function != protocol.FuncPassing {
		t.Errorf("stored %q/%q, want 10KM/%s", location, function, protocol.FuncPassing)
	}
	if received == 0 {
		t.Error("received_at was not set")
	}
	if delivered != nil {
		t.Errorf("delivered_at = %v, want NULL — nothing has been uploaded", delivered)
	}

	// Sorted on the way in, so the same passing resent stores identically.
	if want := "c=0000041|t=13:11:30.904"; record != want {
		t.Errorf("record = %q, want %q", record, want)
	}
}

// What is on disk has to parse back, or the uploader in Phase 4 cannot use it.
func TestStoredRecordParsesBack(t *testing.T) {
	s := open(t)
	ctx := context.Background()

	// n carries a space and a value carries an "=", both of which the wire
	// format permits and neither of which may survive the round trip damaged.
	in := protocol.Record{"n": "Gunshot 1", "mt": "Gunshot", "x": "a=b"}
	if _, err := s.Append(ctx, "Finish", protocol.FuncMarker, []protocol.Record{in}, nil); err != nil {
		t.Fatalf("Append: %v", err)
	}

	var stored string
	if err := s.db.QueryRowContext(ctx, `SELECT record FROM events`).Scan(&stored); err != nil {
		t.Fatalf("reading back: %v", err)
	}

	out, err := protocol.ParseRecord(stored)
	if err != nil {
		t.Fatalf("ParseRecord(%q): %v", stored, err)
	}
	for k, v := range in {
		if out[k] != v {
			t.Errorf("key %q came back as %q, want %q", k, out[k], v)
		}
	}
	if len(out) != len(in) {
		t.Errorf("came back with %d keys, want %d", len(out), len(in))
	}
}

// The whole point of content-derived identity. Timing & Scoring resends
// anything unacknowledged, so this is the routine case, not the exceptional one.
func TestAppendingTheSameBatchTwiceStoresItOnce(t *testing.T) {
	s := open(t)
	ctx := context.Background()

	recs := []protocol.Record{
		{"t": "13:11:30.904", "c": "0000041"},
		{"t": "13:12:21.830", "c": "0000039"},
	}
	for i := range 3 {
		if _, err := s.Append(ctx, "10KM", protocol.FuncPassing, recs, nil); err != nil {
			t.Fatalf("Append %d: %v", i, err)
		}
	}
	if got := count(t, s); got != 2 {
		t.Errorf("stored %d rows after three identical appends, want 2", got)
	}
}

// Same chip and time, different location: two crossings, not one repeated.
func TestDifferentEventsAreNotCollapsed(t *testing.T) {
	s := open(t)
	ctx := context.Background()
	rec := []protocol.Record{{"t": "13:11:30.904", "c": "0000041"}}

	if _, err := s.Append(ctx, "Start", protocol.FuncPassing, rec, nil); err != nil {
		t.Fatalf("Append: %v", err)
	}
	if _, err := s.Append(ctx, "Finish", protocol.FuncPassing, rec, nil); err != nil {
		t.Fatalf("Append: %v", err)
	}
	if got := count(t, s); got != 2 {
		t.Errorf("stored %d rows, want 2 — the same chip at two locations", got)
	}
}

// Returning an error must mean nothing was stored, or an acknowledgement would
// be withheld for records that are in fact on disk — and then stored again on
// the resend, which content identity handles, but the reverse would not be safe.
func TestAppendStoresNothingWhenCancelled(t *testing.T) {
	s := open(t)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	recs := []protocol.Record{{"c": "0000041"}, {"c": "0000042"}}
	if _, err := s.Append(ctx, "10KM", protocol.FuncPassing, recs, nil); err == nil {
		t.Fatal("Append on a cancelled context returned nil")
	}
	if got := count(t, s); got != 0 {
		t.Errorf("stored %d rows despite failing", got)
	}
}

func TestAppendOfNothingIsNotAnError(t *testing.T) {
	s := open(t)
	if _, err := s.Append(context.Background(), "10KM", protocol.FuncPassing, nil, nil); err != nil {
		t.Errorf("Append with no records: %v", err)
	}
	if got := count(t, s); got != 0 {
		t.Errorf("stored %d rows from nothing", got)
	}
}

// SQLite permits one writer at a time, and the agent has a goroutine per
// connection. Without busy_timeout these fail immediately rather than waiting
// their turn, which would mean acknowledgements withheld for no reason.
func TestConcurrentAppendsAllLand(t *testing.T) {
	s := open(t)
	ctx := context.Background()

	const writers, each = 8, 10
	var wg sync.WaitGroup
	errs := make(chan error, writers*each)

	for w := range writers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range each {
				rec := protocol.Record{
					"c": fmt.Sprintf("%07d", w*each+i),
					"t": "13:11:30.904",
				}
				if _, err := s.Append(ctx, "10KM", protocol.FuncPassing, []protocol.Record{rec}, nil); err != nil {
					errs <- err
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errs)

	for err := range errs {
		t.Errorf("concurrent append: %v", err)
	}
	if got := count(t, s); got != writers*each {
		t.Errorf("stored %d rows, want %d", got, writers*each)
	}
}

// Using the outbox after it is closed is a shutdown-ordering mistake, and it
// has to be reported rather than swallowed: an append that quietly did nothing
// would still let an acknowledgement go out.
func TestUsingAClosedStoreFails(t *testing.T) {
	s := open(t)
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	ctx := context.Background()
	if _, err := s.Append(ctx, "10KM", protocol.FuncPassing, []protocol.Record{{"c": "0000041"}}, nil); err == nil {
		t.Error("Append on a closed store returned nil")
	}
	if _, err := s.Count(ctx); err == nil {
		t.Error("Count on a closed store returned nil")
	}
}

// Append says how many of a batch were new, and the answer is what makes a
// replay diagnosable.
//
// An event is named by its content, so re-sending a race stores nothing and is
// right not to. Until this count existed there was no way to tell that from a
// race that had never been stored at all: both left the outbox looking the
// same from outside, and the second is a machine working while a demonstration
// silently shows an empty board.
func TestAppendReportsHowManyWereNew(t *testing.T) {
	s := open(t)
	ctx := context.Background()

	recs := []protocol.Record{
		{"c": "0000041", "t": "13:11:30.904"},
		{"c": "0000042", "t": "13:11:31.221"},
		{"c": "0000043", "t": "13:11:31.998"},
	}

	n, err := s.Append(ctx, "5KM", protocol.FuncPassing, recs, nil)
	if err != nil {
		t.Fatalf("first append: %v", err)
	}
	if n != 3 {
		t.Errorf("a fresh outbox took %d of 3 records", n)
	}

	// The same three again: the whole batch is already held.
	n, err = s.Append(ctx, "5KM", protocol.FuncPassing, recs, nil)
	if err != nil {
		t.Fatalf("second append: %v", err)
	}
	if n != 0 {
		t.Errorf("replaying three held records reported %d new, want 0", n)
	}

	// Two held and one genuinely new, which is the case a count has to get
	// right and a boolean could not express at all.
	mixed := append([]protocol.Record{{"c": "0000044", "t": "13:11:32.500"}}, recs[:2]...)
	n, err = s.Append(ctx, "5KM", protocol.FuncPassing, mixed, nil)
	if err != nil {
		t.Fatalf("mixed append: %v", err)
	}
	if n != 1 {
		t.Errorf("a batch of one new and two held reported %d new, want 1", n)
	}

	total, err := s.Count(ctx)
	if err != nil {
		t.Fatalf("Count: %v", err)
	}
	if total != 4 {
		t.Errorf("the outbox holds %d events, want 4", total)
	}
}

// The same location and function with a different mat is a different event,
// so the count must not collapse them.
func TestTheSameRecordAtADifferentMatIsNew(t *testing.T) {
	s := open(t)
	ctx := context.Background()
	rec := []protocol.Record{{"c": "0000041", "t": "13:11:30.904"}}

	if n, err := s.Append(ctx, "5KM", protocol.FuncPassing, rec, nil); err != nil || n != 1 {
		t.Fatalf("5KM: %d new, %v", n, err)
	}
	if n, err := s.Append(ctx, "10KM", protocol.FuncPassing, rec, nil); err != nil || n != 1 {
		t.Errorf("the same record at 10KM reported %d new, want 1: the mat is part of the identity", n)
	}
}

// An empty batch is not an error and is not new.
func TestAnEmptyAppendIsZeroAndNil(t *testing.T) {
	s := open(t)
	n, err := s.Append(context.Background(), "5KM", protocol.FuncPassing, nil, nil)
	if err != nil || n != 0 {
		t.Errorf("empty append: %d, %v", n, err)
	}
}

// A record that could not be read is kept, in the same transaction as the good
// records in its message, so that the message can be acknowledged with all of
// it on disk. It is quarantined from the moment it arrives: never claimed, so
// never sent, and counted with the other quarantined events. A resend lands on
// the same row, as a readable record's does.
func TestAnUnreadableRecordIsKeptQuarantined(t *testing.T) {
	s := open(t)
	ctx := context.Background()

	good := []protocol.Record{{"c": "0000041", "t": "13:11:30.904"}}
	_, err := protocol.ParseRecord("c=0000042|garbage")
	bad := []protocol.Unreadable{{Raw: "c=0000042|garbage", Err: err}}

	n, err := s.Append(ctx, "10KM", protocol.FuncPassing, good, bad)
	if err != nil {
		t.Fatalf("Append: %v", err)
	}
	if n != 2 {
		t.Errorf("Append reported %d new, want 2: the good record and the unreadable one", n)
	}
	if got := count(t, s); got != 2 {
		t.Errorf("stored %d rows, want 2", got)
	}
	if got := quarantined(t, s); got != 1 {
		t.Errorf("quarantined %d, want the unreadable record", got)
	}

	claimed, err := s.Claim(ctx, 10)
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	if len(claimed) != 1 || claimed[0].ID != EventID("10KM", protocol.FuncPassing, good[0]) {
		t.Errorf("claimed %v, want only the good record: the unreadable one must never be sent", claimed)
	}

	q, err := s.Quarantines(ctx, 10)
	if err != nil {
		t.Fatalf("Quarantines: %v", err)
	}
	if len(q) != 1 {
		t.Fatalf("listed %d quarantined events, want 1", len(q))
	}
	if q[0].Record != "c=0000042|garbage" {
		t.Errorf("kept %q, want the record exactly as it arrived", q[0].Record)
	}
	if !strings.HasPrefix(q[0].Reason, "unreadable when received: ") || !strings.Contains(q[0].Reason, "not key=value") {
		t.Errorf("reason %q does not say it was unreadable, and why", q[0].Reason)
	}

	// The sender resends the same message, unchanged.
	if n, err := s.Append(ctx, "10KM", protocol.FuncPassing, good, bad); err != nil || n != 0 {
		t.Errorf("the resend reported %d new and %v, want 0 and nil", n, err)
	}
	if got := count(t, s); got != 2 {
		t.Errorf("stored %d rows after the resend, want still 2", got)
	}
}

// An unreadable record's identity must never be a readable record's, or one
// would be dropped as a duplicate of the other. "c=1" is both: readable as
// {c: 1}, and the raw text a sink could be handed as unreadable.
func TestAnUnreadableIdentityIsNeverAReadableOne(t *testing.T) {
	raw := UnreadableID("10KM", protocol.FuncPassing, "c=1")
	if raw == EventID("10KM", protocol.FuncPassing, protocol.Record{"c": "1"}) {
		t.Errorf("UnreadableID and EventID agree for c=1")
	}
	if raw != UnreadableID("10KM", protocol.FuncPassing, "c=1") {
		t.Errorf("UnreadableID is not stable")
	}
	if raw == UnreadableID("5KM", protocol.FuncPassing, "c=1") {
		t.Errorf("the same text at two locations shares an identity")
	}
}
