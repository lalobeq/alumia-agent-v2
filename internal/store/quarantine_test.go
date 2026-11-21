package store

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/lalobeq/alumia-agent-v2/internal/protocol"
)

func quarantined(t *testing.T, s *Store) int {
	t.Helper()
	n, err := s.Quarantined(context.Background())
	if err != nil {
		t.Fatalf("Quarantined: %v", err)
	}
	return n
}

// The property the whole feature exists for: the poison event leaves the queue
// and the events behind it do not.
func TestQuarantineUnblocksWhatIsBehindIt(t *testing.T) {
	s := open(t)
	ctx := context.Background()
	ids := appendN(t, s, 4)

	if err := s.Quarantine(ctx, ids[0], "400 Bad Request"); err != nil {
		t.Fatalf("Quarantine: %v", err)
	}

	got, err := s.Claim(ctx, 10)
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	if len(got) != 3 {
		t.Fatalf("claimed %d events, want the 3 that were behind the poison one", len(got))
	}
	for _, e := range got {
		if e.ID == ids[0] {
			t.Errorf("the quarantined event came back from Claim")
		}
	}

	if n := pending(t, s); n != 3 {
		t.Errorf("pending %d, want 3", n)
	}
	if n := quarantined(t, s); n != 1 {
		t.Errorf("quarantined %d, want 1", n)
	}
}

// Quarantine is not a delete, and this is the assertion that says so. If it
// ever starts passing with the row gone, the feature has become a silent drop.
func TestAQuarantinedEventIsStillThere(t *testing.T) {
	s := open(t)
	ctx := context.Background()
	ids := appendN(t, s, 1)

	if err := s.Quarantine(ctx, ids[0], "unparseable record"); err != nil {
		t.Fatalf("Quarantine: %v", err)
	}

	list, err := s.Quarantines(ctx, 10)
	if err != nil {
		t.Fatalf("Quarantines: %v", err)
	}
	if len(list) != 1 {
		t.Fatalf("listed %d quarantined events, want 1", len(list))
	}
	q := list[0]
	if q.ID != ids[0] {
		t.Errorf("id %q, want %q", q.ID, ids[0])
	}
	if q.Reason != "unparseable record" {
		t.Errorf("reason %q, want the reason it was given", q.Reason)
	}
	if q.Record == "" || q.Location == "" {
		t.Errorf("the passing itself did not survive: %+v", q)
	}
	if q.At.IsZero() {
		t.Errorf("no quarantine time recorded")
	}
}

// Retention deletes what has been delivered. A quarantined event has not been,
// so no age makes it prunable — it is the one record somebody will want to look
// at, long after the race.
func TestPruneLeavesQuarantinedEvents(t *testing.T) {
	s := open(t)
	ctx := context.Background()
	ids := appendN(t, s, 2)

	if err := s.Quarantine(ctx, ids[0], "400 Bad Request"); err != nil {
		t.Fatalf("Quarantine: %v", err)
	}
	if err := s.MarkDelivered(ctx, ids[1:]); err != nil {
		t.Fatalf("MarkDelivered: %v", err)
	}

	// Delivered two days ago, set directly rather than waited for. A sleep of a
	// few milliseconds is no guarantee the clock has moved: on Windows it moves
	// in 15.6 ms steps, so the delivery could still be "now" and nothing would
	// be old enough to prune.
	deliveredAt(t, s, ids[1], time.Now().Add(-48*time.Hour))

	n, err := s.Prune(ctx, time.Hour)
	if err != nil {
		t.Fatalf("Prune: %v", err)
	}
	if n != 1 {
		t.Errorf("pruned %d, want only the delivered one", n)
	}
	if got := quarantined(t, s); got != 1 {
		t.Errorf("quarantined %d after pruning, want 1", got)
	}
}

// The other half of what makes quarantine something other than a delete.
func TestReleasePutsItBackInTheQueue(t *testing.T) {
	s := open(t)
	ctx := context.Background()
	ids := appendN(t, s, 1)

	if err := s.Quarantine(ctx, ids[0], "400 Bad Request"); err != nil {
		t.Fatalf("Quarantine: %v", err)
	}
	if pending(t, s) != 0 {
		t.Fatalf("still pending while quarantined")
	}

	if err := s.Release(ctx, ids[0]); err != nil {
		t.Fatalf("Release: %v", err)
	}
	if n := pending(t, s); n != 1 {
		t.Errorf("pending %d after release, want 1", n)
	}
	if n := quarantined(t, s); n != 0 {
		t.Errorf("quarantined %d after release, want 0", n)
	}

	got, err := s.Claim(ctx, 10)
	if err != nil || len(got) != 1 || got[0].ID != ids[0] {
		t.Errorf("Claim after release returned %d events (err %v), want the released one", len(got), err)
	}
}

// Each of these means the caller believes something false about the event.
// Reporting zero rows as success would let the drain loop think it had cleared
// a blockage it had not, and go round again on the same one.
func TestQuarantineRefusesWhatItCannotQuarantine(t *testing.T) {
	s := open(t)
	ctx := context.Background()
	ids := appendN(t, s, 2)

	if err := s.Quarantine(ctx, "no-such-event", "why"); err == nil {
		t.Errorf("quarantined an id that is not in the outbox")
	}
	if err := s.Quarantine(ctx, "", "why"); err == nil {
		t.Errorf("quarantined the empty id")
	}

	if err := s.MarkDelivered(ctx, ids[:1]); err != nil {
		t.Fatalf("MarkDelivered: %v", err)
	}
	if err := s.Quarantine(ctx, ids[0], "too late"); err == nil {
		t.Errorf("quarantined an event the server already has")
	}

	if err := s.Quarantine(ctx, ids[1], "the first reason"); err != nil {
		t.Fatalf("Quarantine: %v", err)
	}
	if err := s.Quarantine(ctx, ids[1], "the second reason"); err == nil {
		t.Errorf("quarantined the same event twice")
	}
	list, err := s.Quarantines(ctx, 10)
	if err != nil {
		t.Fatalf("Quarantines: %v", err)
	}
	// The first reason is the one that explains it; the second is whatever
	// happened afterwards.
	if list[0].Reason != "the first reason" {
		t.Errorf("reason %q, want the first one", list[0].Reason)
	}

	if err := s.Release(ctx, ids[0]); err == nil {
		t.Errorf("released an event that was never quarantined")
	}
}

// A server having a bad day answers with a stack trace, not a sentence.
func TestALongReasonIsCutAndCutCleanly(t *testing.T) {
	s := open(t)
	ctx := context.Background()
	ids := appendN(t, s, 1)

	// € is three bytes, and 510+3 lands the cut inside it. A truncation that
	// only counted bytes would store a broken rune.
	reason := strings.Repeat("a", maxReason-2) + "€"
	if len(reason) <= maxReason {
		t.Fatalf("the fixture is not long enough to be cut: %d bytes", len(reason))
	}

	if err := s.Quarantine(ctx, ids[0], reason); err != nil {
		t.Fatalf("Quarantine: %v", err)
	}
	list, err := s.Quarantines(ctx, 10)
	if err != nil {
		t.Fatalf("Quarantines: %v", err)
	}
	got := list[0].Reason
	if len(got) > maxReason+len("…") {
		t.Errorf("stored %d bytes of reason, want at most %d", len(got), maxReason)
	}
	if !utf8.ValidString(got) {
		t.Errorf("stored reason is not valid UTF-8: %q", got)
	}
	if strings.Contains(got, "€") {
		t.Errorf("the cut kept a rune it should have dropped: %q", got[len(got)-8:])
	}
}

func TestQuarantineOnAClosedStore(t *testing.T) {
	s := open(t)
	ids := appendN(t, s, 1)
	s.Close()

	ctx := context.Background()
	if err := s.Quarantine(ctx, ids[0], "why"); err == nil {
		t.Errorf("Quarantine on a closed store returned nil")
	}
	if err := s.Release(ctx, ids[0]); err == nil {
		t.Errorf("Release on a closed store returned nil")
	}
	if _, err := s.Quarantines(ctx, 10); err == nil {
		t.Errorf("Quarantines on a closed store returned nil")
	}
	if _, err := s.Quarantined(ctx); err == nil {
		t.Errorf("Quarantined on a closed store returned nil")
	}
}

func TestQuarantinesRefusesAZeroLimit(t *testing.T) {
	s := open(t)
	got, err := s.Quarantines(context.Background(), 0)
	if err != nil || got != nil {
		t.Errorf("Quarantines(0) = %v, %v; want nil, nil", got, err)
	}
}

// isDelivered reports whether the event has a delivery time.
func isDelivered(t *testing.T, s *Store, id string) bool {
	t.Helper()
	var delivered bool
	err := s.db.QueryRowContext(context.Background(),
		`SELECT delivered_at IS NOT NULL FROM events WHERE id = ?`, id).Scan(&delivered)
	if err != nil {
		t.Fatalf("reading delivered_at of %s: %v", id, err)
	}
	return delivered
}

// Quarantined and delivered are opposite facts: the server can never have the
// event, or it has it. MarkDelivered must not turn the first into the second,
// because Prune would then delete the one record somebody will want to look at.
//
// It must also skip the quarantined id quietly and mark the rest. An error
// would make the uploader treat the whole list as not marked and send the
// whole batch again, for the sake of one event.
func TestMarkDeliveredLeavesAQuarantinedEventQuarantined(t *testing.T) {
	s := open(t)
	ctx := context.Background()
	ids := appendN(t, s, 2)
	if err := s.Quarantine(ctx, ids[0], "400 Bad Request"); err != nil {
		t.Fatalf("Quarantine: %v", err)
	}

	if err := s.MarkDelivered(ctx, ids); err != nil {
		t.Fatalf("MarkDelivered: %v", err)
	}

	if isDelivered(t, s, ids[0]) {
		t.Errorf("the quarantined event was marked delivered")
	}
	if got := quarantined(t, s); got != 1 {
		t.Errorf("quarantined %d after MarkDelivered, want 1", got)
	}
	if !isDelivered(t, s, ids[1]) {
		t.Errorf("the other event in the list was not marked delivered")
	}
}

// Prune is the one operation that destroys data, so it must refuse a
// quarantined event by itself, whatever state the row has reached. No method
// can give a row both timestamps any more, so the test sets them directly.
func TestPruneNeverDeletesAQuarantinedEvent(t *testing.T) {
	s := open(t)
	ctx := context.Background()
	ids := appendN(t, s, 1)
	if err := s.Quarantine(ctx, ids[0], "400 Bad Request"); err != nil {
		t.Fatalf("Quarantine: %v", err)
	}
	deliveredAt(t, s, ids[0], time.Now().Add(-48*time.Hour))

	n, err := s.Prune(ctx, time.Hour)
	if err != nil {
		t.Fatalf("Prune: %v", err)
	}
	if n != 0 {
		t.Errorf("pruned %d, want 0: the event is quarantined", n)
	}
	if got := quarantined(t, s); got != 1 {
		t.Errorf("quarantined %d after pruning, want 1", got)
	}
}

// Newest first, and within one moment the last stored first. Every unreadable
// record of a message is set aside in the same millisecond, and ties were
// broken by id, which is a hash: ten records from one message came out as
// 9 7 1 5 2 8 0 6 3 4. Claim and IDsSince were fixed for the same thing on
// 19 Nov; this list was not. Found by the verifier on 21 Nov 2026.
func TestQuarantinesKeepsAMessageInOrder(t *testing.T) {
	s := open(t)
	ctx := context.Background()
	var bad []protocol.Unreadable
	for i := range 10 {
		bad = append(bad, protocol.Unreadable{Raw: fmt.Sprintf("garbage-%d", i), Err: errors.New("not key=value")})
	}
	if _, err := s.Append(ctx, "10KM", protocol.FuncPassing, nil, bad); err != nil {
		t.Fatalf("Append: %v", err)
	}
	list, err := s.Quarantines(ctx, 20)
	if err != nil {
		t.Fatalf("Quarantines: %v", err)
	}
	var got []string
	for _, q := range list {
		got = append(got, q.Record)
	}
	var want []string
	for i := 9; i >= 0; i-- {
		want = append(want, fmt.Sprintf("garbage-%d", i))
	}
	if strings.Join(got, " ") != strings.Join(want, " ") {
		t.Errorf("Quarantines listed one message as\n  %v\nwant the last stored first:\n  %v", got, want)
	}
}
