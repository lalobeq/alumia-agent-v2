package store

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/lalobeq/alumia-agent-v2/internal/protocol"
)

// appendN stores n events, each in its own batch, as fast as it can.
//
// There is deliberately no pause between them. It used to sleep 1 ms so that
// every event had its own received_at, which is true on macOS and not on
// Windows, whose clock moves in 15.6 ms steps. Without the pause the events
// usually share a received_at here too, so the tests see the ties a Windows
// machine sees, and anything that orders by time alone shows up on this one.
func appendN(t *testing.T, s *Store, n int) []string {
	t.Helper()
	ctx := context.Background()
	ids := make([]string, 0, n)
	for i := range n {
		rec := protocol.Record{"c": fmt.Sprintf("%07d", i), "t": "13:11:30.904"}
		if _, err := s.Append(ctx, "10KM", protocol.FuncPassing, []protocol.Record{rec}, nil); err != nil {
			t.Fatalf("Append %d: %v", i, err)
		}
		ids = append(ids, EventID("10KM", protocol.FuncPassing, rec))
	}
	return ids
}

func pending(t *testing.T, s *Store) int {
	t.Helper()
	n, err := s.Pending(context.Background())
	if err != nil {
		t.Fatalf("Pending: %v", err)
	}
	return n
}

func TestClaimReturnsOldestFirst(t *testing.T) {
	s := open(t)
	want := appendN(t, s, 5)

	got, err := s.Claim(context.Background(), 10)
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	if len(got) != 5 {
		t.Fatalf("claimed %d events, want 5", len(got))
	}
	for i, e := range got {
		if e.ID != want[i] {
			t.Errorf("position %d is %s, want %s — a backlog must drain in order",
				i, e.ID[:8], want[i][:8])
		}
	}

	first := got[0]
	if first.Location != "10KM" || first.Function != protocol.FuncPassing {
		t.Errorf("got %q/%q, want 10KM/%s", first.Location, first.Function, protocol.FuncPassing)
	}
	if first.Received.IsZero() {
		t.Error("Received was not set")
	}
	if _, err := protocol.ParseRecord(first.Record); err != nil {
		t.Errorf("the claimed record does not parse: %v", err)
	}
}

// Events that share a received_at must come out in the order they were stored.
// Append stamps a whole message once, so every record in a message shares one,
// on every system. On Windows the clock moves in 15.6 ms steps, so separate
// messages arriving within one step share one too. The second case gives them
// the same time directly, so it runs the same on any machine.
//
// The tie used to be broken by id, a hash of the content: a fixed order, and a
// meaningless one. Ten records in hash order match the order sent about once in
// 3.6 million.
func TestClaimKeepsTheOrderEventsWereStoredIn(t *testing.T) {
	ctx := context.Background()
	recs := make([]protocol.Record, 10)
	want := make([]string, len(recs))
	for i := range recs {
		recs[i] = protocol.Record{"c": fmt.Sprintf("%07d", i), "t": "13:11:30.904"}
		want[i] = EventID("10KM", protocol.FuncPassing, recs[i])
	}

	t.Run("one message", func(t *testing.T) {
		s := open(t)
		if _, err := s.Append(ctx, "10KM", protocol.FuncPassing, recs, nil); err != nil {
			t.Fatalf("Append: %v", err)
		}
		claimedInOrder(t, s, want)
	})

	t.Run("separate messages within one clock step", func(t *testing.T) {
		s := open(t)
		for i, r := range recs {
			if _, err := s.Append(ctx, "10KM", protocol.FuncPassing, []protocol.Record{r}, nil); err != nil {
				t.Fatalf("Append %d: %v", i, err)
			}
		}
		if _, err := s.db.ExecContext(ctx, `UPDATE events SET received_at = 1000`); err != nil {
			t.Fatalf("giving every event the same received_at: %v", err)
		}
		claimedInOrder(t, s, want)
	})
}

// Claim runs on every drain, so it must read the partial index in order and
// stop at the limit. Either way of getting this wrong still returns the right
// rows, only slower every day the outbox grows, so only the plan shows it:
//
//   - a WHERE that no longer matches the index's makes SQLite scan the table;
//   - an ORDER BY the index does not hold adds a sort. ORDER BY received_at, id
//     sorts every tie, and ORDER BY rowid walks the whole table, delivered rows
//     included.
func TestClaimReadsTheIndexWithoutSorting(t *testing.T) {
	s := open(t)
	rows, err := s.db.Query("EXPLAIN QUERY PLAN "+selectUndelivered, 1)
	if err != nil {
		t.Fatalf("EXPLAIN QUERY PLAN: %v", err)
	}
	defer rows.Close()

	var steps []string
	for rows.Next() {
		var id, parent, unused int
		var detail string
		if err := rows.Scan(&id, &parent, &unused, &detail); err != nil {
			t.Fatalf("reading the plan: %v", err)
		}
		steps = append(steps, detail)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("reading the plan: %v", err)
	}

	want := "SCAN events USING INDEX events_undelivered"
	if len(steps) != 1 || steps[0] != want {
		t.Errorf("Claim's plan is %q, want only %q", steps, want)
	}
}

// claimedInOrder claims everything and fails the test unless the ids come out
// as want. On failure it prints the order as positions in want, which reads
// more easily than ten hashes.
func claimedInOrder(t *testing.T, s *Store, want []string) {
	t.Helper()
	got, err := s.Claim(context.Background(), len(want)+1)
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	position := make(map[string]int, len(want))
	for i, id := range want {
		position[id] = i
	}
	order := make([]int, len(got))
	inOrder := len(got) == len(want)
	for i, e := range got {
		order[i] = position[e.ID]
		if order[i] != i {
			inOrder = false
		}
	}
	if !inOrder {
		t.Errorf("claimed in the order %v, want 0 to %d in turn", order, len(want)-1)
	}
}

func TestClaimRespectsTheLimit(t *testing.T) {
	s := open(t)
	appendN(t, s, 5)

	got, err := s.Claim(context.Background(), 2)
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	if len(got) != 2 {
		t.Errorf("claimed %d events, want 2", len(got))
	}

	none, err := s.Claim(context.Background(), 0)
	if err != nil {
		t.Fatalf("Claim(0): %v", err)
	}
	if len(none) != 0 {
		t.Errorf("Claim(0) returned %d events", len(none))
	}
}

func TestMarkDeliveredRemovesFromTheQueue(t *testing.T) {
	s := open(t)
	ctx := context.Background()
	ids := appendN(t, s, 5)

	if got := pending(t, s); got != 5 {
		t.Fatalf("pending = %d, want 5", got)
	}
	if err := s.MarkDelivered(ctx, ids[:3]); err != nil {
		t.Fatalf("MarkDelivered: %v", err)
	}
	if got := pending(t, s); got != 2 {
		t.Errorf("pending = %d after delivering 3 of 5, want 2", got)
	}

	got, err := s.Claim(ctx, 10)
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("claimed %d, want the 2 undelivered", len(got))
	}
	for _, e := range got {
		if e.ID == ids[0] || e.ID == ids[1] || e.ID == ids[2] {
			t.Errorf("claimed %s, which was already delivered", e.ID[:8])
		}
	}

	// Nothing was ever stored twice, delivered or not.
	if got := count(t, s); got != 5 {
		t.Errorf("total rows = %d, want 5", got)
	}
}

// The heart of this part. Requeueing is not an operation: an event that was
// never marked is still undelivered, so the next claim returns it. A crash
// between claiming and delivering therefore costs a repeated upload rather than
// a row stuck in flight for ever.
func TestUnmarkedEventsComeBack(t *testing.T) {
	s := open(t)
	ctx := context.Background()
	appendN(t, s, 4)

	first, err := s.Claim(ctx, 4)
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	if len(first) != 4 {
		t.Fatalf("claimed %d, want 4", len(first))
	}

	// The upload placed two of them and then the process died.
	if err := s.MarkDelivered(ctx, []string{first[0].ID, first[1].ID}); err != nil {
		t.Fatalf("MarkDelivered: %v", err)
	}

	second, err := s.Claim(ctx, 4)
	if err != nil {
		t.Fatalf("second Claim: %v", err)
	}
	if len(second) != 2 {
		t.Fatalf("claimed %d after a partial delivery, want the 2 that were not placed", len(second))
	}
	if second[0].ID != first[2].ID || second[1].ID != first[3].ID {
		t.Error("the events that came back are not the ones left undelivered")
	}
}

// Delivered means the first time it was placed. Marking again must not move the
// timestamp, or a repeat upload would rewrite history.
func TestMarkDeliveredIsIdempotent(t *testing.T) {
	s := open(t)
	ctx := context.Background()
	ids := appendN(t, s, 1)

	if err := s.MarkDelivered(ctx, ids); err != nil {
		t.Fatalf("MarkDelivered: %v", err)
	}

	// Move the first delivery an hour back, rather than sleeping until the
	// clock moves. If the repeat overwrote it, the two values would then differ
	// on any clock; after a sleep of a few milliseconds, on Windows's 15.6 ms
	// clock they would often be equal anyway, and the test would prove nothing.
	deliveredAt(t, s, ids[0], time.Now().Add(-time.Hour))
	var firstAt int64
	if err := s.db.QueryRowContext(ctx,
		`SELECT delivered_at FROM events WHERE id = ?`, ids[0]).Scan(&firstAt); err != nil {
		t.Fatalf("reading delivered_at: %v", err)
	}

	if err := s.MarkDelivered(ctx, ids); err != nil {
		t.Fatalf("second MarkDelivered: %v", err)
	}

	var secondAt int64
	if err := s.db.QueryRowContext(ctx,
		`SELECT delivered_at FROM events WHERE id = ?`, ids[0]).Scan(&secondAt); err != nil {
		t.Fatalf("reading delivered_at again: %v", err)
	}
	if secondAt != firstAt {
		t.Errorf("delivered_at moved from %d to %d on a repeat", firstAt, secondAt)
	}
	if got := pending(t, s); got != 0 {
		t.Errorf("pending = %d, want 0", got)
	}
}

// SQLite caps host parameters at 999 by default, so an IN clause would fail
// exactly when the agent is furthest behind and the batch is biggest.
func TestMarkDeliveredHandlesMoreThanTheParameterLimit(t *testing.T) {
	s := open(t)
	ctx := context.Background()

	const n = 1500
	recs := make([]protocol.Record, 0, n)
	ids := make([]string, 0, n)
	for i := range n {
		r := protocol.Record{"c": fmt.Sprintf("%07d", i)}
		recs = append(recs, r)
		ids = append(ids, EventID("10KM", protocol.FuncPassing, r))
	}
	if _, err := s.Append(ctx, "10KM", protocol.FuncPassing, recs, nil); err != nil {
		t.Fatalf("Append: %v", err)
	}
	if err := s.MarkDelivered(ctx, ids); err != nil {
		t.Fatalf("MarkDelivered with %d ids: %v", n, err)
	}
	if got := pending(t, s); got != 0 {
		t.Errorf("pending = %d after delivering all %d", got, n)
	}
}

func TestClaimAndMarkOnAnEmptyStore(t *testing.T) {
	s := open(t)
	ctx := context.Background()

	got, err := s.Claim(ctx, 10)
	if err != nil {
		t.Fatalf("Claim on an empty store: %v", err)
	}
	if len(got) != 0 {
		t.Errorf("claimed %d events from nothing", len(got))
	}
	if err := s.MarkDelivered(ctx, nil); err != nil {
		t.Errorf("MarkDelivered with no ids: %v", err)
	}
}

func TestDeliveryFailsOnAClosedStore(t *testing.T) {
	s := open(t)
	appendN(t, s, 1)
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	ctx := context.Background()
	if _, err := s.Claim(ctx, 10); err == nil {
		t.Error("Claim on a closed store returned nil")
	}
	if err := s.MarkDelivered(ctx, []string{"x"}); err == nil {
		t.Error("MarkDelivered on a closed store returned nil")
	}
	if _, err := s.Pending(ctx); err == nil {
		t.Error("Pending on a closed store returned nil")
	}
}
