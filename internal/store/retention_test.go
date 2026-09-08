package store

import (
	"context"
	"testing"
	"time"
)

// deliveredAt backdates an event's delivery so retention can be exercised
// without waiting days for it.
func deliveredAt(t *testing.T, s *Store, id string, when time.Time) {
	t.Helper()
	res, err := s.db.ExecContext(context.Background(),
		`UPDATE events SET delivered_at = ? WHERE id = ?`, when.UnixMilli(), id)
	if err != nil {
		t.Fatalf("backdating delivery: %v", err)
	}
	if n, _ := res.RowsAffected(); n != 1 {
		t.Fatalf("backdating delivery touched %d rows, want 1", n)
	}
}

func TestPruneRemovesOldDeliveredEvents(t *testing.T) {
	s := open(t)
	ctx := context.Background()
	ids := appendN(t, s, 3)

	deliveredAt(t, s, ids[0], time.Now().Add(-30*24*time.Hour))
	deliveredAt(t, s, ids[1], time.Now().Add(-20*24*time.Hour))
	deliveredAt(t, s, ids[2], time.Now().Add(-time.Hour))

	n, err := s.Prune(ctx, 14*24*time.Hour)
	if err != nil {
		t.Fatalf("Prune: %v", err)
	}
	if n != 2 {
		t.Errorf("pruned %d events, want 2", n)
	}
	if got := count(t, s); got != 1 {
		t.Errorf("%d events remain, want 1", got)
	}
}

// The safety property, and the reason this is not simply "delete old rows". An
// event that has not reached the server is the only copy of that passing there
// is, and no age makes it prunable — least of all a week of bad internet at the
// venue, which is exactly how it comes to be old and undelivered.
func TestPruneNeverTouchesUndeliveredEvents(t *testing.T) {
	s := open(t)
	ctx := context.Background()
	ids := appendN(t, s, 3)

	// Ancient, and never delivered.
	_, err := s.db.ExecContext(ctx,
		`UPDATE events SET received_at = ?`,
		time.Now().Add(-365*24*time.Hour).UnixMilli())
	if err != nil {
		t.Fatalf("backdating arrival: %v", err)
	}
	// One of them did get delivered, a year ago.
	deliveredAt(t, s, ids[0], time.Now().Add(-365*24*time.Hour))

	n, err := s.Prune(ctx, time.Hour)
	if err != nil {
		t.Fatalf("Prune: %v", err)
	}
	if n != 1 {
		t.Errorf("pruned %d events, want only the delivered one", n)
	}
	if got := pending(t, s); got != 2 {
		t.Errorf("%d events still owed to the server, want 2 — undelivered events "+
			"must survive any retention", got)
	}
}

// Delivery is the clock, not arrival. An agent offline for a month reconnects
// and uploads everything; pruning on arrival would erase all of it immediately,
// which is precisely when somebody wants to look at what happened.
func TestPruneMeasuresFromDeliveryNotArrival(t *testing.T) {
	s := open(t)
	ctx := context.Background()
	ids := appendN(t, s, 1)

	// Arrived a month ago, delivered a moment ago.
	if _, err := s.db.ExecContext(ctx, `UPDATE events SET received_at = ?`,
		time.Now().Add(-30*24*time.Hour).UnixMilli()); err != nil {
		t.Fatalf("backdating arrival: %v", err)
	}
	if err := s.MarkDelivered(ctx, ids); err != nil {
		t.Fatalf("MarkDelivered: %v", err)
	}

	n, err := s.Prune(ctx, 14*24*time.Hour)
	if err != nil {
		t.Fatalf("Prune: %v", err)
	}
	if n != 0 {
		t.Errorf("pruned %d events, want 0 — it was delivered a moment ago", n)
	}
	if got := count(t, s); got != 1 {
		t.Errorf("%d events remain, want 1", got)
	}
}

// This is the one operation here that destroys data, so a value that almost
// certainly came from an uninitialised field is refused rather than obeyed.
func TestPruneRefusesANonPositiveRetention(t *testing.T) {
	s := open(t)
	ctx := context.Background()
	ids := appendN(t, s, 2)
	if err := s.MarkDelivered(ctx, ids); err != nil {
		t.Fatalf("MarkDelivered: %v", err)
	}

	for _, d := range []time.Duration{0, -time.Hour} {
		if n, err := s.Prune(ctx, d); err == nil {
			t.Errorf("Prune(%s) deleted %d events instead of refusing", d, n)
		}
	}
	if got := count(t, s); got != 2 {
		t.Errorf("%d events remain, want both still there", got)
	}
}

func TestPruneOnAnEmptyStore(t *testing.T) {
	s := open(t)
	n, err := s.Prune(context.Background(), time.Hour)
	if err != nil {
		t.Fatalf("Prune: %v", err)
	}
	if n != 0 {
		t.Errorf("pruned %d events from nothing", n)
	}
}

func TestPruneFailsOnAClosedStore(t *testing.T) {
	s := open(t)
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, err := s.Prune(context.Background(), time.Hour); err == nil {
		t.Error("Prune on a closed store returned nil")
	}
}
