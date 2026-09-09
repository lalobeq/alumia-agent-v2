package store

import (
	"context"
	"testing"
	"time"
)

func TestIDsSinceCoversTheWindowAndNothingElse(t *testing.T) {
	s := open(t)
	ctx := context.Background()
	ids := appendN(t, s, 5)

	all, err := s.IDsSince(ctx, time.Time{})
	if err != nil {
		t.Fatalf("IDsSince: %v", err)
	}
	if len(all) != 5 {
		t.Fatalf("listed %d identities, want 5", len(all))
	}
	// Oldest first, so a report reads in the order the passings arrived.
	for i, id := range all {
		if id != ids[i] {
			t.Errorf("position %d is %q, want %q", i, id, ids[i])
		}
	}

	// A window that starts after everything sees nothing.
	later, err := s.IDsSince(ctx, time.Now().Add(time.Hour))
	if err != nil {
		t.Fatalf("IDsSince: %v", err)
	}
	if len(later) != 0 {
		t.Errorf("a window starting an hour from now listed %d identities", len(later))
	}
}

// The agent has decided a quarantined event will never be sent, so the server
// not having it is correct. Reporting it as a discrepancy would train whoever
// reads the report to ignore it.
func TestIDsSinceLeavesOutQuarantinedEvents(t *testing.T) {
	s := open(t)
	ctx := context.Background()
	ids := appendN(t, s, 3)
	if err := s.Quarantine(ctx, ids[1], "400 Bad Request"); err != nil {
		t.Fatalf("Quarantine: %v", err)
	}

	got, err := s.IDsSince(ctx, time.Time{})
	if err != nil {
		t.Fatalf("IDsSince: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("listed %d, want the 2 that are not quarantined", len(got))
	}
	for _, id := range got {
		if id == ids[1] {
			t.Errorf("the quarantined event was listed")
		}
	}
}

// Requeue is the repair. It reverses a delivery and destroys nothing.
func TestRequeueSendsADeliveredEventAgain(t *testing.T) {
	s := open(t)
	ctx := context.Background()
	ids := appendN(t, s, 3)

	if err := s.MarkDelivered(ctx, ids); err != nil {
		t.Fatalf("MarkDelivered: %v", err)
	}
	if pending(t, s) != 0 {
		t.Fatalf("still pending after delivery")
	}

	n, err := s.Requeue(ctx, ids[:2])
	if err != nil {
		t.Fatalf("Requeue: %v", err)
	}
	if n != 2 {
		t.Errorf("requeued %d, want 2", n)
	}
	if got := pending(t, s); got != 2 {
		t.Errorf("pending %d, want 2", got)
	}

	// And they come back from Claim, which is the whole point.
	claimed, err := s.Claim(ctx, 10)
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	if len(claimed) != 2 {
		t.Errorf("claimed %d, want the 2 requeued", len(claimed))
	}
	if n, _ := s.Count(ctx); n != 3 {
		t.Errorf("%d events on disk; requeueing must not remove anything", n)
	}
}

// Requeueing must not quietly undo a quarantine. Releasing one is a decision of
// its own, and it has its own call.
func TestRequeueLeavesQuarantinedEventsAlone(t *testing.T) {
	s := open(t)
	ctx := context.Background()
	ids := appendN(t, s, 2)
	if err := s.Quarantine(ctx, ids[0], "why"); err != nil {
		t.Fatalf("Quarantine: %v", err)
	}

	n, err := s.Requeue(ctx, ids)
	if err != nil {
		t.Fatalf("Requeue: %v", err)
	}
	if n != 0 {
		t.Errorf("requeued %d; the quarantined one was already queued, the other is too", n)
	}
	if q, _ := s.Quarantined(ctx); q != 1 {
		t.Errorf("quarantined %d after a requeue, want 1", q)
	}
}

// The count is rows actually changed, which is worth reporting rather than
// hiding: a caller asking for something that changes nothing believes something
// about the outbox that is not true.
func TestRequeueCountsWhatItActuallyChanged(t *testing.T) {
	s := open(t)
	ctx := context.Background()
	ids := appendN(t, s, 2)
	if err := s.MarkDelivered(ctx, ids[:1]); err != nil {
		t.Fatalf("MarkDelivered: %v", err)
	}

	// One delivered, one already queued, one that is not there at all.
	n, err := s.Requeue(ctx, append(ids, "no-such-event"))
	if err != nil {
		t.Fatalf("Requeue: %v", err)
	}
	if n != 1 {
		t.Errorf("changed %d rows, want the 1 that was delivered", n)
	}

	if n, err := s.Requeue(ctx, nil); err != nil || n != 0 {
		t.Errorf("Requeue(nil) = %d, %v", n, err)
	}
}

func TestReconcileCallsFailOnAClosedStore(t *testing.T) {
	s := open(t)
	ids := appendN(t, s, 1)
	s.Close()

	ctx := context.Background()
	if _, err := s.IDsSince(ctx, time.Time{}); err == nil {
		t.Errorf("IDsSince on a closed store returned nil")
	}
	if _, err := s.Requeue(ctx, ids); err == nil {
		t.Errorf("Requeue on a closed store returned nil")
	}
}
