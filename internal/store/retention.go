package store

import (
	"context"
	"fmt"
	"time"
)

// The clause that matters here is "delivered_at IS NOT NULL". It is not a
// filter, it is the safety property: an event that has not reached the server
// is the only copy of a passing that exists, and no age makes it prunable.
// Deleting by age alone would throw away exactly the events that matter most —
// the ones stranded by a week of bad internet at the venue.
//
// The clock is delivery, not arrival. Pruning on received_at would erase a
// backlog the moment it uploaded: an agent offline for twenty days reconnects,
// sends everything, and it all disappears at once — which is precisely when
// somebody wants to look at what happened. Measuring from delivery keeps it for
// the full retention after it was placed.
//
// "quarantined_at IS NULL" is the same kind of clause. A quarantined event is
// the one somebody will want to look at long after the race, so no age makes
// it prunable either. MarkDelivered already refuses to give a quarantined event
// a delivery time, but this is the statement that destroys data, so it does not
// rely on that: whatever state a row reaches, this refuses it by itself.
const deleteDelivered = `
DELETE FROM events
WHERE delivered_at IS NOT NULL AND delivered_at < ? AND quarantined_at IS NULL`

// Prune deletes events that were delivered longer ago than keepFor, and returns
// how many went. Undelivered events are never touched.
//
// keepFor must be positive. A zero or negative value would mean deleting every
// delivered event immediately, and since this is the one operation here that
// destroys data, a value that almost certainly came from an uninitialised field
// is refused rather than obeyed.
func (s *Store) Prune(ctx context.Context, keepFor time.Duration) (int, error) {
	if keepFor <= 0 {
		return 0, fmt.Errorf("store: retention of %s would delete every delivered event", keepFor)
	}

	cutoff := time.Now().Add(-keepFor).UnixMilli()
	res, err := s.db.ExecContext(ctx, deleteDelivered, cutoff)
	if err != nil {
		return 0, fmt.Errorf("store: pruning: %w", err)
	}

	n, err := res.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("store: counting what was pruned: %w", err)
	}
	return int(n), nil
}
