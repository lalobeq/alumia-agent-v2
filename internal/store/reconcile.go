package store

import (
	"context"
	"fmt"
	"time"
)

// IDsSince lists what the agent took responsibility for in a window, oldest
// first.
//
// Quarantined events are excluded, because the agent has decided those will
// never be sent: the server not having one is correct, and reporting it as a
// discrepancy would train whoever reads the report to ignore it.
//
// The window exists because retention makes "everything" meaningless. Delivered
// events are pruned after store.retention_days, so an outbox asked about a
// month ago will honestly report almost nothing and the server will still have
// it all. Comparing sets only says something inside the window both sides still
// remember.
//
// Ties in received_at are broken by rowid, the order rows were stored in, for
// the same reason as in Claim: every record in a message shares a received_at,
// and on Windows so do messages within one 15.6 ms clock step. Broken by id, a
// hash, a report listed them shuffled.
const selectIDsSince = `
SELECT id FROM events
WHERE received_at >= ? AND quarantined_at IS NULL
ORDER BY received_at, rowid`

func (s *Store) IDsSince(ctx context.Context, since time.Time) ([]string, error) {
	rows, err := s.db.QueryContext(ctx, selectIDsSince, since.UnixMilli())
	if err != nil {
		return nil, fmt.Errorf("store: listing identities: %w", err)
	}
	defer rows.Close()

	var out []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("store: reading an identity: %w", err)
		}
		out = append(out, id)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store: listing identities: %w", err)
	}
	return out, nil
}

// Two clauses, and both are load-bearing.
//
// quarantined_at IS NULL so that requeueing cannot quietly undo a quarantine.
// Releasing one is a decision of its own and has its own call.
//
// delivered_at IS NOT NULL so that the count means something. SQLite reports a
// matched row as affected whether or not the value changed, so without it an
// event that was already queued counted as requeued — and the number handed
// back to an operator would have been the number of ids asked about rather than
// the number of deliveries reversed. The tests caught that, which is the second
// time on this page that a claim in a comment was wider than the code.
const requeueEvent = `
UPDATE events SET delivered_at = NULL
WHERE id = ? AND delivered_at IS NOT NULL AND quarantined_at IS NULL`

// Requeue marks events as never delivered, so the drain sends them again.
//
// It is the only operation here that reverses a delivery, and it exists because
// reconciliation would otherwise be able to find a problem and not fix it. It
// destroys nothing: the row, its content and its identity are untouched, and
// the far end absorbs a repeat because every event is named by what it says.
//
// The count it returns is rows actually changed, which is not always the number
// asked for — an id that is already queued, or quarantined, or absent, changes
// nothing. That difference is worth reporting rather than hiding, because it
// means the caller believed something about the outbox that is not true.
func (s *Store) Requeue(ctx context.Context, ids []string) (int, error) {
	if len(ids) == 0 {
		return 0, nil
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, fmt.Errorf("store: beginning requeue: %w", err)
	}
	defer tx.Rollback()

	stmt, err := tx.PrepareContext(ctx, requeueEvent)
	if err != nil {
		return 0, fmt.Errorf("store: preparing requeue: %w", err)
	}
	defer stmt.Close()

	changed := 0
	for i, id := range ids {
		res, err := stmt.ExecContext(ctx, id)
		if err != nil {
			return 0, fmt.Errorf("store: requeueing %d of %d: %w", i+1, len(ids), err)
		}
		n, err := res.RowsAffected()
		if err != nil {
			return 0, fmt.Errorf("store: requeueing %d of %d: %w", i+1, len(ids), err)
		}
		changed += int(n)
	}

	if err := tx.Commit(); err != nil {
		return 0, fmt.Errorf("store: committing requeue of %d events: %w", len(ids), err)
	}
	return changed, nil
}
