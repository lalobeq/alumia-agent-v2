package store

import (
	"context"
	"fmt"
	"time"
)

// Event is one stored record on its way out.
type Event struct {
	ID       string
	Location string
	Function string
	Record   string // canonical key=value pairs; protocol.ParseRecord reads it
	Received time.Time
}

// Oldest first, so a backlog drains in the order it arrived rather than being
// stranded behind a steady stream of new passings. received_at is shared by
// every record in one message, so id breaks the tie and makes the order total.
//
// The quarantine clause is what makes quarantine work at all, and it has to
// match the partial index in migration 2 exactly. If they disagree the query
// stops using the index and starts scanning the whole table on every drain —
// still correct, quietly slower every day the outbox grows, and nothing fails.
const selectUndelivered = `
SELECT id, location, function, record, received_at
FROM events
WHERE delivered_at IS NULL AND quarantined_at IS NULL
ORDER BY received_at, id
LIMIT ?`

// AND delivered_at IS NULL so that marking something twice does not move the
// timestamp. Delivered means the first time it was placed, not the last time
// somebody said so.
//
// AND quarantined_at IS NULL so that a quarantined event cannot become a
// delivered one. The two are opposite facts, and the schema keeps them in two
// columns, so nothing but these clauses stops a row having both — and Prune
// deleting it. A quarantined id in the list is skipped quietly, as an id
// already delivered is: an error would make the caller treat the whole list as
// not marked, and send the whole batch again for one event. Release is the way
// back into the queue, and from there to delivered.
const markDelivered = `
UPDATE events SET delivered_at = ?
WHERE id = ? AND delivered_at IS NULL AND quarantined_at IS NULL`

// Claim returns up to limit events that have not been delivered.
//
// It is a read, and takes nothing. There is deliberately no in-flight state:
// a claim that has to be released is a row that can get stuck. If claiming
// marked rows and the process died before delivering or releasing them, those
// rows would be invisible to the next run — a passing that never uploads, with
// nothing anywhere reporting it.
//
// Without it, a crash between claiming and delivering costs a repeated upload
// instead. The server has to tolerate that anyway, because delivery is
// at-least-once, and content-derived identity makes the repeat cheap to
// recognise. Losing a passing and re-sending one are not comparable mistakes.
func (s *Store) Claim(ctx context.Context, limit int) ([]Event, error) {
	if limit <= 0 {
		return nil, nil
	}

	rows, err := s.db.QueryContext(ctx, selectUndelivered, limit)
	if err != nil {
		return nil, fmt.Errorf("store: claiming: %w", err)
	}
	defer rows.Close()

	var out []Event
	for rows.Next() {
		var e Event
		var received int64
		if err := rows.Scan(&e.ID, &e.Location, &e.Function, &e.Record, &received); err != nil {
			return nil, fmt.Errorf("store: reading a claimed event: %w", err)
		}
		e.Received = time.UnixMilli(received)
		out = append(out, e)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store: claiming: %w", err)
	}
	return out, nil
}

// MarkDelivered records that these events reached the server.
//
// This is the only write in the delivery path, and it is the whole of it.
// Requeueing what was not delivered is not an operation: a row that was never
// marked is still undelivered, so the next Claim returns it. Anything else
// would need state to undo, and state to undo is state that can be left behind.
//
// One UPDATE per id inside one transaction, rather than an IN clause. SQLite
// caps host parameters — 999 by default — so a large batch would fail exactly
// when the agent is furthest behind and the batch is biggest.
func (s *Store) MarkDelivered(ctx context.Context, ids []string) error {
	if len(ids) == 0 {
		return nil
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("store: beginning delivery: %w", err)
	}
	defer tx.Rollback()

	stmt, err := tx.PrepareContext(ctx, markDelivered)
	if err != nil {
		return fmt.Errorf("store: preparing delivery: %w", err)
	}
	defer stmt.Close()

	now := time.Now().UnixMilli()
	for i, id := range ids {
		if _, err := stmt.ExecContext(ctx, now, id); err != nil {
			return fmt.Errorf("store: marking %d of %d delivered: %w", i+1, len(ids), err)
		}
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("store: committing delivery of %d events: %w", len(ids), err)
	}
	return nil
}

// Pending is how many events are still owed to the server and can still be
// sent. For the status page in Phase 6, and for knowing whether a shutdown
// would strand anything.
//
// Quarantined events are excluded and counted separately, because the two
// numbers mean opposite things: pending will go down on its own, and
// quarantined will not. Folding them together would make a permanent blockage
// look like a queue that is about to clear.
func (s *Store) Pending(ctx context.Context) (int, error) {
	var n int
	err := s.db.QueryRowContext(ctx,
		`SELECT count(*) FROM events WHERE delivered_at IS NULL AND quarantined_at IS NULL`).Scan(&n)
	if err != nil {
		return 0, fmt.Errorf("store: counting undelivered: %w", err)
	}
	return n, nil
}
