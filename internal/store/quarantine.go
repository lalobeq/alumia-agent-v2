package store

import (
	"context"
	"fmt"
	"time"
	"unicode/utf8"
)

// maxReason bounds what gets written to the reason column.
//
// The reason arrives from the far end of an HTTP request, and a server having a
// bad day answers with a stack trace or a proxy's error page rather than a
// sentence. Storing that unbounded puts a megabyte of someone else's HTML in
// the outbox once per poisoned event, on a machine chosen for being available
// rather than for having disk.
const maxReason = 512

// Quarantined is one event that can never be delivered, with why.
type Quarantined struct {
	Event
	At     time.Time
	Reason string
}

// AND delivered_at IS NULL AND quarantined_at IS NULL so this cannot rewrite
// history: quarantining something already delivered would invent a failure that
// did not happen, and quarantining twice would overwrite the first reason —
// which is the one that explains it, the second being whatever happened after.
const quarantineEvent = `
UPDATE events SET quarantined_at = ?, quarantine_reason = ?
WHERE id = ? AND delivered_at IS NULL AND quarantined_at IS NULL`

const releaseEvent = `
UPDATE events SET quarantined_at = NULL, quarantine_reason = NULL
WHERE id = ? AND quarantined_at IS NOT NULL`

// Ties in quarantined_at are broken by rowid, newest first like the rest, for
// the reason Claim breaks its ties that way: every unreadable record in a
// message is set aside in the same millisecond. Broken by id, a hash, a message
// was listed shuffled. Found by the verifier on 21 Nov 2026.
const selectQuarantined = `
SELECT id, location, function, record, received_at, quarantined_at, quarantine_reason
FROM events
WHERE quarantined_at IS NOT NULL
ORDER BY quarantined_at DESC, rowid DESC
LIMIT ?`

// Quarantine takes an event out of the queue without taking it out of the
// database.
//
// This is the alternative to the two things that look easier. Dropping it loses
// a passing silently, which is the failure this whole program is built against.
// Marking it delivered is worse: it becomes indistinguishable from a passing
// the server actually has, so nobody can ever find it again, and the count of
// what is owed comes out right while being wrong.
//
// A quarantined event is none of those. It is on disk, it is countable, it is
// listed by Quarantines, and Release puts it back in the queue. Prune does not
// touch it — the clause there is quarantined_at IS NULL, and MarkDelivered
// will not give it a delivery time either — so it outlives retention, which is
// correct: the event nobody could deliver is the one worth keeping.
//
// What it costs is that nothing sends it. Quarantine is a decision to stop
// blocking the race at the price of that one record, and it is only defensible
// because it is loud and reversible. If it ever becomes quiet it is a delete.
func (s *Store) Quarantine(ctx context.Context, id, reason string) error {
	if id == "" {
		return fmt.Errorf("store: quarantining without an id")
	}
	res, err := s.db.ExecContext(ctx, quarantineEvent,
		time.Now().UnixMilli(), truncate(reason, maxReason), id)
	if err != nil {
		return fmt.Errorf("store: quarantining %s: %w", id, err)
	}

	// Zero rows is not a no-op worth ignoring. Either the id is not in the
	// outbox or it was already delivered or already quarantined, and every one
	// of those means the caller believes something about this event that is not
	// true. Silence would let the drain loop think it had cleared a blockage it
	// had not, and go round again on the same one.
	n, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("store: quarantining %s: %w", id, err)
	}
	if n == 0 {
		return fmt.Errorf("store: %s is not an undelivered, unquarantined event", id)
	}
	return nil
}

// Release puts a quarantined event back in the queue, for when the reason it
// was quarantined has been fixed at the other end.
//
// Nothing calls this yet. The status page shipped without a way to release
// anything, so today the route is a SQL client. It exists because "reversible" is half of what makes Quarantine
// something other than a delete, and a reversal that has never been written is
// not one.
func (s *Store) Release(ctx context.Context, id string) error {
	res, err := s.db.ExecContext(ctx, releaseEvent, id)
	if err != nil {
		return fmt.Errorf("store: releasing %s: %w", id, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("store: releasing %s: %w", id, err)
	}
	if n == 0 {
		return fmt.Errorf("store: %s is not quarantined", id)
	}
	return nil
}

// Quarantines lists what is stuck, newest first, for a human to look at.
func (s *Store) Quarantines(ctx context.Context, limit int) ([]Quarantined, error) {
	if limit <= 0 {
		return nil, nil
	}
	rows, err := s.db.QueryContext(ctx, selectQuarantined, limit)
	if err != nil {
		return nil, fmt.Errorf("store: listing quarantined events: %w", err)
	}
	defer rows.Close()

	var out []Quarantined
	for rows.Next() {
		var q Quarantined
		var received, at int64
		if err := rows.Scan(&q.ID, &q.Location, &q.Function, &q.Record,
			&received, &at, &q.Reason); err != nil {
			return nil, fmt.Errorf("store: reading a quarantined event: %w", err)
		}
		q.Received = time.UnixMilli(received)
		q.At = time.UnixMilli(at)
		out = append(out, q)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store: listing quarantined events: %w", err)
	}
	return out, nil
}

// Quarantined is how many events are stuck. A number that is not zero is the
// thing an operator needs to see; everything else about this feature is
// machinery for making it accurate.
func (s *Store) Quarantined(ctx context.Context) (int, error) {
	var n int
	err := s.db.QueryRowContext(ctx,
		`SELECT count(*) FROM events WHERE quarantined_at IS NOT NULL`).Scan(&n)
	if err != nil {
		return 0, fmt.Errorf("store: counting quarantined events: %w", err)
	}
	return n, nil
}

// truncate cuts to at most max bytes without splitting a rune. A reason is
// written to a log line and read by a person, and half a character at the end
// of it is a corruption they will spend time on.
func truncate(s string, max int) string {
	if len(s) <= max {
		return s
	}
	for max > 0 && !utf8.RuneStart(s[max]) {
		max--
	}
	return s[:max] + "…"
}
