package store

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/lalobeq/alumia-agent-v2/internal/protocol"
)

// ON CONFLICT(id) DO NOTHING rather than INSERT OR IGNORE.
//
// A repeat has to be a successful no-op: Timing & Scoring resends anything it
// has not had acknowledged, so the same passing arriving twice is routine
// rather than exceptional. But OR IGNORE would swallow every constraint
// violation, so a NOT NULL that started failing would look exactly like a
// duplicate and disappear. This ignores the one conflict that is expected and
// nothing else.
const insertEvent = `
INSERT INTO events (id, location, function, record, received_at)
VALUES (?, ?, ?, ?, ?)
ON CONFLICT(id) DO NOTHING`

// insertUnreadable stores a record that could not be read, quarantined from
// the moment it arrived: never claimed, never sent, never pruned, and counted
// on the status page with the other quarantined events. Its record column holds
// the raw text, which is the one place that column is not canonical key=value
// pairs. Nothing must put one back in the queue. The uploader quarantines
// anything it cannot parse, but two kinds parse: an empty field, as a record
// with no pairs, and a record with no time, such as the km=5 that a marker
// typed as Split@km=5 leaves, as the pairs it has. A Release of either would
// send the server an event with no time in it. Nothing calls Release today.
const insertUnreadable = `
INSERT INTO events (id, location, function, record, received_at, quarantined_at, quarantine_reason)
VALUES (?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(id) DO NOTHING`

// Append writes a batch of records and returns nil only once every one of them
// is committed.
//
// That is the promise the acknowledgement rests on, and the reason this is one
// transaction rather than a loop of inserts. A Passing carries up to a hundred
// records; storing sixty and reporting success would send an acknowledgement
// for forty passings that are not there, and Timing & Scoring would never send
// them again. Content-derived identity makes a repeat harmless — it does
// nothing at all for a partial success reported as a complete one.
//
// It takes the parts rather than a listener.Batch so that this package does not
// import the listener. The dependency would run the wrong way: sockets are
// built on storage, not the other way about. Both packages know protocol, and
// main writes the adapter between them.
//
// unreadable are the records in the same message that could not be read. They
// are written in the same transaction, quarantined, with their raw text, so
// that the message can be acknowledged with everything it carried on disk.
// Without them the choice was between refusing the whole message for one bad
// record, which the sender then resent unchanged for ever, and acknowledging
// records that were never stored.
//
// The returned count is how many records were new, of both kinds. The rest were already held,
// which is not an error and not a loss: an event is named by its content, so
// the same passing arriving twice is the same row, and "already there" is the
// answer that makes a resend safe.
//
// Counted from RowsAffected inside the transaction rather than by comparing
// Count() before and after. There is one connection goroutine per source and
// they append concurrently, so a before-and-after comparison would attribute
// another connection's inserts to this batch — a number that is wrong only
// under load, which is when it would be read.
func (s *Store) Append(ctx context.Context, location, function string, recs []protocol.Record, unreadable []protocol.Unreadable) (int, error) {
	if len(recs)+len(unreadable) == 0 {
		return 0, nil
	}

	// A stop that has arrived is reported as the stop, before anything is
	// written. One that arrives once the write has begun lets it finish: cut
	// short, it failed with whatever the database library said once the stop
	// had undone it, "transaction has already been committed or rolled back"
	// or "statement is closed", which do not say it was the stop, and the
	// listener and the status page then reported a disk failure, about once
	// in fifty stops during traffic. Found by the verifier on 21 Nov 2026.
	// Finishing costs a stop at most one write: the lock wait, up to
	// busy_timeout, and one flush. A real failure during a stop is still a
	// failure.
	if err := ctx.Err(); err != nil {
		return 0, fmt.Errorf("store: beginning a write: %w", err)
	}
	ctx = context.WithoutCancel(ctx)

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, fmt.Errorf("store: beginning a write: %w", err)
	}
	// A rollback after a successful commit is a no-op, so this covers every
	// path out of the function without a flag to track which one was taken.
	defer tx.Rollback()

	stmt, err := tx.PrepareContext(ctx, insertEvent)
	if err != nil {
		return 0, fmt.Errorf("store: preparing the write: %w", err)
	}
	defer stmt.Close()

	// One timestamp for the batch. It is not part of the identity — see
	// EventID — and using the same value for every record in a message keeps
	// them orderable as the group they arrived as.
	received := time.Now().UnixMilli()

	inserted := 0
	for i, r := range recs {
		id := EventID(location, function, r)
		res, err := stmt.ExecContext(ctx, id, location, function, canonical(r), received)
		if err != nil {
			return 0, fmt.Errorf("store: writing record %d of %d: %w", i+1, len(recs), err)
		}
		// ON CONFLICT DO NOTHING makes this 0 for a record already held and 1
		// for a new one. An error here is not worth failing the write over —
		// the record is safely in the transaction either way — so the count
		// degrades rather than the append.
		if n, err := res.RowsAffected(); err == nil {
			inserted += int(n)
		}
	}

	for i, u := range unreadable {
		reason := "unreadable when received: "
		if u.Err != nil {
			reason += u.Err.Error()
		}
		res, err := tx.ExecContext(ctx, insertUnreadable,
			UnreadableID(location, function, u), location, function, u.Raw,
			received, received, truncate(reason, maxReason))
		if err != nil {
			return 0, fmt.Errorf("store: writing unreadable record %d of %d: %w", i+1, len(unreadable), err)
		}
		if n, err := res.RowsAffected(); err == nil {
			inserted += int(n)
		}
	}

	if err := tx.Commit(); err != nil {
		return 0, fmt.Errorf("store: committing %d records: %w", len(recs)+len(unreadable), err)
	}
	// Zero only after a successful commit, because a rollback returns above.
	return inserted, nil
}

// canonical renders a record for storage, sorted by key.
//
// Sorted so that the same passing resent produces byte-identical storage rather
// than a second spelling of itself, and readable so that what is on disk is
// recognisably what came off the wire. It parses back with protocol.ParseRecord:
// a value may contain "=", which is recovered because the parser cuts at the
// first one, and cannot contain "|", because that is what it was split on.
func canonical(r protocol.Record) string {
	pairs := make([]string, 0, len(r))
	for _, k := range slices.Sorted(maps.Keys(r)) {
		pairs = append(pairs, k+"="+r[k])
	}
	return strings.Join(pairs, "|")
}

// Count is the number of events held, delivered or not. For tests and for the
// status page in Phase 6.
func (s *Store) Count(ctx context.Context) (int, error) {
	var n int
	err := s.db.QueryRowContext(ctx, `SELECT count(*) FROM events`).Scan(&n)
	if err != nil {
		return 0, fmt.Errorf("store: counting: %w", err)
	}
	return n, nil
}
