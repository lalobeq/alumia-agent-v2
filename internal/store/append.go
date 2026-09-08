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
func (s *Store) Append(ctx context.Context, location, function string, recs []protocol.Record) error {
	if len(recs) == 0 {
		return nil
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("store: beginning a write: %w", err)
	}
	// A rollback after a successful commit is a no-op, so this covers every
	// path out of the function without a flag to track which one was taken.
	defer tx.Rollback()

	stmt, err := tx.PrepareContext(ctx, insertEvent)
	if err != nil {
		return fmt.Errorf("store: preparing the write: %w", err)
	}
	defer stmt.Close()

	// One timestamp for the batch. It is not part of the identity — see
	// EventID — and using the same value for every record in a message keeps
	// them orderable as the group they arrived as.
	received := time.Now().UnixMilli()

	for i, r := range recs {
		id := EventID(location, function, r)
		if _, err := stmt.ExecContext(ctx, id, location, function, canonical(r), received); err != nil {
			return fmt.Errorf("store: writing record %d of %d: %w", i+1, len(recs), err)
		}
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("store: committing %d records: %w", len(recs), err)
	}
	return nil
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
