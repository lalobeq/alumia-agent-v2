// Package store is the durable outbox. Nothing is acknowledged to Timing &
// Scoring before it is committed here, and nothing is uploaded from anywhere
// else.
package store

import (
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	_ "modernc.org/sqlite"
)

// pragmas are set through the connection string rather than by executing
// PRAGMA after opening.
//
// database/sql hands out a pool of connections, and synchronous is per
// connection: setting it once applies to whichever connection happened to serve
// that call, and every other one silently keeps the default. In the DSN they
// are applied to each connection as it is opened, which is the only way the
// setting is true of the pool rather than of one member of it.
var pragmas = []string{
	// Readers do not block the writer, and a commit appends to the log rather
	// than rewriting pages in place.
	"journal_mode(WAL)",

	// The setting that decides durability. FULL is already the default in both
	// journal modes — measured, not assumed — so this pins a safe value rather
	// than correcting a dangerous one, and no test can tell it from its absence.
	//
	// It is set anyway because the pressure is all one way. Guidance on WAL
	// routinely recommends dropping to NORMAL for speed, and under NORMAL a
	// commit returns without reaching the disk: safe against this process being
	// killed, since the operating system still holds the data, and not safe
	// against the machine losing power. That is the wrong trade here, and
	// writing it down is what stops someone making it later on a quiet
	// afternoon.
	"synchronous(FULL)",

	// SQLite permits one writer at a time. Several connection goroutines
	// appending at once would otherwise fail immediately with SQLITE_BUSY
	// rather than waiting their turn.
	"busy_timeout(5000)",
}

// schema is applied on every open. Every statement is idempotent, so opening an
// existing outbox is the same operation as creating one.
const schema = `
CREATE TABLE IF NOT EXISTS events (
	id           TEXT    PRIMARY KEY,
	location     TEXT    NOT NULL,
	function     TEXT    NOT NULL,
	record       TEXT    NOT NULL,
	received_at  INTEGER NOT NULL,
	delivered_at INTEGER
);

CREATE INDEX IF NOT EXISTS events_undelivered
	ON events (received_at)
	WHERE delivered_at IS NULL;
`

// Store is the outbox.
type Store struct {
	db   *sql.DB
	path string
}

// Open creates the outbox if it is not there and opens it if it is.
//
// The directory is created first: config resolves store.path to an absolute
// path but cannot know whether it exists, and SQLite will not make one.
func Open(path string) (*Store, error) {
	if path == "" {
		return nil, fmt.Errorf("store: no path")
	}
	if dir := filepath.Dir(path); dir != "" {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, fmt.Errorf("store: creating %s: %w", dir, err)
		}
	}

	db, err := sql.Open("sqlite", dsn(path))
	if err != nil {
		return nil, fmt.Errorf("store: opening %s: %w", path, err)
	}

	// sql.Open does not connect, so a bad path would otherwise go unreported
	// until the first append — which is to say, until the first passing. This
	// is the call that opens the file, which is why there is no Ping before it:
	// the Ping was redundant, and a test proved it by not noticing its removal.
	if _, err := db.Exec(schema); err != nil {
		db.Close()
		return nil, fmt.Errorf("store: applying the schema to %s: %w", path, err)
	}

	return &Store{db: db, path: path}, nil
}

// dsn builds the connection string, pragmas and all.
func dsn(path string) string {
	var b strings.Builder
	b.WriteString("file:")
	b.WriteString(path)
	for i, p := range pragmas {
		if i == 0 {
			b.WriteString("?")
		} else {
			b.WriteString("&")
		}
		b.WriteString("_pragma=")
		b.WriteString(p)
	}
	return b.String()
}

// Path is where the outbox lives, for a log line or a status page.
func (s *Store) Path() string { return s.path }

func (s *Store) Close() error { return s.db.Close() }
