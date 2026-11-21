// Package store is the durable outbox. Nothing is acknowledged to Timing &
// Scoring before it is committed here, and nothing is uploaded from anywhere
// else.
package store

import (
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"modernc.org/sqlite"
	sqlite3 "modernc.org/sqlite/lib"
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

// migrations is the schema, one rung per version, and it is append-only.
//
// The obvious alternative — one CREATE TABLE IF NOT EXISTS constant, edited in
// place — works only until the first change. IF NOT EXISTS against an existing
// table does not compare the definition and does not add the missing columns;
// it does nothing, silently. Adding a column to such a constant is correct on
// every machine where the outbox was created after the edit and broken on
// every machine where it was not, which is to say broken exactly on the timing
// PC that has been running since March. The first symptom would be "no such
// column" on every query, at a race, with passings arriving.
//
// So the database records how far it has come, in PRAGMA user_version, and open
// applies whatever is missing. Rung 1 is the original schema and keeps its
// IF NOT EXISTS so that an outbox created before any of this existed — where
// user_version is 0 but the table is already there — steps over it harmlessly.
//
// Never edit a rung that has shipped. A machine that has already run it will
// not run it again, so the edit reaches new outboxes only, and the two diverge
// with nothing to say so.
var migrations = []string{
	// 1 — the original outbox.
	`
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
	`,

	// 2 — quarantine. An event that can never be delivered has to leave the
	// queue without leaving the database, so the index and every predicate that
	// means "still owed" now exclude it as well.
	`
	ALTER TABLE events ADD COLUMN quarantined_at     INTEGER;
	ALTER TABLE events ADD COLUMN quarantine_reason  TEXT;

	DROP INDEX IF EXISTS events_undelivered;
	CREATE INDEX events_undelivered
		ON events (received_at)
		WHERE delivered_at IS NULL AND quarantined_at IS NULL;
	`,
}

// migrate brings the outbox up to len(migrations), one rung per pass.
//
// Each rung runs inside its own transaction together with the version bump that
// records it, so a rung either happened and is recorded or did neither. Half a
// migration, recorded as complete, is the one outcome that cannot be recovered
// from without a human.
//
// The version is read inside that transaction, never before it. Another Open of
// the same file — the service starting while reconcile runs — may be climbing
// at the same moment. Reading the version first and climbing afterwards let the
// late Open act on a number that was no longer true: it re-ran rung 1, which
// does nothing, set the version back to 1, and failed on rung 2's duplicate
// column, as did every Open after it. Because every transaction here takes the
// write lock when it begins (_txlock=immediate, in dsn), the late Open waits at
// the begin, then reads the version the other one left and finds nothing to do.
func migrate(db *sql.DB) error {
	for {
		done, err := climb(db)
		if err != nil {
			return err
		}
		if done {
			return nil
		}
	}
}

// climb applies the next missing rung, if there is one, and reports whether the
// outbox is up to date afterwards.
func climb(db *sql.DB) (done bool, err error) {
	tx, err := db.Begin()
	if err != nil {
		return false, fmt.Errorf("starting a migration: %w", err)
	}
	// A rollback after a successful commit is a no-op. On the paths that return
	// without committing, it ends the transaction and releases the lock.
	defer tx.Rollback()

	var at int
	if err := tx.QueryRow("PRAGMA user_version").Scan(&at); err != nil {
		return false, fmt.Errorf("reading the schema version: %w", err)
	}
	if at > len(migrations) {
		// The outbox was written by a newer agent. Guessing what its schema
		// means is how you corrupt it; someone downgraded, and they need to
		// know rather than be quietly served.
		return false, fmt.Errorf("outbox is at schema %d, this build knows %d", at, len(migrations))
	}
	if at < 0 {
		// No agent writes this: another program made the file, or somebody
		// edited it. Refused rather than indexed, which panicked and crashed
		// the service at start with nothing in the Event Log. Found by the
		// verifier on 21 Nov 2026.
		return false, fmt.Errorf("outbox is at schema %d, which no version of this agent writes", at)
	}
	if at == len(migrations) {
		return true, nil
	}

	if _, err := tx.Exec(migrations[at]); err != nil {
		return false, fmt.Errorf("applying migration %d: %w", at+1, err)
	}
	// PRAGMA takes no host parameters, so this is formatted rather than bound.
	// at was scanned into an int, so it can be nothing but an integer.
	if _, err := tx.Exec(fmt.Sprintf("PRAGMA user_version = %d", at+1)); err != nil {
		return false, fmt.Errorf("recording migration %d: %w", at+1, err)
	}
	if err := tx.Commit(); err != nil {
		return false, fmt.Errorf("committing migration %d: %w", at+1, err)
	}
	return at+1 == len(migrations), nil
}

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
	// The driver cuts the connection string at its first '?' and reads the rest
	// as settings, so a path containing one would reach SQLite shortened and
	// open some other file. It is refused before anything is created.
	//
	// Windows does not allow '?' in a file name, so a normal path there loses
	// nothing. The exception is the long-path form \\?\C:\..., which is refused
	// with this message instead of failing in a way nobody could read.
	//
	// config.Validate makes the same check, so that the validate command
	// reports it alongside every other problem. This one covers any caller that
	// does not go through config.
	if strings.ContainsRune(path, '?') {
		return nil, fmt.Errorf("store: %s: the outbox path cannot contain '?'", path)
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
	// until the first append — which is to say, until the first passing. The
	// write check is the call that opens the file, which is why there is no
	// Ping before it: the Ping was redundant, and a test proved it by not
	// noticing its removal.
	//
	// The write check comes before migrate so that it is the first thing to
	// touch the file, and every way of being unable to write it is reported
	// in one place, with one explanation.
	if err := checkWritable(db); err != nil {
		db.Close()
		return nil, fmt.Errorf("store: %s: %w", path, err)
	}
	if err := migrate(db); err != nil {
		db.Close()
		return nil, fmt.Errorf("store: %s: %w", path, err)
	}

	return &Store{db: db, path: path}, nil
}

// checkWritable makes sure SQLite can write the outbox, not only read it.
//
// Asked to open a file for reading and writing, SQLite opens it for reading
// only, without an error, when the system forbids writing it: a file whose
// permissions say so, or on Windows one with the read-only attribute, which a
// file copied off a USB stick or restored from a backup can have. Open would
// then succeed, the agent would bind its ports, and the first Append would
// refuse the first passing. Beginning a transaction does not find this out,
// even with the write lock taken at the begin; only a write does.
//
// So it writes the schema version with the value already there, and rolls
// back. Changing the version means writing the file's first page, so SQLite
// has to ask for write access. Nothing is committed, so the file is unchanged
// whatever happens, a power cut included.
//
// The begin can fail for the same reason. A refused Open leaves the -wal and
// -shm files beside the outbox, and SQLite creates them with the outbox's own
// permissions, so they are read-only too. Once the operator has made the
// outbox writable again, the begin is where the read-only -shm file is found.
func checkWritable(db *sql.DB) error {
	tx, err := db.Begin()
	if err != nil {
		return writeCheckFailed("starting the write check", err)
	}
	defer tx.Rollback()

	var v int
	if err := tx.QueryRow("PRAGMA user_version").Scan(&v); err != nil {
		return fmt.Errorf("reading the schema version: %w", err)
	}
	// Formatted rather than bound, as in climb: PRAGMA takes no host
	// parameters, and v was scanned into an int.
	if _, err := tx.Exec(fmt.Sprintf("PRAGMA user_version = %d", v)); err != nil {
		return writeCheckFailed("writing the schema version back", err)
	}
	return nil
}

// writeCheckFailed reports a failed step of checkWritable, and says what to do
// when the cause is that SQLite cannot write.
//
// The cause is recognised by SQLite's result code, not assumed. The begin also
// fails when another process holds the write lock for longer than busy_timeout,
// and "check the permissions" would send the operator the wrong way. The low
// byte is the main code: SQLite adds detail above it, as in
// SQLITE_READONLY_RECOVERY, which is still a read-only refusal.
func writeCheckFailed(step string, err error) error {
	var se *sqlite.Error
	if errors.As(err, &se) && se.Code()&0xff == sqlite3.SQLITE_READONLY {
		return fmt.Errorf("the outbox can be read but not written; check the permissions "+
			"of the file and of the -wal and -shm files beside it, or on Windows their "+
			"read-only attribute (%s: %w)", step, err)
	}
	return fmt.Errorf("%s: %w", step, err)
}

// dsn builds the connection string, pragmas and all.
//
// The path goes in bare, with no "file:" in front. That prefix makes SQLite read
// the whole string as a web address: everything from a '#' on is dropped, and
// "%41" becomes "A". A config kept in a folder called "Race #5" then put the
// outbox in a file called "Race " one folder up, and a second event in
// "Race #6" shared it. Without the prefix, the driver cuts the string at the
// first '?', applies the settings after it itself, and hands SQLite the path
// untouched — which is why Open refuses a path containing '?'.
//
// _txlock=immediate makes every transaction take SQLite's single write lock
// when it begins, rather than at its first write. migrate depends on it: it
// reads the schema version inside a transaction and must know nobody else can
// change it before the commit. It costs the other transactions nothing, because
// every one of them writes and would take the lock anyway; they now wait for it
// at the begin, under busy_timeout. Taken from the reference.
func dsn(path string) string {
	params := make([]string, 0, len(pragmas)+1)
	for _, p := range pragmas {
		params = append(params, "_pragma="+p)
	}
	params = append(params, "_txlock=immediate")
	return path + "?" + strings.Join(params, "&")
}

// Path is where the outbox lives, for a log line or a status page.
func (s *Store) Path() string { return s.path }

func (s *Store) Close() error { return s.db.Close() }
