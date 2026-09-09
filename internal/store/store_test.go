package store

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"testing"
)

func open(t *testing.T) *Store {
	t.Helper()
	path := filepath.Join(t.TempDir(), "outbox", "alumia.db")
	s, err := Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

// Opening must create the directory as well as the file. config resolves
// store.path to an absolute path but cannot know whether it exists, and SQLite
// will not make one.
func TestOpenCreatesTheDirectoryAndTheFile(t *testing.T) {
	s := open(t)

	if _, err := os.Stat(s.Path()); err != nil {
		t.Fatalf("the outbox file was not created: %v", err)
	}
	if _, err := os.Stat(filepath.Dir(s.Path())); err != nil {
		t.Fatalf("the outbox directory was not created: %v", err)
	}
}

// synchronous is what decides durability. 2 is FULL; SQLite reports these as
// integers: 0 OFF, 1 NORMAL, 2 FULL, 3 EXTRA.
//
// This pins the value rather than proving the pragma does anything: FULL is
// already the default, so removing "synchronous(FULL)" from the DSN leaves this
// test green. It is here to catch the change in the other direction — dropping
// to NORMAL for speed, which is what guidance on WAL usually recommends and
// which would let a commit return before reaching the disk.
func TestDurabilityPragmasAreSet(t *testing.T) {
	s := open(t)

	var journal string
	if err := s.db.QueryRow(`PRAGMA journal_mode`).Scan(&journal); err != nil {
		t.Fatalf("reading journal_mode: %v", err)
	}
	if journal != "wal" {
		t.Errorf("journal_mode = %q, want wal", journal)
	}

	var sync int
	if err := s.db.QueryRow(`PRAGMA synchronous`).Scan(&sync); err != nil {
		t.Fatalf("reading synchronous: %v", err)
	}
	if sync != 2 {
		t.Errorf("synchronous = %d, want 2 (FULL) — a commit that is not flushed "+
			"survives kill -9 and not a power cut", sync)
	}
}

// The trap this guards. database/sql hands out a pool, and synchronous is per
// connection: setting it once after opening applies to whichever connection
// served that call, and every other one keeps the default. Pinning several
// connections at the same time is the only way to see the difference.
func TestPragmasHoldOnEveryPooledConnection(t *testing.T) {
	s := open(t)
	s.db.SetMaxOpenConns(4)

	ctx := context.Background()
	conns := make([]*sql.Conn, 0, 4)
	defer func() {
		for _, c := range conns {
			c.Close()
		}
	}()

	for i := range 4 {
		c, err := s.db.Conn(ctx)
		if err != nil {
			t.Fatalf("pinning connection %d: %v", i, err)
		}
		conns = append(conns, c)
	}

	for i, c := range conns {
		var sync int
		if err := c.QueryRowContext(ctx, `PRAGMA synchronous`).Scan(&sync); err != nil {
			t.Fatalf("connection %d: reading synchronous: %v", i, err)
		}
		if sync != 2 {
			t.Errorf("connection %d has synchronous = %d, want 2 (FULL)", i, sync)
		}

		var busy int
		if err := c.QueryRowContext(ctx, `PRAGMA busy_timeout`).Scan(&busy); err != nil {
			t.Fatalf("connection %d: reading busy_timeout: %v", i, err)
		}
		if busy != 5000 {
			t.Errorf("connection %d has busy_timeout = %d, want 5000 — concurrent "+
				"appends would fail rather than wait", i, busy)
		}
	}
}

// Opening an outbox that already exists is the same operation as creating one:
// the agent restarts far more often than it is installed.
func TestOpenIsIdempotent(t *testing.T) {
	path := filepath.Join(t.TempDir(), "alumia.db")

	first, err := Open(path)
	if err != nil {
		t.Fatalf("first Open: %v", err)
	}
	first.Close()

	second, err := Open(path)
	if err != nil {
		t.Fatalf("second Open on an existing outbox: %v", err)
	}
	defer second.Close()

	// Not "the schema applies twice" — with a ladder that is the wrong claim.
	// The claim is that a second open runs no rung at all, which is what makes
	// a restart cheap and, more to the point, what stops rung 2 dropping and
	// rebuilding the index on every start for the life of the machine.
	if err := migrate(second.db); err != nil {
		t.Errorf("re-running migrate on an open outbox: %v", err)
	}
	if got := version(t, second); got != len(migrations) {
		t.Errorf("schema version %d, want %d", got, len(migrations))
	}
}

func version(t *testing.T, s *Store) int {
	t.Helper()
	var v int
	if err := s.db.QueryRow("PRAGMA user_version").Scan(&v); err != nil {
		t.Fatalf("reading user_version: %v", err)
	}
	return v
}

func TestSchemaShape(t *testing.T) {
	s := open(t)

	want := map[string]bool{
		"id": false, "location": false, "function": false,
		"record": false, "received_at": false, "delivered_at": false,
		"quarantined_at": false, "quarantine_reason": false,
	}

	rows, err := s.db.Query(`SELECT name FROM pragma_table_info('events')`)
	if err != nil {
		t.Fatalf("reading the table shape: %v", err)
	}
	defer rows.Close()

	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			t.Fatalf("scanning: %v", err)
		}
		if _, ok := want[name]; !ok {
			t.Errorf("unexpected column %q", name)
			continue
		}
		want[name] = true
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterating: %v", err)
	}
	for name, seen := range want {
		if !seen {
			t.Errorf("column %q is missing", name)
		}
	}
}

// sql.Open does not connect, so without the Ping in Open a bad path would go
// unreported until the first append — which is to say, until the first passing.
func TestOpenFailsOnAnUnusablePath(t *testing.T) {
	dir := t.TempDir()
	blocker := filepath.Join(dir, "not-a-directory")
	if err := os.WriteFile(blocker, []byte("x"), 0o600); err != nil {
		t.Fatalf("writing the blocker: %v", err)
	}

	if s, err := Open(filepath.Join(blocker, "alumia.db")); err == nil {
		s.Close()
		t.Fatal("Open succeeded with a regular file as a parent directory")
	}
}

func TestOpenRejectsAnEmptyPath(t *testing.T) {
	if s, err := Open(""); err == nil {
		s.Close()
		t.Fatal("Open succeeded with no path")
	}
}

// store.path pointed at a file that is not a database — a copied config, or a
// path that used to mean something else. sql.Open would not notice, because it
// does not connect; applying the schema is what opens the file and what fails.
func TestOpenFailsOnAFileThatIsNotADatabase(t *testing.T) {
	path := filepath.Join(t.TempDir(), "notadb")
	if err := os.WriteFile(path, []byte("this is not a database, it is a log file"), 0o600); err != nil {
		t.Fatalf("writing the impostor: %v", err)
	}

	if s, err := Open(path); err == nil {
		s.Close()
		t.Fatal("Open succeeded on a file that is not a database")
	}
}
