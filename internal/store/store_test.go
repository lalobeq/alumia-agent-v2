package store

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/lalobeq/alumia-agent-v2/internal/protocol"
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

	s, err := Open(path)
	if err == nil {
		s.Close()
		t.Fatal("Open succeeded on a file that is not a database")
	}
	// This fails where a read-only outbox does, at the start of the write
	// check, so it also pins that the read-only hint is given only for
	// SQLite's read-only code. Told to check permissions, the operator would
	// look in the wrong place.
	if strings.Contains(err.Error(), "can be read but not written") {
		t.Errorf("a file that is not a database was reported as read-only: %v", err)
	}
}

// The outbox must be the file the path names, whatever characters the folders
// have in them. With "file:" in front of the path, SQLite read the whole string
// as a web address: everything from a '#' on was dropped, and "%41" became "A".
// A config kept in a folder called "Race #5" put the outbox in a file called
// "Race " one level up, where a second event in "Race #6" would share it.
//
// A file existing at the path proves something is there, not that the outbox
// is in it. So the test stores one passing and checks three things:
//
//   - the parent folder holds nothing but the folder that was asked for, since
//     a stray file beside it is the outbox having gone somewhere else;
//   - a file exists at the path;
//   - that file, read back without going through Open or dsn, holds the
//     passing. An empty file at the right path, with the data written
//     elsewhere, passes the second check and fails this one.
//
// The subtests are named in plain words on purpose. t.TempDir builds its folder
// name from the test name, so a subtest called "Race #5" puts a '#' in the
// parent too, and the stray file lands outside the folder this test inspects.
func TestOpenUsesThePathExactlyAsWritten(t *testing.T) {
	for name, folder := range map[string]string{
		"hash":    "Race #5",
		"percent": "50%41off",
	} {
		t.Run(name, func(t *testing.T) {
			parent := t.TempDir()
			path := filepath.Join(parent, folder, "alumia.db")

			s, err := Open(path)
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			rec := []protocol.Record{{"t": "13:11:30.904", "c": "0000041"}}
			if _, err := s.Append(context.Background(), "10KM", protocol.FuncPassing, rec, nil); err != nil {
				s.Close()
				t.Fatalf("Append: %v", err)
			}
			if err := s.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}

			entries, err := os.ReadDir(parent)
			if err != nil {
				t.Fatalf("listing %s: %v", parent, err)
			}
			for _, e := range entries {
				if e.Name() != folder {
					t.Errorf("unexpected %q beside %q: the outbox went somewhere else", e.Name(), folder)
				}
			}

			// Fatal, not Errorf: the read below opens the path, and opening a
			// path with no file creates an empty one, which it would then read.
			if _, err := os.Stat(path); err != nil {
				t.Fatalf("the outbox is not at the path it was given: %v", err)
			}

			// A bare path is a plain file name to the driver. This relies on
			// the same driver rule as the fix, so a driver that misread the
			// path would fool this check too — the two checks above are what
			// catch that case.
			db, err := sql.Open("sqlite", path)
			if err != nil {
				t.Fatalf("opening %s directly: %v", path, err)
			}
			defer db.Close()
			var n int
			if err := db.QueryRow(`SELECT count(*) FROM events`).Scan(&n); err != nil {
				t.Fatalf("reading the file at the path: %v", err)
			}
			if n != 1 {
				t.Errorf("the file at the path holds %d events, want the 1 just stored", n)
			}
		})
	}
}

// Asked to open a file for reading and writing, SQLite opens it for reading
// only, without an error, when the system forbids writing it. Open must find
// that out itself: otherwise the agent starts, binds its ports, and refuses
// every passing at the first Append.
//
// On Windows, os.Chmod sets or clears the read-only attribute, which is how a
// file copied off a USB stick or restored from a backup can arrive, so this
// covers that case there too.
//
// The second case is what an operator meets after following the first
// message. The refused Open left -wal and -shm files beside the outbox, and
// SQLite made them read-only like the outbox. Making only the outbox writable
// again is not enough, and the message must still say what to check.
func TestOpenRefusesAnOutboxItCannotWrite(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root can write a read-only file, so there is nothing to refuse")
	}

	t.Run("the outbox file", func(t *testing.T) {
		path := readOnlyOutbox(t)
		refusedSayingWhy(t, path)
	})

	t.Run("the -wal and -shm files a refused Open leaves", func(t *testing.T) {
		path := readOnlyOutbox(t)
		if s, err := Open(path); err == nil {
			s.Close()
			t.Fatal("Open succeeded on an outbox it cannot write")
		}
		for _, suffix := range []string{"-wal", "-shm"} {
			if _, err := os.Stat(path + suffix); err != nil {
				t.Skipf("the refused Open left no %s file on this system", suffix)
			}
			// Explicit, in case this system does not give them the outbox's
			// permissions by itself.
			if err := os.Chmod(path+suffix, 0o444); err != nil {
				t.Fatalf("making %s read-only: %v", suffix, err)
			}
		}
		// The operator fixes the file the first message named, and only that.
		if err := os.Chmod(path, 0o644); err != nil {
			t.Fatalf("making the outbox writable again: %v", err)
		}
		refusedSayingWhy(t, path)
	})
}

// readOnlyOutbox creates an outbox, closes it, and makes the file read-only.
// Every permission is restored before the folder is removed, because Windows
// cannot delete a read-only file: the cleanup is registered after t.TempDir,
// so it runs first.
func readOnlyOutbox(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "alumia.db")
	s, err := Open(path)
	if err != nil {
		t.Fatalf("creating the outbox: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	t.Cleanup(func() {
		for _, suffix := range []string{"", "-wal", "-shm"} {
			os.Chmod(path+suffix, 0o644)
		}
	})
	if err := os.Chmod(path, 0o444); err != nil {
		t.Fatalf("making the outbox read-only: %v", err)
	}
	return path
}

// refusedSayingWhy opens path, and fails the test unless Open refuses it with
// a message that says the outbox cannot be written and names the files to
// check.
func refusedSayingWhy(t *testing.T, path string) {
	t.Helper()
	s, err := Open(path)
	if err == nil {
		s.Close()
		t.Fatal("Open succeeded on an outbox it cannot write")
	}
	for _, want := range []string{"can be read but not written", "-wal and -shm"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("the error does not say %q: %v", want, err)
		}
	}
}

// The driver cuts the connection string at its first '?', so a path containing
// one cannot reach SQLite whole. Open must refuse it before creating anything,
// and say why: a truncated path would open a different file without a word.
func TestOpenRefusesAQuestionMarkInThePath(t *testing.T) {
	parent := t.TempDir()
	path := filepath.Join(parent, "what?", "alumia.db")

	s, err := Open(path)
	if err == nil {
		s.Close()
		t.Fatal("Open succeeded on a path containing '?'")
	}
	if !strings.Contains(err.Error(), "'?'") {
		t.Errorf("the error does not say what is wrong with the path: %v", err)
	}

	entries, err := os.ReadDir(parent)
	if err != nil {
		t.Fatalf("listing %s: %v", parent, err)
	}
	for _, e := range entries {
		t.Errorf("Open created %q before refusing the path", e.Name())
	}
}
