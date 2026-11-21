package store

import (
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

// v1 builds an outbox exactly as the previous build left it: rung 1 applied,
// no quarantine columns, and — as it really was — no user_version at all,
// because the ladder did not exist when this file was written.
func v1(t *testing.T, path string, version int) {
	t.Helper()
	db, err := sql.Open("sqlite", dsn(path))
	if err != nil {
		t.Fatalf("opening a v1 outbox: %v", err)
	}
	defer db.Close()
	if _, err := db.Exec(migrations[0]); err != nil {
		t.Fatalf("applying rung 1: %v", err)
	}
	if _, err := db.Exec(fmt.Sprintf("PRAGMA user_version = %d", version)); err != nil {
		t.Fatalf("setting user_version: %v", err)
	}
	if _, err := db.Exec(insertEvent, "old-passing", "10KM", "Passing", "c=0000001", 1000); err != nil {
		t.Fatalf("storing a passing in the v1 outbox: %v", err)
	}
}

// The one that matters. An agent is upgraded mid-season on a machine whose
// outbox has been collecting passings since March, and the new columns have to
// appear without the old rows going anywhere.
func TestAnOldOutboxIsUpgradedInPlace(t *testing.T) {
	for _, was := range []int{0, 1} {
		t.Run(fmt.Sprintf("user_version=%d", was), func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "alumia.db")
			v1(t, path, was)

			s, err := Open(path)
			if err != nil {
				t.Fatalf("opening an old outbox: %v", err)
			}
			defer s.Close()

			if got := version(t, s); got != len(migrations) {
				t.Errorf("schema version %d after upgrade, want %d", got, len(migrations))
			}

			// The columns are there, which is the whole point of the rung...
			if _, err := s.Quarantined(context.Background()); err != nil {
				t.Errorf("Quarantined on an upgraded outbox: %v", err)
			}

			// ...and the passing that was already in it is still owed. An
			// upgrade that quietly recreated the table would pass every other
			// assertion here.
			if n := pending(t, s); n != 1 {
				t.Errorf("pending %d after upgrade, want the 1 passing that was already there", n)
			}
		})
	}
}

// user_version=0 with the table already present is the case rung 1's
// IF NOT EXISTS exists for, and it is not hypothetical: every outbox created
// before the ladder is in exactly that state. Covered by the subtest above;
// this pins the reason so removing IF NOT EXISTS fails somewhere that says why.
func TestRungOneStepsOverAnExistingTable(t *testing.T) {
	path := filepath.Join(t.TempDir(), "alumia.db")
	v1(t, path, 0)

	db, err := sql.Open("sqlite", dsn(path))
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()

	if _, err := db.Exec(migrations[0]); err != nil {
		t.Fatalf("rung 1 against a table that already exists: %v", err)
	}
}

// Two Opens of one outbox at the same moment must not leave it broken. That
// happens when the service starts while reconcile runs, or a console run
// starts beside the service.
//
// migrate used to read the schema version once, outside any lock, and climb
// from there. If the other Open climbed both rungs in the meantime, the late
// one re-ran rung 1 (which does nothing, because of IF NOT EXISTS) and set the
// version back to 1. Then rung 2 failed on "duplicate column", and so did every
// Open after it, for good.
//
// The two racing Opens may fail. On a brand-new file, switching to WAL does not
// wait for the lock, so one of them can get "database is locked"; that failure
// is loud, and the next start works. What must never happen is a file that a
// third Open, alone, cannot get past.
//
// A race test can only pass by luck, so this one was run against the old
// migrate and seen failing before the fix: three runs, broken at rounds 8, 2
// and 18.
//
// Only a new outbox is raced. An outbox from before the ladder (table present,
// version 0) has the same window, but racing it passed 500 rounds three times
// on the old migrate, so that case proved nothing and was dropped.
func TestRacingOpensNeverLeaveTheOutboxBroken(t *testing.T) {
	const rounds = 500
	dir := t.TempDir()
	for i := range rounds {
		path := filepath.Join(dir, fmt.Sprintf("round-%03d.db", i))
		_ = racingOpens(path) // either may fail; the file afterwards may not

		s, err := Open(path)
		if err != nil {
			t.Fatalf("round %d: after two racing Opens, a third Open alone fails: %v", i+1, err)
		}
		got := version(t, s)
		s.Close()
		if got != len(migrations) {
			t.Fatalf("round %d: schema version %d after the race, want %d", i+1, got, len(migrations))
		}
	}
}

// An outbox that exists and is one rung behind, as on the day the agent is
// upgraded, is where _txlock=immediate earns its place. Without it, the late
// Open's transaction begins as a read. When it then tries to write after the
// other Open has committed, SQLite refuses at once with "database is locked",
// and busy_timeout does not apply. Measured without it: 138 of 1000 racing
// Opens failed, and this test failed too. With it, the late Open waits at the
// begin, then finds nothing to do, so both Opens must succeed.
//
// The table already exists here, so neither Open has to switch a new file to
// WAL: the failure the test above allows cannot happen.
func TestRacingOpensOfAnOutboxOneRungBehindBothSucceed(t *testing.T) {
	const rounds = 200
	dir := t.TempDir()
	for i := range rounds {
		path := filepath.Join(dir, fmt.Sprintf("round-%03d.db", i))
		v1(t, path, 1)
		for _, err := range racingOpens(path) {
			if err != nil {
				t.Fatalf("round %d: a racing Open failed: %v", i+1, err)
			}
		}
	}
}

// racingOpens opens path twice at the same moment, closes whichever Opens
// succeeded, and returns both errors. The tests above decide which failures
// are allowed.
func racingOpens(path string) [2]error {
	var wg sync.WaitGroup
	var errs [2]error
	start := make(chan struct{})
	for i := range errs {
		wg.Go(func() {
			<-start
			s, err := Open(path)
			errs[i] = err
			if err == nil {
				s.Close()
			}
		})
	}
	close(start)
	wg.Wait()
	return errs
}

// A downgrade is a real thing that happens — an operator rolls back a bad
// release. The old binary must not open a database it does not understand and
// start writing to it.
func TestANewerOutboxIsRefused(t *testing.T) {
	path := filepath.Join(t.TempDir(), "alumia.db")
	v1(t, path, len(migrations)+1)

	s, err := Open(path)
	if err == nil {
		s.Close()
		t.Fatal("opened an outbox written by a newer agent, want a refusal")
	}
	if !strings.Contains(err.Error(), "this build knows") {
		t.Errorf("error does not say the build is behind: %v", err)
	}
}

// A negative version is one no agent writes: a file another program made, or
// one somebody edited. Open only refused a version above the ladder, so it
// indexed the ladder at -1 and panicked, and a service crashed at start with no
// sentence in the Event Log. Found by the verifier on 21 Nov 2026.
func TestANegativeSchemaVersionIsRefused(t *testing.T) {
	path := filepath.Join(t.TempDir(), "alumia.db")
	v1(t, path, -1)

	defer func() {
		if p := recover(); p != nil {
			t.Fatalf("Open panicked on an outbox at schema -1: %v", p)
		}
	}()
	s, err := Open(path)
	if err == nil {
		s.Close()
		t.Fatal("opened an outbox at schema -1, want a refusal")
	}
	if !strings.Contains(err.Error(), "schema -1") {
		t.Errorf("the error does not name the version: %v", err)
	}
}
