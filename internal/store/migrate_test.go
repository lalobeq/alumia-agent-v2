package store

import (
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
	"strings"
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
