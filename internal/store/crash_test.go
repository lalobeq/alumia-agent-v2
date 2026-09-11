package store

import (
	"context"
	"fmt"
	"math/rand"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/lalobeq/alumia-agent-v2/internal/protocol"
)

// The child is this same test binary, re-executed with these set. Running the
// writer in another process is the only way to end it the way a power cut or a
// service manager does: from outside, with no chance to clean up.
const (
	childEnv  = "ALUMIA_CRASH_CHILD"
	childPath = "ALUMIA_CRASH_PATH"
)

func TestMain(m *testing.M) {
	if os.Getenv(childEnv) == "1" {
		crashChild()
		return
	}
	os.Exit(m.Run())
}

// crashEvent is the record stored as event i. Deterministic, so the parent can
// work out which events exist without the child telling it anything.
func crashEvent(i int) protocol.Record {
	return protocol.Record{"c": fmt.Sprintf("%06d", i), "t": "13:11:30.904"}
}

func crashID(i int) string {
	return EventID("crash", protocol.FuncPassing, crashEvent(i))
}

// crashBatch is how many records go in each transaction.
//
// More than one on purpose. With a single record per batch, a transaction
// wrapping one insert is indistinguishable from no transaction at all, and the
// test would say nothing about atomicity. In batches of ten the surviving count
// must land on a multiple of ten: a partial batch is a transaction that
// committed halfway, which is the thing Append exists to make impossible.
const crashBatch = 10

// crashChild appends events in batches of crashBatch, one transaction each, for
// ever. It never exits on its own and never reports progress: what it committed
// is worked out afterwards from what is on disk.
func crashChild() {
	s, err := Open(os.Getenv(childPath))
	if err != nil {
		fmt.Fprintln(os.Stderr, "child:", err)
		os.Exit(2)
	}
	ctx := context.Background()
	for b := 0; ; b++ {
		recs := make([]protocol.Record, crashBatch)
		for j := range crashBatch {
			recs[j] = crashEvent(b*crashBatch + j)
		}
		// childAppend, not Append directly. Under the crashcanary build tag it
		// is replaced by a deliberately broken writer, which is how the
		// assertions below are shown to be capable of failing at all.
		if err := childAppend(ctx, s, recs); err != nil {
			fmt.Fprintln(os.Stderr, "child:", err)
			os.Exit(3)
		}
	}
}

// storedIndices reads the outbox and maps every row back to the event number it
// came from. An id that matches nothing means the store invented a row.
func storedIndices(t *testing.T, path string, upTo int) map[int]bool {
	t.Helper()

	s, err := Open(path)
	if err != nil {
		t.Fatalf("reopening the outbox after a crash: %v", err)
	}
	defer s.Close()

	known := make(map[string]int, upTo)
	for i := range upTo {
		known[crashID(i)] = i
	}

	rows, err := s.db.QueryContext(context.Background(), `SELECT id FROM events`)
	if err != nil {
		t.Fatalf("reading the outbox: %v", err)
	}
	defer rows.Close()

	got := map[int]bool{}
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			t.Fatalf("scanning: %v", err)
		}
		i, ok := known[id]
		if !ok {
			t.Fatalf("the outbox holds an id no event produced: %s", id)
		}
		if got[i] {
			t.Fatalf("event %d is in the outbox twice", i)
		}
		got[i] = true
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterating: %v", err)
	}
	return got
}

// TestCrashMidWriteLosesNothing is the Phase 3 gate.
//
// A child process appends events in order, each in its own transaction, and is
// killed at a random moment. Because commit order is append order, whatever
// survives must be a prefix: a gap means a transaction that committed has
// vanished, which is the failure this whole phase exists to prevent.
//
// Nothing is reported by the child, deliberately. A progress channel would have
// to be durable to be believed — kill the child between committing and
// reporting and the parent would think a stored row was missing — and building
// a durable channel to test durability is circular. The prefix property needs
// no channel at all.
func TestCrashMidWriteLosesNothing(t *testing.T) {
	if testing.Short() {
		t.Skip("spawns processes and kills them")
	}

	const rounds = 8
	const ceiling = 200000 // more events than a round could ever reach

	dir := t.TempDir()
	path := dir + "/outbox.db"
	r := rand.New(rand.NewSource(1))

	highest := -1
	for round := range rounds {
		cmd := exec.Command(os.Args[0])
		cmd.Env = append(os.Environ(), childEnv+"=1", childPath+"="+path)
		cmd.Stderr = os.Stderr
		if err := cmd.Start(); err != nil {
			t.Fatalf("round %d: starting the writer: %v", round, err)
		}

		// Long enough to be well inside the write loop, short enough that the
		// test does not take a minute.
		time.Sleep(time.Duration(40+r.Intn(120)) * time.Millisecond)

		// Kill, not a signal. Anything the program could catch might let it
		// close the store cleanly, which is the opposite of what is under test.
		if err := cmd.Process.Kill(); err != nil {
			t.Fatalf("round %d: killing the writer: %v", round, err)
		}
		cmd.Wait()

		got := storedIndices(t, path, ceiling)
		if len(got) == 0 {
			t.Fatalf("round %d: nothing was written at all — the child never got going, "+
				"so this round proved nothing", round)
		}

		// The prefix property. Every event from 0 to the highest one present
		// must be there; a hole is a committed transaction that was lost.
		max := -1
		for i := range got {
			if i > max {
				max = i
			}
		}
		for i := range max + 1 {
			if !got[i] {
				t.Fatalf("round %d: event %d is missing while %d is present — a committed "+
					"transaction was lost", round, i, max)
			}
		}
		if len(got) != max+1 {
			t.Fatalf("round %d: %d rows for a highest event of %d", round, len(got), max)
		}

		// Batches are atomic, so the survivors must end on a batch boundary. A
		// partial batch is a transaction that committed halfway through, which
		// would mean an acknowledgement sent for records that are not there.
		if len(got)%crashBatch != 0 {
			t.Fatalf("round %d: %d events survived, which is not a whole number of "+
				"batches of %d — a transaction committed part of itself",
				round, len(got), crashBatch)
		}

		// Each round starts from zero again, so the outbox can only grow. It
		// also means every earlier event is appended a second time, which is
		// what Timing & Scoring does with anything unacknowledged — and what
		// content-derived identity has to make harmless.
		if max < highest {
			t.Fatalf("round %d: the outbox went backwards, from %d to %d", round, highest, max)
		}
		if max > highest {
			highest = max
		}
		t.Logf("round %d: %d events survived", round, len(got))
	}

	if highest < 1 {
		t.Fatalf("the writer never got past event %d across %d rounds", highest, rounds)
	}
}

// The replay above is implicit. This makes it explicit: after a crash, append
// everything again from the beginning, exactly as the sender would, and require
// the outbox to hold each event once.
func TestReplayAfterACrashDoesNotDuplicate(t *testing.T) {
	if testing.Short() {
		t.Skip("spawns processes and kills them")
	}

	dir := t.TempDir()
	path := dir + "/outbox.db"

	cmd := exec.Command(os.Args[0])
	cmd.Env = append(os.Environ(), childEnv+"=1", childPath+"="+path)
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatalf("starting the writer: %v", err)
	}
	time.Sleep(120 * time.Millisecond)
	cmd.Process.Kill()
	cmd.Wait()

	const ceiling = 200000
	before := storedIndices(t, path, ceiling)
	if len(before) == 0 {
		t.Fatal("nothing was written, so there is nothing to replay over")
	}

	s, err := Open(path)
	if err != nil {
		t.Fatalf("reopening: %v", err)
	}
	defer s.Close()

	ctx := context.Background()
	for i := range len(before) {
		if _, err := s.Append(ctx, "crash", protocol.FuncPassing,
			[]protocol.Record{crashEvent(i)}); err != nil {
			t.Fatalf("replaying event %d: %v", i, err)
		}
	}

	after, err := s.Count(ctx)
	if err != nil {
		t.Fatalf("Count: %v", err)
	}
	if after != len(before) {
		t.Errorf("replaying %d events over an outbox of %d left %d rows",
			len(before), len(before), after)
	}
}
