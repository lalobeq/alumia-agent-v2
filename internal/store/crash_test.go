package store

import (
	"bufio"
	"context"
	"fmt"
	"math/rand"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/lalobeq/alumia-agent-v2/internal/protocol"
)

// The child is this same test binary, re-executed with these set. Running the
// writer in another process is the only way to end it the way a power cut or a
// service manager does: from outside, with no chance to clean up.
//
// childStart is the first event the child writes. A round that started at 0
// again would spend its first stretch re-sending events already stored, which
// writes nothing new, so a kill landing there put nothing at risk: three rounds
// in eight proved nothing that way, four under -race.
const (
	childEnv   = "ALUMIA_CRASH_CHILD"
	childPath  = "ALUMIA_CRASH_PATH"
	childStart = "ALUMIA_CRASH_START"
)

// childReady is the one line the child prints, once the outbox is open and
// before its first write. It says nothing about what has been committed: the
// parent still works that out from the disk alone. It only tells the parent
// when to start the clock, so that the kill lands inside the writing however
// long the child took to start — under -race that is a real share of the wait.
const childReady = "ready"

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
// ever, starting at the event childStart names. It never exits on its own and
// never reports progress: what it committed is worked out afterwards from what
// is on disk.
func crashChild() {
	start := 0
	if v := os.Getenv(childStart); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 0 || n%crashBatch != 0 {
			fmt.Fprintf(os.Stderr, "child: %s=%q is not a batch boundary\n", childStart, v)
			os.Exit(2)
		}
		start = n
	}
	s, err := Open(os.Getenv(childPath))
	if err != nil {
		fmt.Fprintln(os.Stderr, "child:", err)
		os.Exit(2)
	}
	fmt.Println(childReady)
	ctx := context.Background()
	for b := start / crashBatch; ; b++ {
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

// killWriterAfter starts a child that writes from event start, waits until it
// says it is ready, lets it write for wait, and kills it.
//
// A child that dies before it is ready (its Open failed, say) closes its
// output, so the read ends with an error and the test fails saying so; its own
// message is on stderr. One that hangs is killed after 30 s.
func killWriterAfter(t *testing.T, path string, start int, wait time.Duration) {
	t.Helper()
	cmd := exec.Command(os.Args[0])
	cmd.Env = append(os.Environ(), childEnv+"=1", childPath+"="+path,
		fmt.Sprintf("%s=%d", childStart, start))
	cmd.Stderr = os.Stderr
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatalf("connecting to the writer's output: %v", err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatalf("starting the writer: %v", err)
	}

	ready := make(chan error, 1)
	go func() {
		line, err := bufio.NewReader(out).ReadString('\n')
		if err == nil && strings.TrimSpace(line) != childReady {
			err = fmt.Errorf("the writer printed %q, want %q", line, childReady)
		}
		ready <- err
	}()
	select {
	case err := <-ready:
		if err != nil {
			cmd.Process.Kill()
			cmd.Wait()
			t.Fatalf("waiting for the writer to be ready: %v", err)
		}
	case <-time.After(30 * time.Second):
		cmd.Process.Kill()
		cmd.Wait()
		t.Fatal("the writer did not say it was ready within 30 s")
	}

	time.Sleep(wait)

	// Kill, not a signal. Anything the program could catch might let it close
	// the store cleanly, which is the opposite of what is under test.
	if err := cmd.Process.Kill(); err != nil {
		t.Fatalf("killing the writer: %v", err)
	}
	cmd.Wait()
}

// storedIndices reads the outbox and maps every row back to the event number it
// came from. An id that matches nothing means the store invented a row.
//
// Which event numbers to look for comes from the outbox, not from a constant.
// If the survivors are a prefix, as they must be, n rows are exactly events 0
// to n-1. Twice that is searched, so that an id left beyond a gap still maps to
// its event, and the prefix check, which says what is missing, reports it. A
// fixed ceiling of 200,000 used to stand here, as "more than a round could
// ever reach"; with longer waits a fast machine could have reached it.
func storedIndices(t *testing.T, path string) map[int]bool {
	t.Helper()

	s, err := Open(path)
	if err != nil {
		t.Fatalf("reopening the outbox after a crash: %v", err)
	}
	defer s.Close()

	n, err := s.Count(context.Background())
	if err != nil {
		t.Fatalf("counting the outbox: %v", err)
	}
	upTo := 2*n + crashBatch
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
// Nothing is reported by the child about what it committed, deliberately. A
// progress channel would have to be durable to be believed — kill the child
// between committing and reporting and the parent would think a stored row was
// missing — and building a durable channel to test durability is circular. The
// prefix property needs no channel at all. The one line the child does print,
// childReady, is about when it started, not about what it stored.
//
// Each round continues from the event after the highest one stored, and must
// add events. A round that added nothing was killed where nothing was at risk,
// and passing it would count a round that proved nothing.
func TestCrashMidWriteLosesNothing(t *testing.T) {
	if testing.Short() {
		t.Skip("spawns processes and kills them")
	}

	const rounds = 8

	dir := t.TempDir()
	path := dir + "/outbox.db"
	r := rand.New(rand.NewSource(1))

	highest := -1
	for round := range rounds {
		// highest+1 is a batch boundary because the previous round's batch
		// check passed; checked rather than assumed, since the child refuses
		// anything else and would fail for a reason that is not the store's.
		start := highest + 1
		if start%crashBatch != 0 {
			t.Fatalf("round %d: the next event, %d, is not on a batch boundary", round, start)
		}

		// Long enough to be well inside the write loop, short enough that the
		// test does not take a minute. Counted from the child being ready, so
		// a slow start does not eat into it.
		//
		// 100 to 300 ms, raised from 40 to 160 after the first runs on Windows,
		// where each commit waits for a much slower disk: rounds added only 10
		// to 200 events there, one of them a single batch. A wait that ended
		// before the first commit would fail the check below with no defect.
		killWriterAfter(t, path, start, time.Duration(100+r.Intn(200))*time.Millisecond)

		got := storedIndices(t, path)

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

		// Events at the end that went missing leave a prefix and whole
		// batches, so only this catches them.
		if max < highest {
			t.Fatalf("round %d: the outbox went backwards, from %d to %d", round, highest, max)
		}
		if max == highest {
			t.Fatalf("round %d: the highest event stayed at %d — the kill landed where "+
				"nothing was at risk, so this round proved nothing", round, highest)
		}
		t.Logf("round %d: events %d to %d added, %d in all", round, start, max, len(got))
		highest = max
	}
}

// After a crash, the sender appends everything it never saw acknowledged
// again, from the beginning. This does exactly that and requires the outbox to
// hold each event once. The crash test above no longer replays: its rounds
// continue from the highest event stored, so that every kill lands on new
// writes, which makes this test the only one covering the replay.
func TestReplayAfterACrashDoesNotDuplicate(t *testing.T) {
	if testing.Short() {
		t.Skip("spawns processes and kills them")
	}

	dir := t.TempDir()
	path := dir + "/outbox.db"

	killWriterAfter(t, path, 0, 120*time.Millisecond)

	before := storedIndices(t, path)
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
		if _, err := s.Append(ctx, "crash", protocol.FuncPassing, []protocol.Record{crashEvent(i)}, nil); err != nil {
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
