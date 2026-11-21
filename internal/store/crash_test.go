package store

import (
	"bufio"
	"context"
	"errors"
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
//
// childExitAfter makes the child stop by itself after that many batches, as a
// writer that hit an error of its own would. Only the test of the harness sets
// it.
const (
	childEnv       = "ALUMIA_CRASH_CHILD"
	childPath      = "ALUMIA_CRASH_PATH"
	childStart     = "ALUMIA_CRASH_START"
	childExitAfter = "ALUMIA_CRASH_EXIT_AFTER"
)

// childReady is the first line the child prints, once the outbox is open and
// before its first write. It tells the parent when to start the clock, so that
// the kill lands inside the writing however long the child took to start;
// under -race that is a real share of the wait.
const childReady = "ready"

// childAcked starts every line the child prints after childReady: one per
// batch, once childAppend says the batch is stored, as the listener
// acknowledges a message once Append has returned. The parent checks one way
// only, that every batch announced is on disk; see TestCrashMidWriteLosesNothing.
const childAcked = "acked "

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
// ever, starting at the event childStart names, and says which batch it has
// stored after each one. It never exits on its own, unless childExitAfter is
// set.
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
	exitAfter := -1
	if v := os.Getenv(childExitAfter); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 0 {
			fmt.Fprintf(os.Stderr, "child: %s=%q is not a count\n", childExitAfter, v)
			os.Exit(2)
		}
		exitAfter = n
	}
	s, err := Open(os.Getenv(childPath))
	if err != nil {
		fmt.Fprintln(os.Stderr, "child:", err)
		os.Exit(2)
	}
	fmt.Println(childReady)
	// One write per line, which a pipe keeps whole: whatever the child printed
	// before it was killed is still there for the parent to read.
	acked := func(b int) { fmt.Printf("%s%d\n", childAcked, b) }
	ctx := context.Background()
	for b := start / crashBatch; ; b++ {
		if exitAfter >= 0 && b-start/crashBatch == exitAfter {
			fmt.Fprintf(os.Stderr, "child: stopping by itself after %d batches, as %s asks\n", exitAfter, childExitAfter)
			os.Exit(3)
		}
		recs := make([]protocol.Record, crashBatch)
		for j := range crashBatch {
			recs[j] = crashEvent(b*crashBatch + j)
		}
		// childAppend, not Append directly. Under the crashcanary build tag it
		// is replaced by a deliberately broken writer, which is how the
		// assertions below are shown to be capable of failing at all.
		if err := childAppend(ctx, s, b, recs, acked); err != nil {
			fmt.Fprintln(os.Stderr, "child:", err)
			os.Exit(3)
		}
	}
}

// killWriterAfter starts a child that writes from event start, waits until it
// says it is ready, lets it write for wait, and kills it. It returns the
// highest batch the child said it had stored, or -1 if it said none.
func killWriterAfter(t *testing.T, path string, start int, wait time.Duration) int {
	t.Helper()
	acked, err := runWriter(path, start, wait)
	if err != nil {
		t.Fatal(err)
	}
	return acked
}

// runWriter is killWriterAfter, returning what went wrong instead of failing
// the test, so that the harness itself can be tested.
//
// A child that dies before it is ready (its Open failed, say) closes its
// output, so the read ends with an error saying so; its own message is on
// stderr. One that hangs is killed after 30 s.
//
// A child whose output ends before the kill has exited by itself, and that is
// an error too. Before 21 Nov 2026 how the child ended was never looked at: on
// macOS and Linux killing a process that has already exited succeeds, so a
// writer that died of its own error passed the round, judged on whatever it
// had stored by then. Found by the verifier. The output, rather than Wait, is
// what is watched, because Wait closes the pipe and has to come after the
// last read.
func runWriter(path string, start int, wait time.Duration) (int, error) {
	cmd := exec.Command(os.Args[0])
	cmd.Env = append(os.Environ(), childEnv+"=1", childPath+"="+path,
		fmt.Sprintf("%s=%d", childStart, start))
	cmd.Stderr = os.Stderr
	out, err := cmd.StdoutPipe()
	if err != nil {
		return -1, fmt.Errorf("connecting to the writer's output: %w", err)
	}
	if err := cmd.Start(); err != nil {
		return -1, fmt.Errorf("starting the writer: %w", err)
	}

	// One goroutine reads everything the child prints, until its output
	// closes, which is when it has died. Read all the while, not only at the
	// end: a child whose pipe filled up would stop writing and wait.
	type report struct {
		acked int
		err   error
	}
	ready := make(chan error, 1)
	done := make(chan report, 1)
	go func() {
		r := bufio.NewReader(out)
		line, err := r.ReadString('\n')
		if err == nil && strings.TrimSpace(line) != childReady {
			err = fmt.Errorf("the writer printed %q, want %q", line, childReady)
		}
		ready <- err
		rep := report{acked: -1}
		for err == nil {
			// A line cut short by the kill ends with no newline, and is not
			// read as a number: "acked 12" of "acked 123" would be wrong.
			if line, err = r.ReadString('\n'); err != nil {
				break
			}
			b, perr := strconv.Atoi(strings.TrimPrefix(strings.TrimSpace(line), childAcked))
			if !strings.HasPrefix(line, childAcked) || perr != nil || b <= rep.acked {
				if rep.err == nil {
					rep.err = fmt.Errorf("the writer printed %q after batch %d", line, rep.acked)
				}
				continue
			}
			rep.acked = b
		}
		done <- rep
	}()

	stop := func() {
		cmd.Process.Kill()
		<-done
		cmd.Wait()
	}
	select {
	case err := <-ready:
		if err != nil {
			stop()
			return -1, fmt.Errorf("waiting for the writer to be ready: %w", err)
		}
	case <-time.After(30 * time.Second):
		stop()
		return -1, errors.New("the writer did not say it was ready within 30 s")
	}

	select {
	case <-done:
		err := cmd.Wait()
		return -1, fmt.Errorf("the writer exited by itself before it was killed (%v); "+
			"its own message is above", err)
	case <-time.After(wait):
	}

	// Kill, not a signal. Anything the program could catch might let it close
	// the store cleanly, which is the opposite of what is under test.
	if err := cmd.Process.Kill(); err != nil {
		<-done
		cmd.Wait()
		return -1, fmt.Errorf("killing the writer: %w", err)
	}
	rep := <-done
	cmd.Wait() // killed, so its status says only that
	return rep.acked, rep.err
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
// The child also says which batches it has stored, and every batch it named
// must be on disk. Without that, a store that answered before it wrote, as a
// queue writing in the background does, passed every round: the survivors are
// still a prefix of whole batches, only shorter than what was acknowledged.
// Found by the verifier on 21 Nov 2026.
//
// The check runs one way only, and that is what makes it sound. Until 21 Nov
// the child reported nothing, on the argument that a report would have to
// survive the kill to be believed: killed between committing and announcing,
// the child would leave a stored batch the parent was never told about. That
// is true only of a check that what was not announced is not on disk, and this
// does not make it. A stored batch never announced is allowed, as a passing
// stored whose acknowledgement never went out is. And a report needs nothing
// to survive but the pipe, which keeps what was written to it after the writer
// dies. What it cannot catch is a commit that reached the operating system and
// not the disk; only a power cut tells those apart.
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
		acked := killWriterAfter(t, path, start, time.Duration(100+r.Intn(200))*time.Millisecond)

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
		// `make crash-canary` looks for this message.
		if len(got)%crashBatch != 0 {
			t.Fatalf("round %d: %d events survived, which is not a whole number of "+
				"batches of %d — a transaction committed part of itself",
				round, len(got), crashBatch)
		}

		// Every batch the child said it had stored is on disk. The batch check
		// above makes len(got) a multiple of crashBatch, so batch acked is
		// there exactly when its last event, (acked+1)*crashBatch-1, is.
		// `make crash-canary` looks for this message, and for the one above.
		if acked >= 0 && (acked+1)*crashBatch > len(got) {
			t.Fatalf("round %d: batch %d was acknowledged and is not on disk "+
				"(%d events stored) — the store answered before it wrote",
				round, acked, len(got))
		}
		// And the other way, by at most one: the last batch on disk may have
		// been committed just before the kill and never announced, and no
		// batch before it. More than one behind means the announcements are
		// not reaching this test, and the check above is passing by saying
		// nothing.
		if last := len(got)/crashBatch - 1; last-acked > 1 {
			t.Fatalf("round %d: batches up to %d are on disk and the last one announced is %d "+
				"— the writer's announcements are not reaching the test", round, last, acked)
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
		t.Logf("round %d: events %d to %d added, %d in all; the last batch announced, %d",
			round, start, max, len(got), acked)
		highest = max
	}
}

// A writer that died of its own error before the kill passed its round: on
// macOS and Linux killing a process that has already exited succeeds, and
// nothing looked at how it had ended, so the round was judged on whatever it
// had stored by then. Found by the verifier on 21 Nov 2026.
func TestAWriterThatStopsByItselfFailsTheRound(t *testing.T) {
	if testing.Short() {
		t.Skip("spawns a process")
	}
	t.Setenv(childExitAfter, "3")
	_, err := runWriter(t.TempDir()+"/outbox.db", 0, 2*time.Second)
	if err == nil || !strings.Contains(err.Error(), "exited by itself") {
		t.Errorf("runWriter = %v, want an error saying the writer exited by itself", err)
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
