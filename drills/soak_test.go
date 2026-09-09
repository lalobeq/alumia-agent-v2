//go:build drill

package drills

import (
	"encoding/json"
	"flag"
	"fmt"
	"math/rand/v2"
	"net/http"
	"os"
	"os/exec"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"
)

// soakFor is how long to keep breaking things. Zero — the default — skips the
// soak entirely, so `make drill` stays a half-minute suite and this runs only
// when somebody asks for it.
var (
	soakFor  = flag.Duration("soak", 0, "how long to run the soak for, e.g. -soak=4h")
	soakSeed = flag.Uint64("soak-seed", 0, "0 picks one and prints it")
)

// The two ways this can be broken, drawn at random.
//
// Faults are named for what happens rather than for what should survive it,
// because the whole exercise is watching which of the two the program picks.
//
// They are built from a struct rather than from format strings. They were
// templates with a %d in them, and `{"mode":"401"}` had no %d — so Sprintf
// produced `{"mode":"401"}%!(EXTRA int=3)`, which json.Decode reads as valid
// (it stops at the end of the first value and ignores the rest), leaving
// remaining at 0, which fault.validate() turns into "until cleared". One fault
// in five was silently permanent, the endpoint answered 200, and the only
// symptom was long dead stretches in an unattended run. A struct cannot do
// that.
type serverFault struct {
	Mode    string `json:"mode"`
	Left    int    `json:"remaining,omitempty"`
	DelayMS int    `json:"delay_ms,omitempty"`
}

func (f serverFault) body(t *testing.T) string {
	t.Helper()
	b, err := json.Marshal(f)
	if err != nil {
		t.Fatalf("encoding a fault: %v", err)
	}
	return string(b)
}

// 400 is deliberately absent, and its absence is the point.
//
// A 400 is not a transient failure: it is the server saying these particular
// events are bad, and the agent is right to bisect and quarantine one. In a
// soak the events are fine and the server is lying because we told it to, so
// including it would mean asserting that nothing is lost while injecting the
// one fault that loses something on purpose. The first run of this soak did
// exactly that and failed in thirty-five seconds, which is the contradiction
// working as a test rather than the agent misbehaving.
//
// Quarantine has its own drill instead, where the loss is the expected result.
func randomServerFault(r *rand.Rand) serverFault {
	left := 1 + r.IntN(6)
	switch r.IntN(5) {
	case 0:
		return serverFault{Mode: "500", Left: left}
	case 1:
		return serverFault{Mode: "429", Left: left}
	case 2:
		return serverFault{Mode: "slow", Left: left, DelayMS: 2500}
	case 3:
		return serverFault{Mode: "hang", Left: left, DelayMS: 1500}
	default:
		return serverFault{Mode: "401", Left: left}
	}
}

var feedFaults = []string{"", "", "garbage", "split", "duplicate", "unknown", "drop", "halfclose"}

// A soak that never actually breaks anything is four hours of a quiet race and
// a green light, so it counts what it did and refuses to pass on too little.
type tally struct {
	races        int
	serverFaults int
	feedFaults   int
	restarts     int
	kills        int
	rerun        int
}

func (t tally) String() string {
	return fmt.Sprintf("%d races, %d server faults, %d feed faults, %d restarts, %d kills, %d re-runs",
		t.races, t.serverFaults, t.feedFaults, t.restarts, t.kills, t.rerun)
}

// TestSoak breaks both ends at random for as long as it is given, checking the
// invariants continuously and reconciling by set difference at the end.
//
// Continuously matters more than it sounds. Four hours in, "the sets differ by
// three" says nothing about when or why; a check after every step stops at the
// first violation with the state that produced it still on screen.
func TestSoak(t *testing.T) {
	if *soakFor <= 0 {
		t.Skip("not soaking; pass -soak=4h (or any duration) to run this")
	}

	seed := *soakSeed
	if seed == 0 {
		seed = uint64(time.Now().UnixNano())
	}
	// Printed, because a fault sequence nobody can reproduce is a failure
	// nobody can debug — and the printing is only worth anything because each
	// step draws from its own generator, seeded from the run's seed and the
	// step number.
	//
	// One generator for the whole run does not survive being replayed: the loop
	// is bounded by wall-clock time, so a second run performs a different
	// number of steps, and because a step consumes a variable number of draws
	// the sequences diverge from the first difference onward. Per-step
	// generators make step 412 the same step 412 whatever happened before it,
	// which is what the seed was always supposed to mean.
	t.Logf("soaking for %s with seed %d", *soakFor, seed)

	w := newWorld(t)

	// Once, before anything is broken. If the page never answered at all, the
	// invariant below would report a dead agent for the whole run when what
	// actually happened is that its status port was taken.
	if !statusAnswers(w) {
		t.Fatalf("the status page never answered at %s; the soak cannot tell a dead "+
			"agent from a page that never bound", w.statusURL)
	}

	var n tally

	deadline := time.Now().Add(*soakFor)
	lastReport := time.Now()
	samples := []sample{take(t, w)}

	for step := 0; time.Now().Before(deadline); step++ {
		r := rand.New(rand.NewPCG(seed, uint64(step)))

		switch pick := r.IntN(100); {
		case pick < 55:
			n.races++
			soakRace(t, w, r, &n)

		case pick < 80:
			n.serverFaults++
			w.fault(t, randomServerFault(r).body(t))

		case pick < 88:
			// Clearing is drawn as often as it is because a soak that only ever
			// breaks things spends most of its time in an outage, which is not
			// where the interesting bugs are.
			w.fault(t, serverFault{}.body(t))

		case pick < 95:
			n.restarts++
			w.stopAgent()
			w.startAgent()

		default:
			n.kills++
			w.killAgent()
			w.startAgent()
		}

		checkInvariants(t, w, n)

		if time.Since(lastReport) > 30*time.Second {
			x := take(t, w)
			samples = append(samples, x)
			t.Logf("%s left · step %d · %s · outbox %+v · %d goroutines · %d KB rss",
				time.Until(deadline).Round(time.Second), step, n, w.counts(t),
				x.goroutines, x.rssKB)
			lastReport = time.Now()
		}
	}

	// Quiet first. Reconciling while a fault is still in force measures timing
	// rather than agreement.
	w.fault(t, serverFault{}.body(t))
	settleSoak(t, w)

	// Again, after the dust settles. checkInvariants stops running when the
	// loop does, and reconcile excludes quarantined rows from the outbox side —
	// so a quarantine during the final drain would vanish from both sets and be
	// reported as a clean run.
	if o := w.counts(t); o.Quarantined != 0 {
		t.Errorf("%d passings were quarantined during the final drain: %+v", o.Quarantined, o)
	}

	reconcile(t, w)

	// Taken last, once everything is quiet: a goroutine count read mid-race
	// counts the race, and what a long run is for is what does not go away.
	samples = append(samples, take(t, w))
	reportDrift(t, samples)

	t.Logf("soak finished: %s", n)
	if n.races < 2 || n.serverFaults < 1 {
		t.Errorf("the soak barely did anything (%s); it would have passed on a broken "+
			"fault picker", n)
	}
}

// soakRace plays one race, sometimes with a fault on the feed side.
//
// A feed fault that ends the session — drop, halfclose — leaves passings the
// exporter never delivered, which real Timing & Scoring would send again on
// reconnecting and fakefeed does not. So the same race is replayed without the
// fault, and content-derived identity makes the second run cost nothing: the
// passings that did arrive are recognised, and the ones that did not, arrive.
func soakRace(t *testing.T, w *world, r *rand.Rand, n *tally) {
	t.Helper()

	runners := 5 + r.IntN(20)
	mats := []string{"5KM", "5KM,10KM", "5KM,10KM,FINISH"}[r.IntN(3)]
	seed := fmt.Sprint(r.Uint64())
	fault := feedFaults[r.IntN(len(feedFaults))]

	args := []string{"-seed", seed}
	if fault != "" {
		n.feedFaults++
		args = append(args, "-faults", fault, "-fault-after", fmt.Sprint(1+r.IntN(4)))
	}
	w.feed(t, runners, mats, args...)

	if fault == "drop" || fault == "halfclose" {
		n.rerun++
		w.feed(t, runners, mats, "-seed", seed)
	}
}

// checkInvariants are the things that must be true no matter what was just
// broken. They are cheap, so they run after every step.
func checkInvariants(t *testing.T, w *world, n tally) {
	t.Helper()

	// Nothing should ever be quarantined. devserver refuses a Passing with no
	// chip code and fakefeed always sends one, and no fault this soak injects
	// says anything about the data — so a quarantine here means the agent
	// discarded something it should have kept.
	if o := w.counts(t); o.Quarantined != 0 {
		t.Fatalf("%d passings quarantined after %s; outbox %+v", o.Quarantined, n, o)
	}

	// The agent answers. Checked only because it answered once at the start:
	// a status page that cannot bind is a line in the log and not a reason for
	// the agent to stop, so treating silence as death without that first
	// confirmation would blame the agent for a harness port clash.
	if !statusAnswers(w) {
		t.Fatalf("the agent stopped answering after %s", n)
	}
}

// statusClient has a timeout because a hang is the interesting result here, not
// an excuse to wait. http.DefaultClient has none, so the liveness check could
// block forever on exactly the failure it exists to detect — and with -timeout
// 24h on the soak, a four-hour run would have hung for a day and then reported
// a panic instead of "the agent stopped answering".
var statusClient = &http.Client{Timeout: 5 * time.Second}

func statusAnswers(w *world) bool {
	resp, err := statusClient.Get(w.statusURL + "/api/status")
	if err != nil {
		return false
	}
	defer resp.Body.Close()
	return resp.StatusCode == http.StatusOK
}

// settleSoak waits for the agent to hand over everything it is holding.
func settleSoak(t *testing.T, w *world) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Minute)
	for time.Now().Before(deadline) {
		if o := w.counts(t); o.Pending == 0 {
			// Twice, a moment apart: a queue that is empty because a drain is
			// mid-flight is not the same as a queue that is done.
			time.Sleep(500 * time.Millisecond)
			if w.counts(t).Pending == 0 {
				return
			}
		}
		time.Sleep(250 * time.Millisecond)
	}
	t.Fatalf("the outbox never drained: %+v, server %+v", w.counts(t), w.stats(t))
}

// reconcile compares what each side holds by identity, not by counting.
//
// Two counts can agree while both sides hold different events — the same number
// of passings, and not the same passings — which is the whole reason this is a
// set difference. It is also why the ids come from the outbox's own rows and
// the server's own store rather than from anything either of them reports about
// itself.
func reconcile(t *testing.T, w *world) {
	t.Helper()

	mine := outboxIDs(t, w)
	theirs := serverIDs(t, w)

	var missing, extra []string
	for id := range mine {
		if !theirs[id] {
			missing = append(missing, id)
		}
	}
	for id := range theirs {
		if !mine[id] {
			extra = append(extra, id)
		}
	}
	sort.Strings(missing)
	sort.Strings(extra)

	if len(mine) == 0 {
		t.Fatalf("the outbox is empty, so there is nothing to reconcile")
	}
	if len(missing) > 0 {
		t.Errorf("%d passings the agent holds never reached the server; first few: %v",
			len(missing), first(missing, 5))
	}
	if len(extra) > 0 {
		t.Errorf("%d events the server holds are not in the outbox; first few: %v",
			len(extra), first(extra, 5))
	}
	if len(missing) == 0 && len(extra) == 0 {
		t.Logf("reconciled: %d passings, both sides, by identity", len(mine))
	}
}

func first(s []string, n int) []string {
	if len(s) < n {
		return s
	}
	return s[:n]
}

func outboxIDs(t *testing.T, w *world) map[string]bool {
	t.Helper()
	db := openOutbox(t, w)

	// Quarantined rows are excluded on purpose: they are events the agent has
	// decided it will never send, so the server not having them is correct
	// rather than a discrepancy. checkInvariants asserts there are none.
	rows, err := db.Query(`SELECT id FROM events WHERE quarantined_at IS NULL`)
	if err != nil {
		t.Fatalf("reading the outbox: %v", err)
	}
	defer rows.Close()

	out := map[string]bool{}
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			t.Fatalf("scanning: %v", err)
		}
		out[id] = true
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("reading the outbox: %v", err)
	}
	return out
}

func serverIDs(t *testing.T, w *world) map[string]bool {
	t.Helper()
	resp, err := http.Get(w.boardURL + "/api/ids")
	if err != nil {
		t.Fatalf("asking the server what it holds: %v", err)
	}
	defer resp.Body.Close()

	var got struct {
		IDs []string `json:"ids"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&got); err != nil {
		t.Fatalf("decoding: %v", err)
	}
	out := make(map[string]bool, len(got.IDs))
	for _, id := range got.IDs {
		out[id] = true
	}
	return out
}

// sample is one reading of what a long run is actually for.
//
// A four-hour soak that only asserts "nothing was lost" answers a question a
// ninety-second one already answered. What only a long run can show is drift:
// a goroutine that is never finishing, memory that never comes back, a database
// that gets slower as it grows.
type sample struct {
	at         time.Time
	goroutines int
	rssKB      int
	outboxKB   int64
	countsFor  time.Duration
}

// take reads everything measurable from outside the agent, plus the one thing
// that is not — the goroutine count, which the status page reports for exactly
// this reason.
func take(t *testing.T, w *world) sample {
	t.Helper()

	began := time.Now()
	_ = w.counts(t)
	s := sample{at: began, countsFor: time.Since(began)}

	if v, err := statusOf(w); err == nil {
		s.goroutines = v.Goroutines
	}
	if fi, err := os.Stat(w.outbox); err == nil {
		s.outboxKB = fi.Size() / 1024
	}
	s.rssKB = rss(w.agent)
	return s
}

// rss asks the operating system, because nothing inside the agent should have
// to report its own memory. ps is not pretty and it is portable enough for the
// two systems this is ever run on.
func rss(p *proc) int {
	if p == nil || p.cmd.Process == nil {
		return 0
	}
	out, err := exec.Command("ps", "-o", "rss=", "-p", fmt.Sprint(p.cmd.Process.Pid)).Output()
	if err != nil {
		return 0
	}
	n, err := strconv.Atoi(strings.TrimSpace(string(out)))
	if err != nil {
		return 0
	}
	return n
}

func statusOf(w *world) (statusReading, error) {
	var v statusReading
	resp, err := statusClient.Get(w.statusURL + "/api/status")
	if err != nil {
		return v, err
	}
	defer resp.Body.Close()
	return v, json.NewDecoder(resp.Body).Decode(&v)
}

type statusReading struct {
	State      string `json:"state"`
	Goroutines int    `json:"goroutines"`
	Pending    int    `json:"pending"`
}

// drift reports what the samples did, and fails on the egregious rather than
// the suspicious.
//
// A tight threshold on a machine also running the tests would be a flaky test,
// which is worse than no test. These ceilings are far above anything healthy —
// the agent caps connections at 64 and has a handful of fixed goroutines — so
// crossing one is a leak and not a busy afternoon. The numbers are printed
// either way, because the trend is the thing a person should read.
func reportDrift(t *testing.T, s []sample) {
	t.Helper()
	if len(s) < 2 {
		t.Logf("only %d samples; nothing to say about drift", len(s))
		return
	}

	first, last := s[0], s[len(s)-1]
	maxG, maxRSS := 0, 0
	var slowest time.Duration
	for _, x := range s {
		maxG = max(maxG, x.goroutines)
		maxRSS = max(maxRSS, x.rssKB)
		slowest = max(slowest, x.countsFor)
	}

	t.Logf("drift over %s and %d samples:", last.at.Sub(first.at).Round(time.Second), len(s))
	t.Logf("  goroutines %d → %d (peak %d)", first.goroutines, last.goroutines, maxG)
	t.Logf("  agent rss  %d KB → %d KB (peak %d KB)", first.rssKB, last.rssKB, maxRSS)
	t.Logf("  outbox     %d KB → %d KB", first.outboxKB, last.outboxKB)
	t.Logf("  slowest outbox read %s", slowest.Round(time.Millisecond))

	if maxG > 500 {
		t.Errorf("%d goroutines at peak; the connection cap is 64, so this is a leak", maxG)
	}
	if maxRSS > 512<<10 {
		t.Errorf("%d KB resident at peak", maxRSS)
	}
	if slowest > 10*time.Second {
		t.Errorf("an outbox read took %s; the database is not keeping up", slowest)
	}
}
