package main

import (
	"encoding/json"
	"fmt"
	"strconv"
	"testing"
	"time"
)

func hms(h, m, s int) time.Duration {
	return time.Duration(h)*time.Hour + time.Duration(m)*time.Minute + time.Duration(s)*time.Second
}

func TestParseTimeOfDay(t *testing.T) {
	for _, c := range []struct {
		in   string
		want time.Duration
		bad  bool
	}{
		{in: "13:11:04", want: hms(13, 11, 4)},
		{in: "13:11:04.123", want: hms(13, 11, 4) + 123*time.Millisecond},
		{in: "00:00:00", want: 0},
		{in: "23:59:59.999", want: hms(23, 59, 59) + 999*time.Millisecond},
		{in: " 09:05:00 ", want: hms(9, 5, 0)},
		{in: "", bad: true},
		{in: "13:11", bad: true},
		{in: "24:00:00", bad: true},
		{in: "13:60:00", bad: true},
		{in: "13:11:60", bad: true},
		{in: "aa:bb:cc", bad: true},
	} {
		got, err := parseTimeOfDay(c.in)
		if c.bad {
			if err == nil {
				t.Errorf("%q: wanted an error, got %s", c.in, got)
			}
			continue
		}
		if err != nil {
			t.Errorf("%q: %v", c.in, err)
			continue
		}
		if got != c.want {
			t.Errorf("%q: got %s, want %s", c.in, got, c.want)
		}
	}
}

// The case that makes elapsed something other than subtraction. A night race
// starting at 22:00 and finishing at 01:30 must not give a runner minus twenty
// and a half hours.
func TestElapsedAcrossMidnight(t *testing.T) {
	if got, want := elapsed(hms(22, 0, 0), hms(1, 30, 0)), hms(3, 30, 0); got != want {
		t.Errorf("across midnight: got %s, want %s", got, want)
	}
	if got, want := elapsed(hms(9, 0, 0), hms(11, 30, 0)), hms(2, 30, 0); got != want {
		t.Errorf("ordinary: got %s, want %s", got, want)
	}
}

func demoRace(gun time.Duration) *race {
	return newRace("Test Race", []string{"START", "5KM", "FINISH"}, gun,
		map[string]entrant{"41": {Bib: "41", Name: "A. Nordli", Category: "M35"}})
}

func cross(id, bib, mat string, at time.Duration) crossing {
	return crossing{ID: id, Bib: bib, Location: mat, TimeOfDay: at, Received: time.Now()}
}

// At-least-once delivery is the design, so the same passing arrives again after
// any reconnection. Counting it twice would show a runner crossing twice and
// look like a bug in the agent, which it would not be.
func TestTheSamePassingTwiceIsOneCrossing(t *testing.T) {
	r := demoRace(0)

	if !r.add(cross("id-a", "41", "START", hms(9, 0, 0))) {
		t.Fatal("the first one was not new")
	}
	if r.add(cross("id-a", "41", "START", hms(9, 0, 0))) {
		t.Error("the same id was accepted a second time")
	}
	if r.total != 1 {
		t.Errorf("total is %d, want 1", r.total)
	}
	if n := len(r.recent); n != 1 {
		t.Errorf("the ticker has %d entries, want 1", n)
	}
}

// The demo this program exists for: the agent holds passings during an outage
// and delivers them in a burst, in which a FINISH can be handled before the
// 5KM in front of it. Standings must not depend on arrival order.
func TestOutOfOrderArrivalStillRanks(t *testing.T) {
	forwards := demoRace(0)
	for _, c := range []crossing{
		cross("a", "41", "START", hms(9, 0, 0)),
		cross("b", "41", "5KM", hms(9, 17, 0)),
		cross("c", "41", "FINISH", hms(9, 40, 0)),
	} {
		forwards.add(c)
	}

	backwards := demoRace(0)
	for _, c := range []crossing{
		cross("c", "41", "FINISH", hms(9, 40, 0)),
		cross("b", "41", "5KM", hms(9, 17, 0)),
		cross("a", "41", "START", hms(9, 0, 0)),
	} {
		backwards.add(c)
	}

	f, b := forwards.standings(0), backwards.standings(0)
	if len(f) != 1 || len(b) != 1 {
		t.Fatalf("rows: forwards %d, backwards %d", len(f), len(b))
	}
	for i := range f[0].Splits {
		if f[0].Splits[i] != b[0].Splits[i] {
			t.Errorf("split %d differs by arrival order: %q vs %q",
				i, f[0].Splits[i], b[0].Splits[i])
		}
	}
	if got := f[0].Splits[2]; got != "40:00" {
		t.Errorf("finish split is %q, want 40:00", got)
	}
	if !f[0].Finished {
		t.Error("a runner with a FINISH crossing is not marked finished")
	}
}

// Chip time, not gun time, for anyone who crossed the start mat. A runner
// eight minutes back in the field did not take eight minutes longer.
func TestChipTimeBeatsGunTime(t *testing.T) {
	r := demoRace(hms(9, 0, 0)) // gun at 09:00
	r.add(cross("a", "41", "START", hms(9, 8, 0)))
	r.add(cross("b", "41", "FINISH", hms(9, 48, 0)))

	got := r.standings(0)[0].Splits[2]
	if got != "40:00" {
		t.Errorf("finish split is %q, want 40:00 measured from their own start", got)
	}
}

// And the gun for anyone who has no start crossing, because a missed start mat
// must not leave a runner with no times at all.
func TestGunTimeWhenThereIsNoStartCrossing(t *testing.T) {
	r := demoRace(hms(9, 0, 0))
	r.add(cross("b", "41", "FINISH", hms(9, 45, 0)))

	got := r.standings(0)[0].Splits[2]
	if got != "45:00" {
		t.Errorf("finish split is %q, want 45:00 measured from the gun", got)
	}
}

// Furthest along first, and among equals the fastest. Most of the field has
// not finished, so finish time cannot be the sort key.
func TestFurthestAlongRanksFirst(t *testing.T) {
	r := demoRace(hms(9, 0, 0))
	r.add(cross("a1", "41", "FINISH", hms(9, 50, 0))) // finished, slow
	r.add(cross("b1", "52", "5KM", hms(9, 15, 0)))    // still running, fast
	r.add(cross("c1", "77", "5KM", hms(9, 14, 0)))    // still running, faster

	got := r.standings(0)
	if len(got) != 3 {
		t.Fatalf("%d rows", len(got))
	}
	if got[0].Bib != "41" {
		t.Errorf("rank 1 is bib %s, want 41 — the one furthest along", got[0].Bib)
	}
	if got[1].Bib != "77" || got[2].Bib != "52" {
		t.Errorf("ranks 2 and 3 are %s, %s; want 77 then 52", got[1].Bib, got[2].Bib)
	}
	for i, s := range got {
		if s.Rank != i+1 {
			t.Errorf("row %d has rank %d", i, s.Rank)
		}
	}
}

// The start list is the results site's own information. The wire does not
// carry it, so a bib nobody entered still has to render.
func TestTheNameComesFromTheStartListOrTheBib(t *testing.T) {
	r := demoRace(0)
	r.add(cross("a", "41", "START", hms(9, 0, 0)))
	r.add(cross("b", "999", "START", hms(9, 0, 0)))

	byBib := map[string]standing{}
	for _, s := range r.standings(0) {
		byBib[s.Bib] = s
	}
	if got := byBib["41"].Name; got != "A. Nordli" {
		t.Errorf("bib 41 is %q, want the start list's name", got)
	}
	if got := byBib["999"].Name; got != "Bib 999" {
		t.Errorf("an unknown bib is %q, want a readable fallback", got)
	}
}

func TestFormatting(t *testing.T) {
	for _, c := range []struct {
		d    time.Duration
		want string
	}{
		{hms(0, 40, 0), "40:00"},
		{hms(1, 2, 3), "1:02:03"},
		{hms(0, 0, 7), "0:07"},
		{-time.Second, "0:00"},
	} {
		if got := formatElapsed(c.d); got != c.want {
			t.Errorf("formatElapsed(%s) = %q, want %q", c.d, got, c.want)
		}
	}
	if got := formatClock(hms(13, 11, 4)); got != "13:11:04" {
		t.Errorf("formatClock = %q", got)
	}
}

// The page reads these key names and nothing tells it when they change.
//
// Written after they did: standing had no json tags at all, so it marshalled
// Rank and Splits while page.html read rank and splits. Everything compiled,
// every other test passed, and the board rendered an empty table — a failure
// with no error anywhere in it, found only by looking at the page.
func TestTheSnapshotCarriesTheKeysThePageReads(t *testing.T) {
	r := demoRace(hms(9, 0, 0))
	r.add(cross("a", "41", "START", hms(9, 0, 0)))
	r.add(cross("b", "41", "FINISH", hms(9, 40, 0)))

	body, err := json.Marshal(r.snapshot())
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}

	var got map[string]any
	if err := json.Unmarshal(body, &got); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	for _, k := range []string{"race", "mats", "runners", "passings", "finished", "recent"} {
		if _, ok := got[k]; !ok {
			t.Errorf("snapshot has no %q: %s", k, body)
		}
	}
	// The table is deliberately not in here any more; it comes from rows().
	if _, present := got["leaders"]; present {
		t.Error("the snapshot is carrying the table again")
	}

	rows, _ := r.rows("", 0, 10)
	rowBody, err := json.Marshal(rows)
	if err != nil {
		t.Fatalf("marshal rows: %v", err)
	}
	var asAny []map[string]any
	if err := json.Unmarshal(rowBody, &asAny); err != nil {
		t.Fatalf("unmarshal rows: %v", err)
	}
	if len(asAny) != 1 {
		t.Fatalf("%d rows", len(asAny))
	}
	for _, k := range []string{"rank", "bib", "name", "category", "chip", "splits", "finished"} {
		if _, ok := asAny[0][k]; !ok {
			t.Errorf("a table row has no %q: %v", k, asAny[0])
		}
	}

	recent, _ := got["recent"].([]any)
	if len(recent) == 0 {
		t.Fatal("recent is empty")
	}
	tick, _ := recent[0].(map[string]any)
	for _, k := range []string{"bib", "name", "location", "elapsed", "clock"} {
		if _, ok := tick[k]; !ok {
			t.Errorf("a ticker line has no %q: %v", k, tick)
		}
	}
}

// field builds a race with n runners who all finish, fastest first by bib.
func field(n int) *race {
	ents := map[string]entrant{}
	for i := 1; i <= n; i++ {
		bib := strconv.Itoa(i)
		ents[bib] = entrant{Bib: bib, Name: "Runner " + bib, Category: "M20"}
	}
	r := newRace("Test", []string{"START", "5KM", "FINISH"}, 0, ents)
	for i := 1; i <= n; i++ {
		bib := strconv.Itoa(i)
		r.add(crossing{ID: bib + "s", Bib: bib, Chip: "chip" + bib,
			Location: "START", TimeOfDay: hms(9, 0, 0)})
		r.add(crossing{ID: bib + "f", Bib: bib, Chip: "chip" + bib,
			Location: "FINISH", TimeOfDay: hms(9, 30, 0) + time.Duration(i)*time.Second})
	}
	return r
}

// Paging walks the whole field and never repeats or skips a runner.
func TestPagingCoversEveryoneExactlyOnce(t *testing.T) {
	r := field(120)

	seen := map[string]int{}
	for offset := 0; ; offset += 25 {
		got, total := r.rows("", offset, 25)
		if total != 120 {
			t.Fatalf("total is %d, want 120", total)
		}
		if len(got) == 0 {
			break
		}
		for _, s := range got {
			seen[s.Bib]++
		}
	}
	if len(seen) != 120 {
		t.Errorf("paging saw %d distinct runners, want 120", len(seen))
	}
	for bib, n := range seen {
		if n != 1 {
			t.Errorf("bib %s appeared %d times", bib, n)
		}
	}
}

// Ranks are the whole field's ranks, on every page. A second page numbered
// from 1 again would tell somebody in 30th place that they are winning.
func TestRanksAreGlobalOnEveryPage(t *testing.T) {
	r := field(60)

	second, _ := r.rows("", 25, 25)
	if len(second) != 25 {
		t.Fatalf("%d rows on the second page", len(second))
	}
	if second[0].Rank != 26 {
		t.Errorf("the second page starts at rank %d, want 26", second[0].Rank)
	}
}

// And the same rule under a filter: order, then filter, then window. Ranking
// after filtering would number three search results 1, 2, 3.
func TestSearchKeepsTheGlobalRank(t *testing.T) {
	r := field(60)

	got, total := r.rows("Runner 40", 0, 50)
	if total != 1 || len(got) != 1 {
		t.Fatalf("total %d, rows %d", total, len(got))
	}
	if got[0].Rank != 40 {
		t.Errorf("bib 40 is shown at rank %d, want its place in the whole field (40)", got[0].Rank)
	}
}

func TestSearchMatchesBibNameChipAndCategory(t *testing.T) {
	r := field(30)

	for _, c := range []struct {
		q    string
		want int
		note string
	}{
		// One box across three fields means a digit is a wide net, and that is
		// the intended behaviour: bib 7 by prefix, and Runner 7 / 17 / 27
		// because their names and chips contain a 7. Somebody hunting a
		// specific runner types more.
		{q: "7", want: 3, note: "a digit reaches bib, name and chip"},
		{q: "27", want: 1, note: "more digits, one runner"},
		{q: "runner 12", want: 1, note: "name, case-insensitive"},
		{q: "RUNNER 12", want: 1, note: "name, upper case"},
		{q: "chip19", want: 1, note: "the transponder"},
		{q: "M20", want: 30, note: "category, exact"},
		{q: "m20", want: 30, note: "category, any case"},
		{q: "nobody", want: 0, note: "no match"},
		{q: "   ", want: 30, note: "blank is not a filter"},
	} {
		_, total := r.rows(c.q, 0, 100)
		if total != c.want {
			t.Errorf("%q (%s): %d matches, want %d", c.q, c.note, total, c.want)
		}
	}
}

// A page open past the end of a narrowed result must come back empty rather
// than panic — which is what happens the moment somebody types in the search
// box while looking at page four.
func TestAnOffsetPastTheEndIsEmptyNotFatal(t *testing.T) {
	r := field(10)

	got, total := r.rows("", 500, 25)
	if len(got) != 0 {
		t.Errorf("%d rows past the end", len(got))
	}
	if total != 10 {
		t.Errorf("total is %d, want 10 even when the window is past the end", total)
	}
	// A negative offset is clamped to the start, so this is the whole ten-
	// runner field rather than an empty window or a panic.
	if got, _ := r.rows("", -5, 25); len(got) != 10 {
		t.Errorf("a negative offset gave %d rows, want the first page of 10", len(got))
	}
}

// realField numbers runners the way fakefeed does: bib 41+i, chip %07d of
// 1000+i. The overlap between the two ranges is the whole point — it is what
// made the first version of the search wrong.
func realField(n int) *race {
	ents := map[string]entrant{}
	r := newRace("Test", []string{"START", "FINISH"}, 0, ents)
	for i := 0; i < n; i++ {
		bib := strconv.Itoa(41 + i)
		ents[bib] = entrant{Bib: bib, Name: "R. Runner", Category: "M20"}
		r.add(crossing{ID: bib + "s", Bib: bib, Chip: fmt.Sprintf("%07d", 1000+i),
			Location: "START", TimeOfDay: hms(9, 0, 0)})
	}
	return r
}

// The bug a reader of the page found: searching a bib returned a second runner
// whose transponder happened to contain those digits.
//
// Chip 0001354 belongs to bib 395. Under a substring match, "354" returned both
// 354 and 395 — and "35" returned twenty-four people, most of them for no
// reason a human would accept.
func TestABibSearchDoesNotDragInChipsThatContainIt(t *testing.T) {
	r := realField(400)

	got, total := r.rows("354", 0, 50)
	if total != 1 {
		bibs := make([]string, 0, len(got))
		for _, s := range got {
			bibs = append(bibs, s.Bib+"/"+s.Chip)
		}
		t.Errorf(`searching "354" found %d runners (%v), want only bib 354`, total, bibs)
	}
	if total == 1 && got[0].Bib != "354" {
		t.Errorf(`searching "354" found bib %s`, got[0].Bib)
	}

	// Two digits should still find the bibs that start with them — that is a
	// useful thing to be able to do — and nothing else. Bibs 350-359 is ten.
	if _, total := r.rows("35", 0, 100); total != 10 {
		t.Errorf(`searching "35" found %d runners, want the 10 bibs beginning 35`, total)
	}
}

// And the chip is still findable, written either way round.
func TestAChipIsFoundWithOrWithoutItsLeadingZeros(t *testing.T) {
	r := realField(400)

	for _, q := range []string{"0001354", "1354"} {
		got, total := r.rows(q, 0, 50)
		if total != 1 {
			t.Errorf("%q found %d runners, want 1", q, total)
			continue
		}
		if got[0].Chip != "0001354" {
			t.Errorf("%q found chip %s", q, got[0].Chip)
		}
	}
}

func TestTrimZeros(t *testing.T) {
	for _, c := range []struct{ in, want string }{
		{"0001354", "1354"},
		{"1354", "1354"},
		{" 0001354 ", "1354"},
		{"0000000", "0"},
		{"0", "0"},
		{"", ""},
	} {
		if got := trimZeros(c.in); got != c.want {
			t.Errorf("trimZeros(%q) = %q, want %q", c.in, got, c.want)
		}
	}
}

func TestFormatLag(t *testing.T) {
	for _, c := range []struct {
		d    time.Duration
		want string
		note string
	}{
		{0, "", "a prompt delivery says nothing"},
		{900 * time.Millisecond, "", "under the threshold"},
		{-30 * time.Second, "", "clock skew is swallowed rather than shown as negative"},
		{2 * time.Second, "0:02", "at the threshold"},
		{22 * time.Minute, "22:00", "an outage"},
		{hms(1, 5, 30), "1:05:30", "a long one"},
	} {
		if got := formatLag(c.d); got != c.want {
			t.Errorf("formatLag(%s) = %q, want %q (%s)", c.d, got, c.want, c.note)
		}
	}
}

// The lag reaches the page: on the ticker line and in the header.
//
// The header one is separate because during an outage it is the single number
// that says what is happening, and it has to be readable from across a room
// rather than found in a list.
func TestTheLagReachesTheSnapshot(t *testing.T) {
	r := demoRace(hms(9, 0, 0))

	// Two crossings: one prompt, one that spent twenty minutes in the outbox.
	prompt := cross("a", "41", "START", hms(9, 0, 0))
	prompt.Lag = 50 * time.Millisecond
	r.add(prompt)

	late := cross("b", "41", "FINISH", hms(9, 40, 0))
	late.Lag = 20 * time.Minute
	r.add(late)

	s := r.snapshot()
	if s.Lag != "20:00" {
		t.Errorf("the header lag is %q, want the worst in the window (20:00)", s.Lag)
	}
	if len(s.Recent) != 2 {
		t.Fatalf("%d ticker lines", len(s.Recent))
	}
	// Newest first.
	if s.Recent[0].Lag != "20:00" {
		t.Errorf("the newest line reports lag %q, want 20:00", s.Recent[0].Lag)
	}
	if s.Recent[1].Lag != "" {
		t.Errorf("a prompt delivery reports lag %q, want nothing", s.Recent[1].Lag)
	}
	// And the crossing time is carried regardless, because that is the one
	// time in here that is about the runner.
	if s.Recent[0].Clock != "09:40:00" {
		t.Errorf("the crossing clock is %q, want 09:40:00", s.Recent[0].Clock)
	}
}

// The header lag survives the recovery, which the first version did not.
//
// Measured, not guessed: a forty-second outage left no trace on the page by the
// time it was looked at, because the header reported the *newest* lag and the
// newest passing is prompt again within a second of the connection returning.
// The worst of the retained window stays up while the evidence is still on
// screen, and decays as the ticker turns over.
func TestTheHeaderLagOutlivesTheRecovery(t *testing.T) {
	r := demoRace(hms(9, 0, 0))

	late := cross("late", "41", "START", hms(9, 0, 0))
	late.Lag = 40 * time.Second
	r.add(late)

	// Everything after it arrives promptly, as it does the moment a connection
	// comes back.
	for i := 0; i < 5; i++ {
		c := cross(fmt.Sprintf("p%d", i), "41", "5KM", hms(9, 20, 0)+time.Duration(i)*time.Second)
		c.Lag = 10 * time.Millisecond
		r.add(c)
	}

	if got := r.snapshot().Lag; got != "0:40" {
		t.Errorf("after five prompt deliveries the header reports %q, want the outage still visible at 0:40", got)
	}

	// Until the slow one falls out of the ticker, at which point it is gone
	// from the page and should be gone from the header too.
	for i := 0; i < r.maxRecent; i++ {
		c := cross(fmt.Sprintf("q%d", i), "41", "10KM", hms(10, 0, 0)+time.Duration(i)*time.Second)
		c.Lag = 10 * time.Millisecond
		r.add(c)
	}
	if got := r.snapshot().Lag; got != "" {
		t.Errorf("the header still reports %q after the slow passing left the ticker", got)
	}
}
