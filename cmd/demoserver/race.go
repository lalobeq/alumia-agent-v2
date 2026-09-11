package main

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// This file is the model, and it has no HTTP in it on purpose. Turning a stream
// of passings into standings is the only part of this program with any judgment
// in it; everything else is transport and presentation. Kept separate, it can be
// tested without a socket and read without one.

// entrant is who a bib belongs to.
//
// The timing system does not know this and cannot. It reports transponders
// crossing mats; who is carrying transponder 0001011 is the results site's own
// information, entered when someone signed up. The wire has an "n" field, but it
// carries whatever Timing & Scoring was configured with — often the bib again,
// or nothing.
type entrant struct {
	Bib      string
	Name     string
	Category string
}

// crossing is one runner reaching one mat, reduced to what standings need.
type crossing struct {
	// ID is the agent's content-derived identity, and it is the whole of the
	// duplicate defence. The same passing arrives more than once by design —
	// a retry, a reconnect, an acknowledgement that failed to send — and
	// nothing else in the payload tells one runner crossing twice from one
	// crossing sent twice.
	ID string

	Bib      string
	Chip     string
	Location string

	// TimeOfDay is measured from midnight, not from any particular midnight.
	// See parseTimeOfDay for why that is the right shape and not a shortcut.
	TimeOfDay time.Duration

	// Received is when the agent took responsibility for it, which is not when
	// it happened. Kept for the ticker, which wants arrival order, and used
	// nowhere in the timing.
	Received time.Time

	// Lag is how long the passing spent between the agent having it safe on
	// disk and this server being given it.
	//
	// Exact, unlike anything involving the crossing time: both ends of this
	// subtraction are real instants with zones on them, so nothing has to be
	// guessed. The crossing time cannot join in — "t" is a time of day with no
	// zone and the agent refuses to invent one, which is the right refusal.
	//
	// Normally milliseconds. During an outage it becomes the whole story: a
	// passing that crossed twenty minutes ago and has only just arrived is the
	// product working, expressed as a number.
	Lag time.Duration
}

// race is everything the page shows, and the lock that lets one goroutine write
// it while several read.
type race struct {
	mu sync.RWMutex

	name string
	// mats in course order. Configured rather than inferred: the order runners
	// reach them is not the order they first appear in the data, because the
	// leaders reach 5KM before anyone reaches START in a wave start, and after
	// an outage the arrival order is meaningless anyway.
	mats  []string
	matAt map[string]int

	entrants map[string]entrant
	// gun is the official start, used for anyone with no crossing at the start
	// mat. Zero means "no gun time known", and then only chip times exist.
	gun time.Duration

	seen  map[string]struct{}
	byBib map[string]map[string]crossing

	recent    []crossing
	total     int
	firstAt   time.Time
	lastAt    time.Time
	maxRecent int
}

func newRace(name string, mats []string, gun time.Duration, entrants map[string]entrant) *race {
	at := make(map[string]int, len(mats))
	for i, m := range mats {
		at[m] = i
	}
	return &race{
		name: name, mats: mats, matAt: at,
		entrants:  entrants,
		gun:       gun,
		seen:      map[string]struct{}{},
		byBib:     map[string]map[string]crossing{},
		maxRecent: 40,
	}
}

// parseTimeOfDay reads the vendor's "t" field into a duration since midnight.
//
// A duration rather than a time.Time, and that is the point of this function.
// The field is a time of day with no date and no zone; "d" carries a date with
// a two-digit year. Combining them into an instant needs a timezone this
// program has not been told and a century it would have to guess, which is
// exactly why the agent forwards both untouched instead of doing it.
//
// It does not have to be done at all. Every number on a results page except the
// clock in the corner is a *difference* between two times of day, and a
// difference has no timezone in it. Working in durations since midnight is not
// a shortcut around the missing information — it is the observation that the
// missing information is not needed.
func parseTimeOfDay(s string) (time.Duration, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return 0, fmt.Errorf("empty time")
	}
	// hh:mm:ss with an optional fractional part. Split by hand rather than with
	// time.Parse: every layout time.Parse understands produces a time.Time on
	// some arbitrary day, which is the thing being avoided.
	parts := strings.SplitN(s, ":", 3)
	if len(parts) != 3 {
		return 0, fmt.Errorf("%q is not hh:mm:ss", s)
	}
	h, err := strconv.Atoi(parts[0])
	if err != nil {
		return 0, fmt.Errorf("%q: hours: %w", s, err)
	}
	m, err := strconv.Atoi(parts[1])
	if err != nil {
		return 0, fmt.Errorf("%q: minutes: %w", s, err)
	}
	sec, err := strconv.ParseFloat(parts[2], 64)
	if err != nil {
		return 0, fmt.Errorf("%q: seconds: %w", s, err)
	}
	if h < 0 || h > 23 || m < 0 || m > 59 || sec < 0 || sec >= 60 {
		return 0, fmt.Errorf("%q is out of range", s)
	}
	return time.Duration(h)*time.Hour +
		time.Duration(m)*time.Minute +
		time.Duration(sec*float64(time.Second)), nil
}

// elapsed is end minus start, with the one case that makes it not subtraction.
//
// A race that starts at 22:00 and finishes at 01:30 produces a finish smaller
// than its start, and plain subtraction gives a runner a time of minus twenty
// and a half hours. Adding a day is right whenever the finish appears earlier
// than the start, because no mat-to-mat leg in a running event takes more than
// 24 hours — and the ultras where that stops being true are not what this is.
func elapsed(start, end time.Duration) time.Duration {
	d := end - start
	if d < 0 {
		d += 24 * time.Hour
	}
	return d
}

// add records one crossing and says whether it was new.
//
// Returning the answer rather than logging it: the caller wants to know whether
// to wake the page, and a duplicate must not.
func (r *race) add(c crossing) bool {
	r.mu.Lock()
	defer r.mu.Unlock()

	if _, dup := r.seen[c.ID]; dup {
		return false
	}
	r.seen[c.ID] = struct{}{}

	mats, ok := r.byBib[c.Bib]
	if !ok {
		mats = map[string]crossing{}
		r.byBib[c.Bib] = mats
	}
	// Last one wins for a repeated mat. A runner crossing the same mat twice is
	// a real thing — a lapped course, or someone stepping back over the line —
	// and for a demo the later reading is the one that looks right. It is
	// recorded rather than argued about, because this is not scoring software.
	mats[c.Location] = c

	r.total++
	if r.firstAt.IsZero() || c.Received.Before(r.firstAt) {
		r.firstAt = c.Received
	}
	if c.Received.After(r.lastAt) {
		r.lastAt = c.Received
	}

	r.recent = append(r.recent, c)
	if len(r.recent) > r.maxRecent {
		r.recent = r.recent[len(r.recent)-r.maxRecent:]
	}
	return true
}

// standing is one row of the leaderboard.
type standing struct {
	Rank     int    `json:"rank"`
	Bib      string `json:"bib"`
	Name     string `json:"name"`
	Category string `json:"category"`

	// Chip is here for the search box rather than for the table. "BibTag" is
	// the transponder, and somebody hunting for a runner may well have the
	// number off the chip rather than off the vest.
	Chip string `json:"chip"`

	// Splits is one entry per configured mat, in course order. An empty string
	// is a mat not yet reached, which is different from a mat reached at 00:00.
	Splits []string `json:"splits"`

	// Finished is on the wire because the page dims a row that is done, and
	// working it out in the browser would mean teaching the browser which mat
	// is the last one.
	Finished bool `json:"finished"`

	// reached is how far along the course this runner is, and elapsedAt is the
	// time at that furthest mat. Both are the sort key rather than output.
	reached   int
	elapsedAt time.Duration
}

// standings recomputes the whole leaderboard from everything held.
//
// Recomputed, never accumulated, and that is a decision rather than laziness.
// Passings do not arrive in course order: after the agent has been holding for
// twenty minutes with no internet, the backlog lands in one burst, and a
// runner's FINISH can be processed before the 30KM that precedes it. A
// leaderboard built by adjusting itself as each passing arrives is correct in
// rehearsal and wrong in exactly the moment this demo exists to show.
//
// It is O(runners x mats) per call. At a few thousand runners that is
// microseconds, and the alternative is a class of bug that only appears in
// front of an audience.
func (r *race) standings(limit int) []standing {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.standingsLocked(limit)
}

// standingsLocked is the body, so that snapshot can take one consistent read
// of everything instead of two reads with a gap in the middle. The gap was
// there in the first draft: the counts came from a second RLock, so a passing
// arriving between the two produced a page whose total did not match its own
// leaderboard. Cosmetic, and exactly the sort of thing somebody would spend an
// afternoon on during an event.
func (r *race) standingsLocked(limit int) []standing {
	finishMat := ""
	if len(r.mats) > 0 {
		finishMat = r.mats[len(r.mats)-1]
	}

	out := make([]standing, 0, len(r.byBib))
	for bib, mats := range r.byBib {
		s := standing{Bib: bib, Splits: make([]string, len(r.mats)), reached: -1}

		if e, ok := r.entrants[bib]; ok {
			s.Name, s.Category = e.Name, e.Category
		}
		for _, c := range mats {
			if c.Chip != "" {
				s.Chip = c.Chip
				break
			}
		}
		if s.Name == "" {
			s.Name = "Bib " + bib
		}

		start, haveStart := r.startFor(mats)
		for i, mat := range r.mats {
			c, ok := mats[mat]
			if !ok {
				continue
			}
			if haveStart {
				d := elapsed(start, c.TimeOfDay)
				s.Splits[i] = formatElapsed(d)
				if i > s.reached {
					s.reached, s.elapsedAt = i, d
				}
			} else if i > s.reached {
				// No start to measure from: still show where they are, with a
				// time of day rather than an elapsed one. Better than a blank
				// row, and visibly a different kind of number.
				s.Splits[i] = formatClock(c.TimeOfDay)
				s.reached = i
			}
			if mat == finishMat {
				s.Finished = true
			}
		}
		out = append(out, s)
	}

	// Furthest along first; among equals, the fastest to get there. A live
	// leaderboard is not sorted by finish time, because most of the field has
	// not finished.
	sort.Slice(out, func(i, j int) bool {
		a, b := out[i], out[j]
		if a.reached != b.reached {
			return a.reached > b.reached
		}
		if a.elapsedAt != b.elapsedAt {
			return a.elapsedAt < b.elapsedAt
		}
		return a.Bib < b.Bib
	})
	for i := range out {
		out[i].Rank = i + 1
	}
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out
}

// startFor is the time this runner's clock started: their own crossing of the
// first mat if there is one, otherwise the gun.
//
// Chip time preferred over gun time, which is what a runner starting eight
// minutes back in the field would expect to see. Called with r.mu already held.
func (r *race) startFor(mats map[string]crossing) (time.Duration, bool) {
	if len(r.mats) > 0 {
		if c, ok := mats[r.mats[0]]; ok {
			return c.TimeOfDay, true
		}
	}
	if r.gun > 0 {
		return r.gun, true
	}
	return 0, false
}

// formatElapsed writes a duration the way a results page does: no leading
// hours until there are hours, and no fractional seconds, which are noise at
// this distance.
func formatElapsed(d time.Duration) string {
	if d < 0 {
		d = 0
	}
	total := int(d.Round(time.Second) / time.Second)
	h, m, s := total/3600, (total%3600)/60, total%60
	if h > 0 {
		return fmt.Sprintf("%d:%02d:%02d", h, m, s)
	}
	return fmt.Sprintf("%d:%02d", m, s)
}

// formatClock writes a time of day. The seconds stay: a results page that says
// 10:32 for a finish is hiding the part people came for.
func formatClock(d time.Duration) string {
	d %= 24 * time.Hour
	return fmt.Sprintf("%02d:%02d:%02d", int(d.Hours()), int(d.Minutes())%60, int(d.Seconds())%60)
}

// nameFromWire records a name the exporter supplied, when the start list did
// not already have one.
//
// The start list wins, and that is not arbitrary. It is the results site's own
// data, entered by a person; the wire's "n" is whatever the timing operator
// typed into a field that is often left as the bib. Between two sources, prefer
// the one somebody is accountable for.
func (r *race) nameFromWire(bib, name string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if e, ok := r.entrants[bib]; ok && e.Name != "" {
		return
	}
	r.entrants[bib] = entrant{Bib: bib, Name: name}
}

// ids is every event identity held, for the agent's reconcile command.
//
// Present because the agent can ask, and a demonstration in which reconcile
// answers 404 shows a broken tool rather than a working one.
func (r *race) ids() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]string, 0, len(r.seen))
	for id := range r.seen {
		out = append(out, id)
	}
	sort.Strings(out)
	return out
}

// tick is one line of the live feed.
type tick struct {
	Bib      string `json:"bib"`
	Name     string `json:"name"`
	Location string `json:"location"`
	Elapsed  string `json:"elapsed"`

	// Clock is the time of day the decoder recorded — the vendor calls this
	// field "the result", and it is the only time in here that is about the
	// runner rather than about the plumbing.
	Clock string `json:"clock"`

	// Lag is how late this passing was in reaching the server, empty when it
	// was prompt enough not to be worth saying.
	Lag string `json:"lag"`
}

// snapshot is everything the page draws, complete, every time.
//
// Whole snapshots rather than deltas, which is devserver's rule and holds for
// the same reason: a browser that misses one message is then wrong for ever,
// and there is no way for it to know. A snapshot that arrives late is merely
// late. It is bounded — the leaderboard is the top rows, not every runner —
// so this stays a few kilobytes at any field size. Bounded, but still whole:
// nothing here has to be combined with anything the client already had.
type snapshot struct {
	Race     string   `json:"race"`
	Mats     []string `json:"mats"`
	Runners  int      `json:"runners"`
	Passings int      `json:"passings"`
	Finished int      `json:"finished"`

	// Lag is the worst delivery lag among the passings still in the ticker,
	// empty when none of them is worth reporting.
	//
	// The worst rather than the newest, and that distinction was measured
	// rather than guessed. The newest is prompt again within a second of a
	// connection coming back, so a header showing it flashes and is gone at
	// exactly the moment somebody is meant to notice — which is what the first
	// version did, and why a forty-second outage left no trace on the page by
	// the time it was looked at. Taking the worst of the retained window means
	// the number stays up while the evidence is still on screen and decays as
	// the ticker turns over.
	Lag string `json:"lag"`

	Recent []tick `json:"recent"`
}

// snapshot is the header and the ticker, and deliberately not the table.
//
// The table left this struct when paging and search arrived. It could have
// stayed — the top rows are cheap — but then the same leaderboard would be
// produced by two paths, one for the first page and one for every other, and
// two paths that must agree are two paths that drift. The page now fetches
// every table it draws from one place. What is broadcast is what every viewer
// sees identically; what a viewer chose to look at is theirs to ask for.
func (r *race) snapshot() snapshot {
	r.mu.RLock()
	defer r.mu.RUnlock()

	s := snapshot{
		Race:     r.name,
		Mats:     r.mats,
		Runners:  len(r.byBib),
		Passings: r.total,
	}
	// Counted over the whole field rather than over the visible rows, which is
	// what it looked like when the leaderboard was in here: with the table
	// bounded to 30, "finished" silently meant "finished, among the top 30".
	for _, mats := range r.byBib {
		if len(r.mats) > 0 {
			if _, done := mats[r.mats[len(r.mats)-1]]; done {
				s.Finished++
			}
		}
	}

	worst := time.Duration(0)
	for _, c := range r.recent {
		if c.Lag > worst {
			worst = c.Lag
		}
	}
	s.Lag = formatLag(worst)

	// Newest first: the eye goes to the top of a list, and the newest crossing
	// is the one that just happened.
	for i := len(r.recent) - 1; i >= 0; i-- {
		c := r.recent[i]
		t := tick{
			Bib: c.Bib, Location: c.Location,
			Clock: formatClock(c.TimeOfDay), Lag: formatLag(c.Lag),
		}
		if e, ok := r.entrants[c.Bib]; ok && e.Name != "" {
			t.Name = e.Name
		} else {
			t.Name = "Bib " + c.Bib
		}
		if start, ok := r.startFor(r.byBib[c.Bib]); ok {
			t.Elapsed = formatElapsed(elapsed(start, c.TimeOfDay))
		}
		s.Recent = append(s.Recent, t)
	}
	return s
}

// rows is the table, whatever the page is currently showing: a window into the
// standings, optionally filtered.
//
// Search and paging are the same operation and share one path on purpose. They
// look like different features and are not: both are "give me this slice of the
// ranking", and the only difference is whether the ranking was filtered first.
// Written twice they would disagree about ranks the first time either changed.
//
// The order is rank, then filter, then window — and it has to be that order.
// Ranking after filtering would number the three runners a search found 1, 2, 3
// and tell somebody looking for their friend that she is winning.
func (r *race) rows(q string, offset, limit int) (out []standing, total int) {
	r.mu.RLock()
	defer r.mu.RUnlock()

	all := r.standingsLocked(0)

	if q = strings.TrimSpace(q); q != "" {
		kept := all[:0:0]
		for _, s := range all {
			if matches(s, q) {
				kept = append(kept, s)
			}
		}
		all = kept
	}

	total = len(all)
	if offset < 0 {
		offset = 0
	}
	if offset >= total {
		// Past the end rather than an error: a page open on the last window
		// while the field is still filling would otherwise break the moment a
		// search narrowed it.
		return nil, total
	}
	end := total
	if limit > 0 && offset+limit < end {
		end = offset + limit
	}
	return all[offset:end], total
}

// matches decides whether one runner answers a query.
//
// One box for bib, name and chip rather than three, because the person typing
// has a number or a name in front of them and should not have to say which
// kind it is. "BibTag" is the transponder, so a number could be either.
//
// Each field gets the rule that suits its shape, and getting one of them wrong
// is what made this function worth a comment. Chip was a substring match at
// first, and a transponder code is seven digits with leading zeros — so
// searching for bib 354 also returned the runner carrying chip 0001354, and
// searching "35" returned twenty-four people, most of them because two digits
// happened to fall inside their chip. A short run of digits is inside almost
// every zero-padded number.
//
//   - Bib: prefix. Typing a whole bib finds one runner; typing part of one
//     finds the family that starts with it, which is a useful thing to be able
//     to do and an easy thing to explain.
//   - Chip: the whole number, leading zeros ignored, so "1354" and "0001354"
//     both find it and "354" does not.
//   - Name: substring, because that is how people look for a name and names do
//     not collide with the numbers.
//   - Category: exact. Substring would make "M2" pull in every M20 and M25 for
//     somebody hunting a name.
func matches(s standing, q string) bool {
	q = strings.ToLower(q)
	switch {
	case strings.HasPrefix(strings.ToLower(s.Bib), q):
		return true
	case strings.Contains(strings.ToLower(s.Name), q):
		return true
	case s.Chip != "" && sameNumber(s.Chip, q):
		return true
	case strings.EqualFold(s.Category, q):
		return true
	}
	return false
}

// sameNumber compares two numbers written with different amounts of padding.
//
// A chip prints as 0001354 and gets read aloud as 1354, and the person typing
// should not have to know which of those the page wants.
func sameNumber(a, b string) bool {
	return trimZeros(a) == trimZeros(b)
}

func trimZeros(s string) string {
	t := strings.TrimLeft(strings.TrimSpace(s), "0")
	if t == "" && s != "" {
		// All zeros is a number, not an empty string — and without this an
		// empty query would match it.
		return "0"
	}
	return t
}

// lagWorthSaying is the threshold below which a delivery lag is noise.
//
// Two seconds rather than zero. On a healthy loop the number is milliseconds
// and would otherwise flicker on every repaint, drawing the eye to the one
// place where nothing is happening. What this hides is never interesting; what
// it shows always is.
const lagWorthSaying = 2 * time.Second

// formatLag renders a delivery lag, or nothing when there is nothing to say.
//
// A negative lag is swallowed rather than shown, and that is a deliberate loss.
// It happens when the two machines disagree about the time — the timing PC's
// clock ahead of the server's — and the honest thing would be to print "-30s"
// and let somebody ask why. On a page a client is watching, a negative delivery
// time reads as broken software rather than as two clocks, so it is hidden
// here. If deliveries ever look instant when they cannot be, this is the line
// that is lying and clock skew is the reason.
func formatLag(d time.Duration) string {
	if d < lagWorthSaying {
		return ""
	}
	return formatElapsed(d)
}
