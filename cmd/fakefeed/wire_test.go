package main

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/lalobeq/alumia-agent-v2/internal/protocol"
)

// The point of writing the wire format out by hand: what this program sends has
// to be readable by the codec that was written separately, from the same
// document. Two implementations agreeing is evidence. One implementation
// agreeing with itself is not, which is why fakefeed does not import
// internal/protocol anywhere but here.
func TestWhatThisSendsIsWhatTheAgentReads(t *testing.T) {
	recs := []record{
		{Time: "13:11:30.904", Chip: "0000041", Type: "UH", Date: "120606",
			Lap: "13", Device: "4", Reader: "0", Antenna: "00001111",
			Gate: "0", Bib: "41", Name: "41"},
		{Time: "13:12:21.830", Chip: "0000039", Type: "UH", Date: "120606",
			Lap: "30", Device: "4", Reader: "0", Antenna: "00001101",
			Gate: "0", Bib: "39", Name: "39"},
	}
	msg := passing("10KM", recs, "1016")

	// Framed the way the agent frames it.
	sc := protocol.NewScanner(strings.NewReader(msg))
	if !sc.Scan() {
		t.Fatalf("the agent's scanner found no message in %q: %v", msg, sc.Err())
	}
	parsed, err := protocol.ParseMessage(sc.Text())
	if err != nil {
		t.Fatalf("the agent cannot parse what this feed sends: %v", err)
	}
	if parsed.Source != "10KM" || parsed.Function != protocol.FuncPassing {
		t.Errorf("parsed as %s/%s, want 10KM/Passing", parsed.Source, parsed.Function)
	}

	got, unreadable, number, err := parsed.Records()
	if err != nil {
		t.Fatalf("Records: %v", err)
	}
	if len(unreadable) != 0 {
		t.Errorf("the feed wrote %d records the agent cannot read: %v", len(unreadable), unreadable)
	}
	if number != "1016" {
		t.Errorf("message number %q, want 1016", number)
	}
	if len(got) != 2 {
		t.Fatalf("parsed %d records, want 2", len(got))
	}
	if got[0]["c"] != "0000041" || got[0]["t"] != "13:11:30.904" || got[0]["an"] != "00001111" {
		t.Errorf("first record came out as %v", got[0])
	}
	if got[1]["c"] != "0000039" || got[1]["l"] != "30" {
		t.Errorf("second record came out as %v", got[1])
	}

	// And nothing was left over: exactly one message on the wire, and the line
	// end after it is not read as the start of another one cut short.
	if sc.Scan() {
		t.Errorf("a second message appeared: %q", sc.Text())
	}
	if err := sc.Err(); err != nil {
		t.Errorf("after the message: %v", err)
	}
}

// The vendor's own worked example, byte for byte. Anything this feed sends that
// the document does not is a difference nobody chose.
//
// With one exception, and it was chosen: the "\r\n" on the end. The document
// does not show it; the real Timing & Scoring sent it after every message on
// 25 Sep 2026, and a feed that leaves it out is kinder than the thing it stands
// in for. Written as the two bytes rather than as lineEnd, so that a wrong
// constant cannot pass by agreeing with itself.
func TestItMatchesTheVendorsExample(t *testing.T) {
	const want = "10KM@Passing@" +
		"t=13:11:30.904|c=0000041|ct=UH|d=120606|l=13|dv=4|re=0|an=00001111|g=0|b=41|n=41@" +
		"t=13:12:21.830|c=0000039|ct=UH|d=120606|l=30|dv=4|re=0|an=00001101|g=0|b=39|n=39@" +
		"1016@$" + "\r\n"

	got := passing("10KM", []record{
		{Time: "13:11:30.904", Chip: "0000041", Type: "UH", Date: "120606",
			Lap: "13", Device: "4", Reader: "0", Antenna: "00001111",
			Gate: "0", Bib: "41", Name: "41"},
		{Time: "13:12:21.830", Chip: "0000039", Type: "UH", Date: "120606",
			Lap: "30", Device: "4", Reader: "0", Antenna: "00001101",
			Gate: "0", Bib: "39", Name: "39"},
	}, "1016")

	if got != want {
		t.Errorf("this feed sends\n  %s\nthe vendor writes\n  %s", got, want)
	}
}

func TestPongOpensTheConversation(t *testing.T) {
	if got, want := pong("Finish"), "Finish@Pong@$\r\n"; got != want {
		t.Errorf("pong = %q, want %q", got, want)
	}
}

func TestParseAck(t *testing.T) {
	cases := []struct{ in, fn, num string }{
		{"Test@AckPassing@1016", "AckPassing", "1016"},
		{"Test@AckPong@Version2.1", "AckPong", "Version2.1"},
		{"Test@AckPing", "AckPing", ""},
	}
	for _, c := range cases {
		fn, num, err := parseAck(c.in)
		if err != nil {
			t.Errorf("parseAck(%q): %v", c.in, err)
			continue
		}
		if fn != c.fn || num != c.num {
			t.Errorf("parseAck(%q) = %q, %q; want %q, %q", c.in, fn, num, c.fn, c.num)
		}
	}
	if _, _, err := parseAck("nofunction"); err == nil {
		t.Errorf("parseAck accepted a reply with no function")
	}
}

// A drill that plays a different race every run cannot be compared with the run
// before it, so "the board shows 412" would mean nothing.
func TestTheRaceIsTheSameEveryTimeForASeed(t *testing.T) {
	a := script(10, []string{"5KM", "10KM"}, 20*time.Second, 7, 1)
	b := script(10, []string{"5KM", "10KM"}, 20*time.Second, 7, 1)
	c := script(10, []string{"5KM", "10KM"}, 20*time.Second, 8, 1)

	if len(a) != 20 {
		t.Fatalf("scripted %d crossings, want 10 runners across 2 mats", len(a))
	}
	if !sameScript(a, b) {
		t.Errorf("the same seed produced a different race")
	}
	if sameScript(a, c) {
		t.Errorf("a different seed produced the same race")
	}

	// Oldest first, or a mat would be reporting crossings out of order.
	for i := 1; i < len(a); i++ {
		if a[i].At < a[i-1].At {
			t.Fatalf("crossing %d happens before %d", i, i-1)
		}
	}
}

func sameScript(a, b []crossing) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// A Passing carries up to a hundred records, and one message per crossing would
// never exercise that — which is the case Append is one transaction for.
func TestCrossingsAreGroupedIntoMessages(t *testing.T) {
	cs := script(40, []string{"5KM"}, time.Second, 3, 1)
	msgs := batches(cs, 300*time.Millisecond, 50)

	if len(msgs) >= len(cs) {
		t.Errorf("%d crossings became %d messages; nothing was batched", len(cs), len(msgs))
	}
	total := 0
	for _, m := range msgs {
		total += len(m)
		if len(m) > 50 {
			t.Errorf("a message carries %d records, over the cap", len(m))
		}
		for _, c := range m {
			if c.Location != m[0].Location {
				t.Errorf("a message mixes mats: %s and %s", c.Location, m[0].Location)
			}
		}
	}
	if total != len(cs) {
		t.Errorf("%d crossings went into messages, want %d — batching lost some", total, len(cs))
	}
}

// The whole safety property of -claim: with no scaling, the bytes are what they
// were before it existed.
//
// Every drill and the soak call script with a scale of 1, and the times they
// produce feed the agent's content-derived identity — so a shift of a single
// nanosecond would quietly change what "run it twice and watch the duplicates"
// means. This pins the outcome, not the mechanism: it passes whether or not
// claimScale short-circuits, because at these durations the float round-trip
// is exact anyway. What it would catch is scaling applied where it does not
// belong.
func TestAScaleOfOneChangesNothing(t *testing.T) {
	cs := script(20, []string{"START", "5KM", "FINISH"}, 30*time.Second, 11, 1)
	if len(cs) != 60 {
		t.Fatalf("%d crossings", len(cs))
	}
	for _, c := range cs {
		if want := timeOfDay(c.At); c.Record.Time != want {
			t.Fatalf("scale 1 changed a time: got %s, want %s", c.Record.Time, want)
		}
	}
}

// And what it is for: the times stretch, the schedule does not. A five-minute
// run has to be able to carry a two-and-a-half-hour marathon.
func TestClaimStretchesTheTimesAndNotTheSchedule(t *testing.T) {
	mats := []string{"START", "5KM", "FINISH"}
	plain := script(10, mats, time.Minute, 5, 1)
	long := script(10, mats, time.Minute, 5, 60) // a minute claiming an hour

	if len(plain) != len(long) {
		t.Fatalf("different crossing counts: %d and %d", len(plain), len(long))
	}
	moved := 0
	for i := range plain {
		if plain[i].At != long[i].At {
			t.Errorf("crossing %d is sent at a different time: %s vs %s",
				i, plain[i].At, long[i].At)
		}
		if plain[i].Record.Time != long[i].Record.Time {
			moved++
		}
	}
	if moved == 0 {
		t.Error("scaling changed no times at all")
	}

	// The last crossing should claim roughly an hour after the start rather
	// than roughly a minute. Roughly, because pace and jitter move it.
	last := long[len(long)-1]
	at, err := parseClaimed(last.Record.Time)
	if err != nil {
		t.Fatalf("parsing %q: %v", last.Record.Time, err)
	}
	if at < 30*time.Minute {
		t.Errorf("the last crossing claims %s after the start; expected tens of minutes", at)
	}
}

// parseClaimed reads hh:mm:ss.mmm back into an offset from raceStart, so the
// test can assert on what the wire actually says rather than on the input.
func parseClaimed(s string) (time.Duration, error) {
	var h, m, sec, ms int
	if _, err := fmt.Sscanf(s, "%d:%d:%d.%d", &h, &m, &sec, &ms); err != nil {
		return 0, err
	}
	d := time.Duration(h)*time.Hour + time.Duration(m)*time.Minute +
		time.Duration(sec)*time.Second + time.Duration(ms)*time.Millisecond
	return d - raceStart, nil
}
