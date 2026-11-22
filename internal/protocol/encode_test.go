package protocol

import (
	"errors"
	"slices"
	"strings"
	"testing"
)

func mustEncoder(t *testing.T, name string) *Encoder {
	t.Helper()
	e, err := NewEncoder(name)
	if err != nil {
		t.Fatalf("NewEncoder(%q): %v", name, err)
	}
	return e
}

// A line break is refused as well as the three structural characters. Framing
// skips line breaks in front of a message, because Timing & Scoring writes
// "\r\n" after every one, so a name beginning with one reads back as a shorter
// name, or as none. Refused anywhere in the name rather than only at the front:
// a name is one line, and one rule is easier to state than two.
func TestNewEncoderRejectsNamesTheFormatCannotCarry(t *testing.T) {
	for _, name := range []string{"", "a@b", "a|b", "a$b", "@", "Test$",
		"\n", "\r", "\r\nTest", "\nTest", "Test\r\n", "Te\nst"} {
		if e, err := NewEncoder(name); err == nil {
			t.Errorf("NewEncoder(%q) = %q, want an error", name, e.Name())
		}
	}
	for _, name := range []string{"Test", "T&S", "10 KM", "Toolkit", "finish-backup"} {
		e, err := NewEncoder(name)
		if err != nil {
			t.Errorf("NewEncoder(%q): %v", name, err)
			continue
		}
		if e.Name() != name {
			t.Errorf("Name() = %q, want %q", e.Name(), name)
		}
	}
}

// The expected strings here are the vendor's own, from printed pages 6 and 7.
func TestEncoderMatchesTheVendorsExamples(t *testing.T) {
	e := mustEncoder(t, "Test")

	if got, want := e.AckPong(), "Test@AckPong@Version2.1@$"; got != want {
		t.Errorf("AckPong() = %q, want %q", got, want)
	}
	if got, want := e.AckPing(), "Test@AckPing@$"; got != want {
		t.Errorf("AckPing() = %q, want %q", got, want)
	}

	got, err := e.AckPassing("1016")
	if err != nil {
		t.Fatalf("AckPassing: %v", err)
	}
	if want := "Test@AckPassing@1016@$"; got != want {
		t.Errorf("AckPassing() = %q, want %q", got, want)
	}

	got, err = e.AckMarker("4")
	if err != nil {
		t.Fatalf("AckMarker: %v", err)
	}
	if want := "Test@AckMarker@4@$"; got != want {
		t.Errorf("AckMarker() = %q, want %q", got, want)
	}
}

// A message number identifies a message to its sender. Rendering it as a number
// and back would turn "007" into "7" and acknowledge something that was never
// sent, so it is carried as bytes and never converted.
func TestMessageNumberIsEchoedVerbatim(t *testing.T) {
	e := mustEncoder(t, "Test")
	for _, n := range []string{"007", "0", "1016", "00000", "9223372036854775808", "1e3", "-4"} {
		got, err := e.AckPassing(n)
		if err != nil {
			t.Errorf("AckPassing(%q): %v", n, err)
			continue
		}
		if want := "Test@AckPassing@" + n + "@$"; got != want {
			t.Errorf("AckPassing(%q) = %q, want %q", n, got, want)
		}
	}
}

func TestAckRejectsWhatCouldNotHaveComeOffTheWire(t *testing.T) {
	e := mustEncoder(t, "Test")
	for _, n := range []string{"", "1@2", "@", "$", "$1", "1$", "a|b"} {
		if got, err := e.AckPassing(n); err == nil {
			t.Errorf("AckPassing(%q) = %q, want an error", n, got)
		}
	}
}

// Everything the encoder produces must frame back out as exactly one message.
// One occurrence of the terminator, at the end, and nowhere else.
func TestEncodedMessagesFrameAsExactlyOne(t *testing.T) {
	e := mustEncoder(t, "T&S")
	ackPassing, err := e.AckPassing("1016")
	if err != nil {
		t.Fatal(err)
	}
	ackMarker, err := e.AckMarker("007")
	if err != nil {
		t.Fatal(err)
	}

	for _, out := range []string{e.AckPong(), e.AckPing(), ackPassing, ackMarker} {
		s := NewScanner(strings.NewReader(out))
		n := 0
		for s.Scan() {
			n++
		}
		if err := s.Err(); err != nil {
			t.Errorf("%q: Err() = %v", out, err)
		}
		if n != 1 {
			t.Errorf("%q framed as %d messages, want 1", out, n)
		}
	}
}

// Encode, frame, parse: the two halves of this package have to agree on what a
// message is, and nothing else in the tests makes them meet.
func TestEncodeThenParseRoundTrip(t *testing.T) {
	e := mustEncoder(t, "T&S")
	ack, err := e.AckPassing("1016")
	if err != nil {
		t.Fatal(err)
	}

	s := NewScanner(strings.NewReader(ack))
	if !s.Scan() {
		t.Fatalf("Scan = false (%v)", s.Err())
	}
	m, err := ParseMessage(s.Text())
	if err != nil {
		t.Fatalf("ParseMessage: %v", err)
	}
	if m.Source != "T&S" || m.Function != FuncAckPassing {
		t.Errorf("got %q/%q, want T&S/%s", m.Source, m.Function, FuncAckPassing)
	}
	if len(m.Data) != 1 || m.Data[0] != "1016" {
		t.Errorf("Data = %q, want [1016]", m.Data)
	}
}

func TestMessageRecords(t *testing.T) {
	passing := "10KM@Passing@" + vendorPassingRecord + "@t=13:12:21.830|c=0000039@1016"

	m, err := ParseMessage(passing)
	if err != nil {
		t.Fatalf("ParseMessage: %v", err)
	}
	recs, unreadable, number, err := m.Records()
	if err != nil {
		t.Fatalf("Records: %v", err)
	}
	if len(unreadable) != 0 {
		t.Errorf("%d records came back unreadable, want none: %v", len(unreadable), unreadable)
	}
	if len(recs) != 2 {
		t.Fatalf("got %d records, want 2", len(recs))
	}
	if number != "1016" {
		t.Errorf("number = %q, want 1016", number)
	}
	if recs[0]["c"] != "0000041" || recs[1]["c"] != "0000039" {
		t.Errorf("records came back in the wrong order: %v", recs)
	}
}

// Records refuses a last field only when it cannot be a number at all: empty,
// or a record. It does not check that the number can be written back out, and
// that is deliberate. A "|" or "$" in it passes here and is refused by the
// acknowledgement, so the records are stored first and the message is then
// left unacknowledged, which the sender resends. Refusing here would leave the
// passings with the sender instead, resent the same way and never on disk.
// The listener's half, stored and then not answered, is pinned in its tests.
func TestRecordsLeavesAnUnechoableNumberToTheAcknowledgement(t *testing.T) {
	e := mustEncoder(t, "Test")
	for _, tc := range []struct{ in, number string }{
		{"10KM@Passing@t=13:11:30.904|c=1@10|16", "10|16"},
		{"10KM@Passing@t=13:11:30.904|c=1@1$6", "1$6"},
		{"10KM@Passing@t=13:11:30.904|c=1@1$", "1$"},
		{"Finish@Marker@t=11:03:40.347|n=A@4|", "4|"},
	} {
		// Through the framer, so that each of these is known to be something
		// that can arrive, and not only something Records can be handed.
		s := NewScanner(strings.NewReader(tc.in + "@$"))
		if !s.Scan() {
			t.Fatalf("%q did not frame: %v", tc.in, s.Err())
		}
		m, err := ParseMessage(s.Text())
		if err != nil {
			t.Fatalf("ParseMessage(%q): %v", tc.in, err)
		}
		recs, unreadable, number, err := m.Records()
		if err != nil {
			t.Errorf("Records(%q): %v, want the records and the number", tc.in, err)
			continue
		}
		if len(recs) != 1 || len(unreadable) != 0 || number != tc.number {
			t.Errorf("Records(%q) = %v, %v, %q; want one record and number %q",
				tc.in, recs, unreadable, number, tc.number)
		}

		ack := e.AckPassing
		if m.Function == FuncMarker {
			ack = e.AckMarker
		}
		if got, err := ack(number); err == nil {
			t.Errorf("acknowledging %q produced %q, want a refusal", number, got)
		}
	}
}

func TestMessageRecordsRejections(t *testing.T) {
	tests := []struct {
		name string
		in   string
		want Severity
	}{
		// A well-formed message that records cannot be taken out of. The sender
		// did nothing wrong, so this is not the sender's fault.
		{"a function with no records", "Test@AckPing", Unsupported},
		// Data here would split into a record and a number perfectly well. Only
		// the function name says it must not be read that way, so this is the
		// case that actually exercises the check.
		{"a function that is not Passing or Marker", "Test@Frobnicate@c=1@1016", Unsupported},
		{"a Passing with no data at all", "10KM@Passing", Malformed},
		{"a Passing with a number but no record", "10KM@Passing@1016", Malformed},
		{"a Passing with an empty message number", "10KM@Passing@t=13:11:30.904|c=1@", Malformed},
		// The number left off, so the last record sits where it goes. Taken as
		// the number, it was acknowledged and that record was never stored.
		{"a Passing whose last field is a record, not a number", "10KM@Passing@t=13:11:30.904|c=0000041@c=0000039", Malformed},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			m, err := ParseMessage(tc.in)
			if err != nil {
				t.Fatalf("ParseMessage(%q): %v", tc.in, err)
			}
			_, _, _, err = m.Records()
			if err == nil {
				t.Fatalf("Records() = nil error, want %v", tc.want)
			}
			if got := SeverityOf(err); got != tc.want {
				t.Errorf("SeverityOf(%v) = %v, want %v", err, got, tc.want)
			}
		})
	}
}

// The vendor prints each Passing and Marker next to the acknowledgement it
// expects back. This walks the corpus, and for every message that carries a
// number it builds the reply and requires the vendor's own next line.
func TestAcknowledgeTheVendorsExamples(t *testing.T) {
	msgs := loadExamples(t, "testdata/spec-v2.txt")
	e := mustEncoder(t, "Test")

	checked := 0
	for i, raw := range msgs {
		m, err := ParseMessage(strings.TrimSuffix(raw, "@$"))
		if err != nil {
			t.Fatalf("ParseMessage(%q): %v", raw, err)
		}
		if m.Function != FuncPassing && m.Function != FuncMarker {
			continue
		}
		_, _, number, err := m.Records()
		if err != nil {
			t.Fatalf("Records(%q): %v", raw, err)
		}

		var got string
		if m.Function == FuncPassing {
			got, err = e.AckPassing(number)
		} else {
			got, err = e.AckMarker(number)
		}
		if err != nil {
			t.Fatalf("ack for %q: %v", raw, err)
		}
		if i+1 >= len(msgs) {
			t.Fatalf("%q is the last message, so the vendor's reply is missing", raw)
		}
		if want := msgs[i+1]; got != want {
			t.Errorf("acknowledging %q\n got %q\nwant %q", raw, got, want)
		}
		checked++
	}
	if checked != 2 {
		t.Fatalf("checked %d acknowledgements, want 2 (one Passing, one Marker)", checked)
	}
}

// One record that cannot be read must not cost the records beside it. The
// sender resends the same bytes, so a message refused for one bad record was
// refused the same way every 20 seconds, and the good records in it were never
// stored. The bad one comes back separately, with its text exactly as it
// arrived, so that it can be stored too and the message acknowledged.
//
// The second case is a Marker an operator could type: the format has no way to
// escape a "|" in a name, so "Wave 1|2" splits into "n=Wave 1" and "2".
//
// The last three are an empty field, which is unreadable too. A name typed as
// "Lap@" arrives as "n=Lap@@4": the name comes back as "Lap", and the empty
// field after it is the only sign it was cut. Read as an empty record, it was
// stored as a passing with nothing in it, sent to the server, and logged
// nowhere; "Lap@B" was reported, because its leftover "B" cannot be read.
func TestAnUnreadableRecordDoesNotCostTheMessage(t *testing.T) {
	tests := []struct {
		name     string
		in       string
		readable []string // the c or n of each readable record, in order
		raw      []string // each unreadable record, exactly as sent
	}{
		{"one bad record between good ones",
			"10KM@Passing@t=13:11:30.904|c=0000041@c=0000042|garbage@t=13:11:30.904|c=0000043@1016",
			[]string{"0000041", "0000043"}, []string{"c=0000042|garbage"}},
		{"a Marker whose typed name has a separator in it",
			"Start@Marker@n=Wave 1|2|t=09:00:00.000@1017",
			nil, []string{"n=Wave 1|2|t=09:00:00.000"}},
		{"a Marker whose typed name ends in the separator",
			"Finish@Marker@t=11:03:40.347|mt=Marker|n=Lap@@4",
			[]string{"Lap"}, []string{""}},
		{"an empty field between good records",
			"10KM@Passing@t=13:11:30.904|c=0000041@@t=13:11:30.904|c=0000043@1016",
			[]string{"0000041", "0000043"}, []string{""}},
		{"a Passing whose only record is empty",
			"10KM@Passing@@1016",
			nil, []string{""}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			m, err := ParseMessage(tc.in)
			if err != nil {
				t.Fatalf("ParseMessage: %v", err)
			}
			recs, unreadable, number, err := m.Records()
			if err != nil {
				t.Fatalf("Records: %v — one bad record cost the whole message", err)
			}
			if number == "" {
				t.Errorf("no message number, so nothing could acknowledge it")
			}

			var got []string
			for _, r := range recs {
				got = append(got, r["c"]+r["n"])
			}
			if !slices.Equal(got, tc.readable) {
				t.Errorf("readable records %v, want %v", got, tc.readable)
			}

			var raws []string
			for _, u := range unreadable {
				raws = append(raws, u.Raw)
				if !errors.Is(u.Err, ErrMalformed) {
					t.Errorf("unreadable %q carries %v, want ErrMalformed", u.Raw, u.Err)
				}
			}
			if !slices.Equal(raws, tc.raw) {
				t.Errorf("unreadable records %q, want %q", raws, tc.raw)
			}
		})
	}
}

// Each unreadable record carries the message it came in and its place there,
// which is what the store names it by. Its text alone gave the leftover of a
// name typed as Lap@B the same name in every message. Found by the verifier on
// 21 Nov 2026.
func TestAnUnreadableRecordCarriesItsMessageAndPlace(t *testing.T) {
	m, err := ParseMessage("Start@Marker@t=10:05:00.000|n=Lap@B@@42")
	if err != nil {
		t.Fatalf("ParseMessage: %v", err)
	}
	_, unreadable, _, err := m.Records()
	if err != nil {
		t.Fatalf("Records: %v", err)
	}
	want := []Unreadable{
		{Raw: "B", Message: "t=10:05:00.000|n=Lap@B@", Index: 1},
		{Raw: "", Message: "t=10:05:00.000|n=Lap@B@", Index: 2},
	}
	if len(unreadable) != len(want) {
		t.Fatalf("%d unreadable, want %d: %+v", len(unreadable), len(want), unreadable)
	}
	for i, u := range unreadable {
		if u.Raw != want[i].Raw || u.Message != want[i].Message || u.Index != want[i].Index {
			t.Errorf("unreadable %d = {Raw %q, Message %q, Index %d}, want {Raw %q, Message %q, Index %d}",
				i, u.Raw, u.Message, u.Index, want[i].Raw, want[i].Message, want[i].Index)
		}
	}
}

// A typed "@" followed by text with an "=" in it cut one record into two that
// both read. The name stopped at the "@", and the rest came back as a record
// of its own, taking the keys after the name with it. In the order the real
// exporter writes them the bib comes after the name, so the made-up record was
// a passing with a bib, no chip and no time, stored and sent like any other,
// and nothing said so. Every Passing and Marker carries t, and a cut leaves it
// in only one of the pieces, so a record without one is unreadable. Found by
// the verifier on 22 Nov 2026.
func TestARecordWithNoTimeIsUnreadable(t *testing.T) {
	for _, tc := range []struct {
		name, msg string
		readable  int
		raw       []string
	}{
		{"a marker named Split@km=5",
			"Start@Marker@t=11:03:40.347|mt=Marker|n=Split@km=5@4", 1, []string{"km=5"}},
		{"a bib text A@x=1, in the real exporter's order",
			"Start@Passing@c=4600997|ct=UH|t=14:43:12.966|d=260925|l=2|dv=1|re=0|an=-1|g=46|n=A@x=1|b=997@2",
			1, []string{"x=1|b=997"}},
		{"two typed in one name",
			"Start@Marker@t=11:03:40.347|n=A@b=1@c=2@4", 1, []string{"b=1", "c=2"}},
		{"a time with nothing in it",
			"10KM@Passing@t=|c=0000041@1016", 0, []string{"t=|c=0000041"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m, err := ParseMessage(tc.msg)
			if err != nil {
				t.Fatalf("ParseMessage: %v", err)
			}
			recs, unreadable, _, err := m.Records()
			if err != nil {
				t.Fatalf("Records: %v", err)
			}
			if len(recs) != tc.readable {
				t.Errorf("%d readable records, want %d: %v", len(recs), tc.readable, recs)
			}
			var raw []string
			for _, u := range unreadable {
				raw = append(raw, u.Raw)
				if !errors.Is(u.Err, ErrMalformed) {
					t.Errorf("unreadable %q: err %v, want ErrMalformed", u.Raw, u.Err)
				}
			}
			if !slices.Equal(raw, tc.raw) {
				t.Errorf("unreadable %q, want %q", raw, tc.raw)
			}
		})
	}
}
