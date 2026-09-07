package protocol

import (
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

func TestNewEncoderRejectsNamesTheFormatCannotCarry(t *testing.T) {
	for _, name := range []string{"", "a@b", "a|b", "a$b", "@", "Test$"} {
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
	recs, number, err := m.Records()
	if err != nil {
		t.Fatalf("Records: %v", err)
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
		{"a Passing with an empty message number", "10KM@Passing@c=1@", Malformed},
		{"a Passing whose record is malformed", "10KM@Passing@c=1|garbage@1016", Malformed},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			m, err := ParseMessage(tc.in)
			if err != nil {
				t.Fatalf("ParseMessage(%q): %v", tc.in, err)
			}
			_, _, err = m.Records()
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
		_, number, err := m.Records()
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
