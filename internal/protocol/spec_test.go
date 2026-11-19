package protocol

import (
	"maps"
	"slices"
	"strings"
	"testing"
)

// specCase is one worked example from the vendor manual, with what it must
// decode to written out by hand.
//
// Written by hand is the whole point. A golden file produced by running this
// package over the corpus would pass whatever the parser did, because it would
// be comparing the code against itself; it would catch a change and never catch
// an error. These expectations are a second, independent reading of the
// document, which is the only kind that can disagree with the first.
type specCase struct {
	page int    // the printed page number, one behind the image file
	raw  string // exactly as it appears in testdata/spec-v2.txt, terminator included

	source string
	fn     string
	data   []string

	// records is the expected parse of each data field that carries key/value
	// pairs. When number is set the case is a Passing or a Marker, so records
	// line up with every data field except the last; otherwise with all of them.
	records []Record
	number  string
}

func specCases() []specCase {
	return []specCase{
		{page: 2, raw: "Bag@GetInfo@$", source: "Bag", fn: "GetInfo"},
		{
			page:   2,
			raw:    "Start@Store@DK5M6M9 12:15:05.61 1 1FFFFFFFF 1FFFFF0908033F@1@$",
			source: "Start", fn: "Store",
			data: []string{"DK5M6M9 12:15:05.61 1 1FFFFFFFF 1FFFFF0908033F", "1"},
		},

		{page: 6, raw: "Finish@Pong@$", source: "Finish", fn: "Pong"},
		{page: 6, raw: "Test@AckPong@Version2.1@$", source: "Test", fn: "AckPong",
			data: []string{"Version2.1"}},

		{page: 6, raw: "T&S@Ping@$", source: "T&S", fn: "Ping"},
		{page: 6, raw: "Test@AckPing@$", source: "Test", fn: "AckPing"},
		{page: 6, raw: "Test@Ping@$", source: "Test", fn: "Ping"},
		{page: 6, raw: "Start@AckPing@$", source: "Start", fn: "AckPing"},
		{page: 6, raw: "Finish@AckPing@$", source: "Finish", fn: "AckPing"},

		{
			page: 7,
			raw: "10KM@Passing@" +
				"t=13:11:30.904|c=0000041|ct=UH|d=120606|l=13|dv=4|re=0|an=00001111|g=0|b=41|n=41@" +
				"t=13:12:21.830|c=0000039|ct=UH|d=120606|l=30|dv=4|re=0|an=00001101|g=0|b=39|n=39@" +
				"1016@$",
			source: "10KM", fn: "Passing",
			data: []string{
				"t=13:11:30.904|c=0000041|ct=UH|d=120606|l=13|dv=4|re=0|an=00001111|g=0|b=41|n=41",
				"t=13:12:21.830|c=0000039|ct=UH|d=120606|l=30|dv=4|re=0|an=00001101|g=0|b=39|n=39",
				"1016",
			},
			records: []Record{
				{
					"t": "13:11:30.904", "c": "0000041", "ct": "UH", "d": "120606",
					"l": "13", "dv": "4", "re": "0", "an": "00001111",
					"g": "0", "b": "41", "n": "41",
				},
				{
					"t": "13:12:21.830", "c": "0000039", "ct": "UH", "d": "120606",
					"l": "30", "dv": "4", "re": "0", "an": "00001101",
					"g": "0", "b": "39", "n": "39",
				},
			},
			number: "1016",
		},
		{page: 7, raw: "Test@AckPassing@1016@$", source: "Test", fn: "AckPassing",
			data: []string{"1016"}},

		{
			page:   7,
			raw:    "Finish@Marker@t=11:03:40.347|mt=Gunshot|n=Gunshot 1@4@$",
			source: "Finish", fn: "Marker",
			data:    []string{"t=11:03:40.347|mt=Gunshot|n=Gunshot 1", "4"},
			records: []Record{{"t": "11:03:40.347", "mt": "Gunshot", "n": "Gunshot 1"}},
			number:  "4",
		},
		{page: 7, raw: "Test@AckMarker@4@$", source: "Test", fn: "AckMarker",
			data: []string{"4"}},

		{page: 9, raw: "Test@GetInfo@20M@$", source: "Test", fn: "GetInfo",
			data: []string{"20M"}},
		{
			page: 9,
			raw: "20M@AckGetInfo@id=20250558687|n=BibTagDecoder00DF|mac=0004B70700DF|" +
				"ant=2|time=954463123529@$",
			source: "20M", fn: "AckGetInfo",
			data: []string{
				"id=20250558687|n=BibTagDecoder00DF|mac=0004B70700DF|ant=2|time=954463123529",
			},
			records: []Record{{
				"id": "20250558687", "n": "BibTagDecoder00DF",
				"mac": "0004B70700DF", "ant": "2", "time": "954463123529",
			}},
		},
		{
			page: 9,
			raw: "20M@AckGetInfo@id=20250558568|n=BibTagDecoder00AA|mac=0004B70700AA|" +
				"ant=1|time=954463123529@$",
			source: "20M", fn: "AckGetInfo",
			data: []string{
				"id=20250558568|n=BibTagDecoder00AA|mac=0004B70700AA|ant=1|time=954463123529",
			},
			records: []Record{{
				"id": "20250558568", "n": "BibTagDecoder00AA",
				"mac": "0004B70700AA", "ant": "1", "time": "954463123529",
			}},
		},

		{page: 9, raw: "Test@GetInfo@$", source: "Test", fn: "GetInfo"},
		{
			page:   9,
			raw:    "T&S@AckGetInfo@sd=2012-06-21|rn=My 5K Race@$",
			source: "T&S", fn: "AckGetInfo",
			data: []string{"sd=2012-06-21|rn=My 5K Race"},
			// rn carries spaces, and sd is a four-digit year where a passing's
			// d is two. Both are the vendor's, not a transcription slip.
			records: []Record{{"sd": "2012-06-21", "rn": "My 5K Race"}},
		},

		{page: 9, raw: "Test@GetLocations@$", source: "Test", fn: "GetLocations"},
		{
			page:   9,
			raw:    "Toolkit@GetLocations@ln=Start@ln=5K@ln=Finish@$",
			source: "Toolkit", fn: "GetLocations",
			data: []string{"ln=Start", "ln=5K", "ln=Finish"},
			// Three separate data fields of one pair each, not one field of
			// three pairs. The appendix spells this key Ln; the example uses ln.
			records: []Record{{"ln": "Start"}, {"ln": "5K"}, {"ln": "Finish"}},
		},

		{page: 10, raw: "20K@Pong@$", source: "20K", fn: "Pong"},
		{page: 10, raw: "Test@AckPong@Version2.1@c|ct@$", source: "Test", fn: "AckPong",
			data: []string{"Version2.1", "c|ct"}},
		{page: 10, raw: "20K@Pong@$", source: "20K", fn: "Pong"},
		{page: 10, raw: "Test@AckPong@Version2.1@c|ct@id|n|dt@$", source: "Test", fn: "AckPong",
			data: []string{"Version2.1", "c|ct", "id|n|dt"}},
	}
}

// TestSpecTableCoversTheCorpus stops the table and the corpus drifting apart.
// Without it a message added to testdata would simply go untested, and the
// suite would quietly cover less than it appears to.
func TestSpecTableCoversTheCorpus(t *testing.T) {
	corpus := loadExamples(t, "testdata/spec-v2.txt")
	cases := specCases()

	if len(cases) != len(corpus) {
		t.Fatalf("table has %d cases, corpus has %d messages", len(cases), len(corpus))
	}
	for i := range corpus {
		if cases[i].raw != corpus[i] {
			t.Errorf("case %d is out of step with the corpus:\n table %q\ncorpus %q",
				i, cases[i].raw, corpus[i])
		}
	}
}

// TestSpecExamplesDecode frames the corpus exactly as a connection would and
// checks every message against the hand-written table, field by field.
func TestSpecExamplesDecode(t *testing.T) {
	cases := specCases()
	stream := strings.Join(loadExamples(t, "testdata/spec-v2.txt"), "")
	s := NewScanner(strings.NewReader(stream))

	i := 0
	for s.Scan() {
		if i >= len(cases) {
			t.Fatalf("framed more messages than the table has cases")
		}
		tc := cases[i]
		i++

		m, err := ParseMessage(s.Text())
		if err != nil {
			t.Errorf("p%d %q: %v", tc.page, tc.raw, err)
			continue
		}
		if m.Source != tc.source {
			t.Errorf("p%d %q: Source = %q, want %q", tc.page, tc.raw, m.Source, tc.source)
		}
		if m.Function != tc.fn {
			t.Errorf("p%d %q: Function = %q, want %q", tc.page, tc.raw, m.Function, tc.fn)
		}
		if !slices.Equal(m.Data, tc.data) {
			t.Errorf("p%d %q:\n Data %q\n want %q", tc.page, tc.raw, m.Data, tc.data)
		}
		if tc.records != nil {
			checkRecords(t, tc, m)
		}
	}
	if err := s.Err(); err != nil {
		t.Fatalf("Err() = %v", err)
	}
	if i != len(cases) {
		t.Fatalf("framed %d messages, table has %d cases", i, len(cases))
	}
}

func checkRecords(t *testing.T, tc specCase, m Message) {
	t.Helper()

	fields := m.Data
	if tc.number != "" {
		recs, unreadable, number, err := m.Records()
		if err != nil {
			t.Errorf("p%d %q: Records: %v", tc.page, tc.raw, err)
			return
		}
		if len(unreadable) != 0 {
			t.Errorf("p%d %q: %d records the vendor's own example cannot be read: %v", tc.page, tc.raw, len(unreadable), unreadable)
		}
		if number != tc.number {
			t.Errorf("p%d %q: number = %q, want %q", tc.page, tc.raw, number, tc.number)
		}
		compareRecords(t, tc, recs)
		return
	}

	got := make([]Record, 0, len(fields))
	for _, f := range fields {
		r, err := ParseRecord(f)
		if err != nil {
			t.Errorf("p%d %q: ParseRecord(%q): %v", tc.page, tc.raw, f, err)
			return
		}
		got = append(got, r)
	}
	compareRecords(t, tc, got)
}

func compareRecords(t *testing.T, tc specCase, got []Record) {
	t.Helper()

	if len(got) != len(tc.records) {
		t.Errorf("p%d %q: %d records, want %d", tc.page, tc.raw, len(got), len(tc.records))
		return
	}
	for i, want := range tc.records {
		if maps.Equal(got[i], want) {
			continue
		}
		t.Errorf("p%d %q: record %d differs", tc.page, tc.raw, i+1)
		for _, k := range slices.Sorted(maps.Keys(want)) {
			if g, ok := got[i][k]; !ok {
				t.Errorf("    %s: missing, want %q", k, want[k])
			} else if g != want[k] {
				t.Errorf("    %s: got %q, want %q", k, g, want[k])
			}
		}
		for _, k := range slices.Sorted(maps.Keys(got[i])) {
			if _, ok := want[k]; !ok {
				t.Errorf("    %s: unexpected, got %q", k, got[i][k])
			}
		}
	}
}
