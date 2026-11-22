package protocol

import (
	"errors"
	"maps"
	"math/rand"
	"slices"
	"strings"
	"testing"
	"unicode/utf8"
)

// The first chip record of the Passing example on printed page 7.
const vendorPassingRecord = "t=13:11:30.904|c=0000041|ct=UH|d=120606|l=13|dv=4|re=0|" +
	"an=00001111|g=0|b=41|n=41"

func TestParseMessage(t *testing.T) {
	tests := []struct {
		name    string
		in      string
		want    Message
		wantErr bool
	}{
		{
			name: "no data fields",
			in:   "Bag@GetInfo",
			want: Message{Source: "Bag", Function: "GetInfo"},
		},
		{
			name: "one data field",
			in:   "Test@AckPassing@1016",
			want: Message{Source: "Test", Function: "AckPassing", Data: []string{"1016"}},
		},
		{
			name: "records and a message number stay in wire order",
			in:   "10KM@Passing@a=1@b=2@1016",
			want: Message{Source: "10KM", Function: "Passing", Data: []string{"a=1", "b=2", "1016"}},
		},
		{
			name: "a pipe inside a data field is not the envelope's business",
			in:   "Test@AckPong@Version2.1@c|ct",
			want: Message{Source: "Test", Function: "AckPong", Data: []string{"Version2.1", "c|ct"}},
		},
		{
			name: "a source name may contain a space",
			in:   "10 KM@AckGetInfo@id=1",
			want: Message{Source: "10 KM", Function: "AckGetInfo", Data: []string{"id=1"}},
		},
		{
			name: "a source name may contain an ampersand",
			in:   "T&S@Ping",
			want: Message{Source: "T&S", Function: "Ping"},
		},
		{
			name: "an unimplemented function is not a malformed message",
			in:   "Finish@Frobnicate@x",
			want: Message{Source: "Finish", Function: "Frobnicate", Data: []string{"x"}},
		},
		{name: "no separator at all", in: "GetInfo", wantErr: true},
		{name: "empty string", in: "", wantErr: true},
		{name: "empty source", in: "@GetInfo", wantErr: true},
		{name: "empty function", in: "Bag@", wantErr: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ParseMessage(tc.in)
			if tc.wantErr {
				if !errors.Is(err, ErrMalformed) {
					t.Fatalf("err = %v, want ErrMalformed", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("err = %v, want nil", err)
			}
			if got.Source != tc.want.Source || got.Function != tc.want.Function {
				t.Errorf("got %q/%q, want %q/%q",
					got.Source, got.Function, tc.want.Source, tc.want.Function)
			}
			if !slices.Equal(got.Data, tc.want.Data) {
				t.Errorf("Data = %q, want %q", got.Data, tc.want.Data)
			}
		})
	}
}

func TestParseRecord(t *testing.T) {
	tests := []struct {
		name    string
		in      string
		want    Record
		wantErr bool
	}{
		{
			name: "the vendor's own passing record",
			in:   vendorPassingRecord,
			want: Record{
				"t": "13:11:30.904", "c": "0000041", "ct": "UH", "d": "120606",
				"l": "13", "dv": "4", "re": "0", "an": "00001111",
				"g": "0", "b": "41", "n": "41",
			},
		},
		{
			name: "a marker, whose n carries a space",
			in:   "t=11:03:40.347|mt=Gunshot|n=Gunshot 1",
			want: Record{"t": "11:03:40.347", "mt": "Gunshot", "n": "Gunshot 1"},
		},
		{
			name: "a value containing = is not truncated",
			in:   "n=A=B|c=1",
			want: Record{"n": "A=B", "c": "1"},
		},
		{
			name: "an empty value is a value",
			in:   "c=|n=41",
			want: Record{"c": "", "n": "41"},
		},
		{
			name: "a single pair needs no separator",
			in:   "ln=Start",
			want: Record{"ln": "Start"},
		},
		{
			name: "an unknown key is kept, not rejected",
			in:   "c=1|zz=future",
			want: Record{"c": "1", "zz": "future"},
		},
		{
			name: "empty input is an empty record",
			in:   "",
			want: Record{},
		},
		{name: "a pair with no equals", in: "c=1|garbage", wantErr: true},
		{name: "an empty key", in: "=5", wantErr: true},
		{name: "an empty segment", in: "c=1||n=2", wantErr: true},
		{name: "a duplicate key", in: "c=1|n=A|c=9", wantErr: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ParseRecord(tc.in)
			if tc.wantErr {
				if !errors.Is(err, ErrMalformed) {
					t.Fatalf("err = %v, want ErrMalformed", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("err = %v, want nil", err)
			}
			if !maps.Equal(got, tc.want) {
				t.Errorf("got %v, want %v", got, tc.want)
			}
		})
	}
}

// TestParseRecordIgnoresPairOrder is the gate requirement, and the requirement
// is the vendor's rather than this project's: page 5 states that the order of
// key/value pairs within a message is not guaranteed. Every permutation of the
// same pairs must produce the same Record.
func TestParseRecordIgnoresPairOrder(t *testing.T) {
	want, err := ParseRecord(vendorPassingRecord)
	if err != nil {
		t.Fatalf("baseline: %v", err)
	}
	if len(want) != 11 {
		t.Fatalf("baseline has %d keys, want 11", len(want))
	}

	pairs := strings.Split(vendorPassingRecord, "|")

	reversed := slices.Clone(pairs)
	slices.Reverse(reversed)
	got, err := ParseRecord(strings.Join(reversed, "|"))
	if err != nil {
		t.Fatalf("reversed: %v", err)
	}
	if !maps.Equal(got, want) {
		t.Errorf("reversed record differs:\n got %v\nwant %v", got, want)
	}

	r := rand.New(rand.NewSource(1))
	for i := range 200 {
		shuffled := slices.Clone(pairs)
		r.Shuffle(len(shuffled), func(a, b int) {
			shuffled[a], shuffled[b] = shuffled[b], shuffled[a]
		})
		joined := strings.Join(shuffled, "|")
		got, err := ParseRecord(joined)
		if err != nil {
			t.Fatalf("shuffle %d (%q): %v", i, joined, err)
		}
		if !maps.Equal(got, want) {
			t.Fatalf("shuffle %d differs:\n  in %q\n got %v\nwant %v", i, joined, got, want)
		}
	}
}

// TestParseTheWholeCorpus runs every V2 example the vendor prints through the
// framer and then the parser. It asserts nothing about meaning — only that the
// two layers agree on what a message is.
func TestParseTheWholeCorpus(t *testing.T) {
	msgs := loadExamples(t, "testdata/spec-v2.txt")
	s := NewScanner(strings.NewReader(strings.Join(msgs, "")))

	n := 0
	for s.Scan() {
		raw := s.Text()
		m, err := ParseMessage(raw)
		if err != nil {
			t.Errorf("ParseMessage(%q): %v", raw, err)
			continue
		}
		if m.Source == "" || m.Function == "" {
			t.Errorf("ParseMessage(%q) gave an empty source or function", raw)
		}
		n++
	}
	if err := s.Err(); err != nil {
		t.Fatalf("Err() = %v", err)
	}
	if n != len(msgs) {
		t.Fatalf("parsed %d messages, want %d", n, len(msgs))
	}
}

// TestParsedMessageOutlivesTheScannerBuffer pins the reason ParseMessage takes
// a string. Scanner.Bytes aliases a buffer the next Scan overwrites; converting
// to a string copies once, and every field is then a substring of that copy.
func TestParsedMessageOutlivesTheScannerBuffer(t *testing.T) {
	stream := "10KM@Passing@a=1@1016@$" + strings.Repeat("X", 9000) + "@Ping@zzz@$"
	s := NewScanner(strings.NewReader(stream))

	if !s.Scan() {
		t.Fatalf("first Scan = false (%v)", s.Err())
	}
	first, err := ParseMessage(s.Text())
	if err != nil {
		t.Fatalf("first parse: %v", err)
	}

	for s.Scan() {
	}
	if err := s.Err(); err != nil {
		t.Fatalf("Err() = %v", err)
	}

	if first.Source != "10KM" || first.Function != "Passing" {
		t.Errorf("after further scans: %q/%q, want 10KM/Passing", first.Source, first.Function)
	}
	if !slices.Equal(first.Data, []string{"a=1", "1016"}) {
		t.Errorf("after further scans: Data = %q, want [a=1 1016]", first.Data)
	}
}

// The rune here is deliberately three bytes wide. A two-byte rune divides
// excerptMax exactly, so every cut lands on a boundary by luck and the test
// proves nothing — which is what an earlier version of it did.
func TestExcerptStopsOnARuneBoundary(t *testing.T) {
	if excerptMax%3 == 0 {
		t.Fatalf("excerptMax is now a multiple of 3; pick a rune width that does not divide it")
	}
	long := strings.Repeat("€", 100)

	got := excerpt(long)

	if !strings.HasSuffix(got, "...") {
		t.Fatalf("excerpt did not truncate: %q", got)
	}
	if !utf8.ValidString(got) {
		t.Errorf("excerpt is not valid UTF-8: %q", got)
	}
	if strings.ContainsRune(got, utf8.RuneError) {
		t.Errorf("excerpt split a rune: %q", got)
	}
	if n := len(got) - len("..."); n > excerptMax {
		t.Errorf("excerpt kept %d bytes, want at most %d", n, excerptMax)
	}
}

func TestExcerptLeavesShortInputAlone(t *testing.T) {
	for _, s := range []string{"", "c=1", strings.Repeat("x", excerptMax)} {
		if got := excerpt(s); got != s {
			t.Errorf("excerpt(%q) = %q, want it unchanged", s, got)
		}
	}
}

// excerpt stepped back to the start of a character with no limit, so text
// whose first 65 bytes were all continuation bytes, which no valid UTF-8 has,
// came back as "..." and the warning about it quoted none of it. A character
// is at most utf8.UTFMax bytes, so a start more than three bytes back is not
// there to find. Found by the verifier on 22 Nov 2026.
func TestAnExcerptOfBrokenTextKeepsItsBytes(t *testing.T) {
	broken := strings.Repeat("\x80", 100)
	for _, s := range []string{
		broken,
		"x" + broken, // one start of a character, far back: stepping back to it kept only the x
	} {
		if got, want := excerpt(s), s[:excerptMax]+"..."; got != want {
			t.Errorf("excerpt(%q) = %q, want %q", s, got, want)
		}
	}
}
