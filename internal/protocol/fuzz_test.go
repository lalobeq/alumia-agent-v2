package protocol

import (
	"bytes"
	"strings"
	"testing"
)

func seedFromCorpus(f *testing.F, add func(string)) {
	f.Helper()
	for _, m := range loadExamples(f, "testdata/spec-v2.txt") {
		add(m)
	}
	for _, m := range loadExamples(f, "testdata/spec-v1.txt") {
		add(m)
	}
}

// FuzzScanMessages throws arbitrary bytes at the framer. Nothing may panic, no
// returned token may contain the terminator — that would mean the cut landed in
// the wrong place — and the scanner may not hand back more bytes than it was
// given.
func FuzzScanMessages(f *testing.F) {
	seedFromCorpus(f, func(m string) { f.Add([]byte(m)) })
	f.Add([]byte(""))
	f.Add([]byte("@$"))
	f.Add([]byte("@"))
	f.Add([]byte("$@"))

	f.Fuzz(func(t *testing.T, data []byte) {
		s := NewScanner(bytes.NewReader(data))
		consumed := 0
		for s.Scan() {
			tok := s.Bytes()
			if bytes.Contains(tok, terminator) {
				t.Fatalf("token contains the terminator, so the cut was in the wrong place: %q", tok)
			}
			consumed += len(tok) + len(terminator)
		}
		if err := s.Err(); err != nil && SeverityOf(err) != Fatal {
			t.Fatalf("framing failed with %v, which classifies as %v, want fatal", err, SeverityOf(err))
		}
		if consumed > len(data) {
			t.Fatalf("scanner returned %d bytes from a %d byte input", consumed, len(data))
		}
	})
}

// FuzzParseMessage asserts a round trip: whatever the envelope parser accepts,
// rejoining its three parts on the separator must reproduce the input exactly.
// A parser that dropped or altered a field would pass every hand-written test
// and fail this one.
func FuzzParseMessage(f *testing.F) {
	seedFromCorpus(f, func(m string) { f.Add(strings.TrimSuffix(m, "@$")) })
	f.Add("")
	f.Add("@")
	f.Add("a@b")

	f.Fuzz(func(t *testing.T, s string) {
		m, err := ParseMessage(s)
		if err != nil {
			if got := SeverityOf(err); got != Malformed {
				t.Fatalf("ParseMessage(%q) failed as %v, want malformed: %v", s, got, err)
			}
			return
		}
		if m.Source == "" || m.Function == "" {
			t.Fatalf("ParseMessage(%q) succeeded with an empty source or function", s)
		}
		fields := append([]string{m.Source, m.Function}, m.Data...)
		if got := strings.Join(fields, fieldSep); got != s {
			t.Fatalf("round trip changed the message:\n got %q\nwant %q", got, s)
		}
	})
}

// FuzzParseRecord asserts that nothing is silently lost: every pair that went
// in comes back out under its own key, and the number of keys equals the number
// of pairs. A record that swallowed a duplicate or truncated a value would
// still satisfy "did not panic".
func FuzzParseRecord(f *testing.F) {
	f.Add(vendorPassingRecord)
	f.Add("t=11:03:40.347|mt=Gunshot|n=Gunshot 1")
	f.Add("")
	f.Add("=")
	f.Add("a=1|a=2")
	f.Add("n=A=B")

	f.Fuzz(func(t *testing.T, s string) {
		r, err := ParseRecord(s)
		if err != nil {
			if got := SeverityOf(err); got != Malformed {
				t.Fatalf("ParseRecord(%q) failed as %v, want malformed: %v", s, got, err)
			}
			return
		}
		if s == "" {
			if len(r) != 0 {
				t.Fatalf("empty input produced %d keys", len(r))
			}
			return
		}
		pairs := strings.Split(s, pairSep)
		if len(r) != len(pairs) {
			t.Fatalf("ParseRecord(%q): %d pairs in, %d keys out", s, len(pairs), len(r))
		}
		for _, p := range pairs {
			k, v, _ := strings.Cut(p, kvSep)
			if k == "" {
				t.Fatalf("ParseRecord(%q) accepted an empty key", s)
			}
			if got, ok := r[k]; !ok || got != v {
				t.Fatalf("ParseRecord(%q): pair %q came back as %q (present=%v)", s, p, got, ok)
			}
		}
	})
}

// FuzzEncodeThenParse is the strongest property here, because it ties the two
// halves together over input neither of them chose: anything the encoder agrees
// to produce must frame as exactly one message and decode back to what went in.
func FuzzEncodeThenParse(f *testing.F) {
	f.Add("Test", "1016")
	f.Add("T&S", "007")
	f.Add("10 KM", "0")
	f.Add("Toolkit", "4")

	f.Fuzz(func(t *testing.T, name, number string) {
		e, err := NewEncoder(name)
		if err != nil {
			return // a name it refuses is not a name it has to round trip
		}
		out, err := e.AckPassing(number)
		if err != nil {
			return
		}

		s := NewScanner(strings.NewReader(out))
		if !s.Scan() {
			t.Fatalf("AckPassing(%q) with name %q framed as nothing: %q (%v)", number, name, out, s.Err())
		}
		first := s.Text()
		if s.Scan() {
			t.Fatalf("AckPassing(%q) with name %q framed as more than one message: %q",
				number, name, out)
		}
		if err := s.Err(); err != nil {
			t.Fatalf("framing %q: %v", out, err)
		}

		m, err := ParseMessage(first)
		if err != nil {
			t.Fatalf("parsing back %q: %v", first, err)
		}
		if m.Source != name {
			t.Fatalf("Source = %q, want %q", m.Source, name)
		}
		if m.Function != FuncAckPassing {
			t.Fatalf("Function = %q, want %q", m.Function, FuncAckPassing)
		}
		if len(m.Data) != 1 || m.Data[0] != number {
			t.Fatalf("Data = %q, want [%q]", m.Data, number)
		}
	})
}
