package protocol

import (
	"bytes"
	"errors"
	"io"
	"slices"
	"strings"
	"testing"
	"testing/iotest"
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

// FuzzScanMessagesDropsOnlyLineBreaks is stricter than FuzzScanMessages about
// where every byte goes. Each step either returns a message, which must be
// exactly the bytes in front of its terminator, or returns none, and then
// everything it consumed must be line breaks. So the only bytes that may vanish
// are "\r" and "\n" in front of a message, and no message may begin with one.
// That is the rule the 26 Sep fix established; the table and
// TestRealExporterStream pin it only for the inputs they name.
//
// It calls ScanMessages directly, as bufio does at the end of a stream, rather
// than going through a Scanner, because a Scanner hides the bytes it consumes
// without returning a message, and those are what this checks.
//
// Written by the verifier on 20 Nov 2026.
func FuzzScanMessagesDropsOnlyLineBreaks(f *testing.F) {
	seedFromCorpus(f, func(m string) { f.Add([]byte(m)) })
	f.Add([]byte(realExporterStream))
	// A space after a line break is data. Skipping whitespace in general, as
	// the reference does, would drop it; this seed makes plain go test catch
	// that, with no fuzzing run.
	f.Add([]byte("Start@Pong@$\r\n Meta@Ping@$"))
	f.Add([]byte("\r\n\r\n"))

	f.Fuzz(func(t *testing.T, data []byte) {
		rest := data
		for len(rest) > 0 {
			advance, tok, err := ScanMessages(rest, true)
			if err != nil {
				if !errors.Is(err, ErrTruncated) || advance != 0 {
					t.Fatalf("ScanMessages(%q) = advance %d, %v; want ErrTruncated and no advance",
						rest, advance, err)
				}
				return
			}
			if advance <= 0 || advance > len(rest) {
				t.Fatalf("ScanMessages(%q) advanced %d of %d bytes", rest, advance, len(rest))
			}

			consumed := rest[:advance]
			skipped := consumed
			if tok != nil {
				if len(tok) > 0 && (tok[0] == '\r' || tok[0] == '\n') {
					t.Fatalf("message begins with a line break: %q", tok)
				}
				msg := append(append([]byte{}, tok...), terminator...)
				if !bytes.HasSuffix(consumed, msg) {
					t.Fatalf("message %q is not the bytes in front of the terminator in %q", tok, consumed)
				}
				skipped = consumed[:len(consumed)-len(msg)]
			}
			if len(bytes.Trim(skipped, "\r\n")) != 0 {
				t.Fatalf("dropped %q, which is not only line breaks, from %q", skipped, consumed)
			}
			rest = rest[advance:]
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

// FuzzRecordsLocatesEveryUnreadable holds Records to what the store names an
// unreadable record by. Every field but the number comes back once, readable
// or not; Message is the fields joined as they arrived; and Index finds Raw in
// it. If any of those slipped, two leftovers could share a name and the second
// would not be stored, although its message was acknowledged. Written by the
// verifier on 22 Nov 2026.
func FuzzRecordsLocatesEveryUnreadable(f *testing.F) {
	f.Add("t=11:03:40.347|mt=Marker|n=Lap@@4")
	f.Add("c=1@@c=2@7")
	f.Add("@@@7")
	f.Add("|@=@x@7")
	f.Add("t=1|n=Split@km=5@4")
	f.Fuzz(func(t *testing.T, data string) {
		m, err := ParseMessage("Loc@Passing@" + data)
		if err != nil {
			return
		}
		recs, unreadable, number, err := m.Records()
		if err != nil {
			return
		}
		fields := m.Data[:len(m.Data)-1]
		if number != m.Data[len(m.Data)-1] {
			t.Fatalf("number %q is not the last field of %q", number, m.Data)
		}
		if len(recs)+len(unreadable) != len(fields) {
			t.Fatalf("%d fields, %d readable + %d unreadable", len(fields), len(recs), len(unreadable))
		}
		whole := strings.Join(fields, fieldSep)
		prev := -1
		for _, u := range unreadable {
			if u.Message != whole {
				t.Fatalf("Message %q, want %q", u.Message, whole)
			}
			if u.Index <= prev {
				t.Fatalf("index %d after %d", u.Index, prev)
			}
			prev = u.Index
			back := strings.Split(u.Message, fieldSep)
			if u.Index < 0 || u.Index >= len(back) || back[u.Index] != u.Raw {
				t.Fatalf("Index %d does not locate Raw %q in Message %q", u.Index, u.Raw, u.Message)
			}
		}
	})
}

// FuzzScanMessagesIgnoresReadBoundaries frames the same bytes whole and one
// byte per read, and requires the same messages and the same error. Real reads
// end wherever the network happens to cut, about 1.4 KB apart, so framing that
// depended on where would lose or merge messages only some of the time.
// Written by the verifier on 22 Nov 2026.
func FuzzScanMessagesIgnoresReadBoundaries(f *testing.F) {
	f.Add([]byte(realExporterStream))
	f.Add([]byte("\r\n@$\r"))
	f.Add([]byte("a@$b@"))
	f.Fuzz(func(t *testing.T, data []byte) {
		frame := func(r io.Reader) ([]string, error) {
			s := NewScanner(r)
			var out []string
			for s.Scan() {
				out = append(out, s.Text())
			}
			return out, s.Err()
		}
		a, errA := frame(bytes.NewReader(data))
		b, errB := frame(iotest.OneByteReader(bytes.NewReader(data)))
		if !slices.Equal(a, b) || !errors.Is(errA, errB) && errA != errB {
			t.Fatalf("whole: %q %v; byte at a time: %q %v", a, errA, b, errB)
		}
	})
}
