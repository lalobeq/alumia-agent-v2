package protocol

import (
	"bufio"
	"errors"
	"os"
	"slices"
	"strings"
	"testing"
	"testing/iotest"
)

// loadExamples returns the messages from one of the vendor corpus files,
// dropping comments and the direction marker the vendor's notation puts in
// front of each line.
func loadExamples(t testing.TB, path string) []string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading corpus: %v", err)
	}
	var msgs []string
	for _, line := range strings.Split(string(b), "\n") {
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		rest, ok := strings.CutPrefix(line, "> ")
		if !ok {
			if rest, ok = strings.CutPrefix(line, "< "); !ok {
				t.Fatalf("corpus %s: line is neither comment nor message: %q", path, line)
			}
		}
		msgs = append(msgs, rest)
	}
	if len(msgs) == 0 {
		t.Fatalf("corpus %s: no messages found", path)
	}
	return msgs
}

func TestScanMessages(t *testing.T) {
	tests := []struct {
		name    string
		data    string
		atEOF   bool
		advance int
		token   string
		hasTok  bool
		err     error
	}{
		{
			name: "waits for a terminator it has not seen yet",
			data: "Bag@GetInfo",
		},
		{
			name: "half a terminator is not a terminator",
			data: "Bag@GetInfo@",
		},
		{
			name:    "complete message, terminator stripped",
			data:    "Bag@GetInfo@$",
			advance: 13, token: "Bag@GetInfo", hasTok: true,
		},
		{
			name:    "stops at the first terminator, leaving the rest",
			data:    "Bag@GetInfo@$T&S@Ping@$",
			advance: 13, token: "Bag@GetInfo", hasTok: true,
		},
		{
			name:    "an empty message is a message, not an error",
			data:    "@$",
			advance: 2, token: "", hasTok: true,
		},
		{
			name:  "a partial tail at EOF is truncation, not a token",
			data:  "Finish@Pong",
			atEOF: true,
			err:   ErrTruncated,
		},
		{
			name:  "nothing left at EOF is a clean stop",
			data:  "",
			atEOF: true,
		},
		{
			name:    "a complete message at EOF is still returned",
			data:    "T&S@Ping@$",
			atEOF:   true,
			advance: 10, token: "T&S@Ping", hasTok: true,
		},
		{
			name:    "a line break before a message is skipped, not kept",
			data:    "\r\nMeta@Pong@$",
			advance: 13, token: "Meta@Pong", hasTok: true,
		},
		{
			name:    "line breaks with no message behind them yet are consumed",
			data:    "\r\n",
			advance: 2,
		},
		{
			name:    "a lone carriage return is consumed; its line feed may be in the next read",
			data:    "\r",
			advance: 1,
		},
		{
			name:    "a line break is not a message, so skipping it cannot make an empty one",
			data:    "\r\n@$",
			advance: 4, token: "", hasTok: true,
		},
		{
			name:    "a line break at EOF is a clean end, not truncation",
			data:    "\r\n",
			atEOF:   true,
			advance: 2,
		},
		{
			name:  "a partial tail behind a line break at EOF is still truncation",
			data:  "\r\nFinish@Pong",
			atEOF: true,
			err:   ErrTruncated,
		},
		{
			name:    "only line breaks are skipped: a leading space is data",
			data:    " Start@Pong@$",
			advance: 13, token: " Start@Pong", hasTok: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			advance, token, err := ScanMessages([]byte(tc.data), tc.atEOF)
			if !errors.Is(err, tc.err) {
				t.Fatalf("err = %v, want %v", err, tc.err)
			}
			if advance != tc.advance {
				t.Errorf("advance = %d, want %d", advance, tc.advance)
			}
			if tc.hasTok {
				if token == nil {
					t.Fatalf("token = nil, want %q", tc.token)
				}
				if string(token) != tc.token {
					t.Errorf("token = %q, want %q", token, tc.token)
				}
			} else if token != nil {
				t.Errorf("token = %q, want none", token)
			}
		})
	}
}

// TestSpecExamplesRoundTrip runs the vendor's own V2 examples through the
// framer back to back and requires each one out again, unchanged. It is run
// twice: once over a normal reader, and once over a reader that yields a single
// byte per call, which puts a read boundary between every pair of bytes in the
// stream -- including between the "@" and the "$" of every terminator.
func TestSpecExamplesRoundTrip(t *testing.T) {
	want := loadExamples(t, "testdata/spec-v2.txt")
	stream := strings.Join(want, "")

	for _, tc := range []struct {
		name  string
		reads func(string) *strings.Reader
		wrap  bool
	}{
		{name: "whole stream"},
		{name: "one byte per read", wrap: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var s *bufio.Scanner
			if tc.wrap {
				s = NewScanner(iotest.OneByteReader(strings.NewReader(stream)))
			} else {
				s = NewScanner(strings.NewReader(stream))
			}

			var got []string
			for s.Scan() {
				got = append(got, s.Text()+"@$")
			}
			if err := s.Err(); err != nil {
				t.Fatalf("Err() = %v, want nil", err)
			}
			if len(got) != len(want) {
				t.Fatalf("framed %d messages, want %d", len(got), len(want))
			}
			for i := range want {
				if got[i] != want[i] {
					t.Errorf("message %d:\n got %q\nwant %q", i, got[i], want[i])
				}
			}
		})
	}
}

// realExporterStream is what Timing & Scoring actually wrote on 25 Sep 2026:
// three messages from one connection of the second run, in the order they
// arrived, with the longer Passing that came between them left out. Every "@$"
// is followed by "\r\n", which neither the manual nor any feed in this
// repository does.
//
// A string literal rather than a file under testdata, on purpose: a text file
// is exactly what git rewrites line endings in on checkout, and a fixture that
// lost its "\r" would pass while testing nothing.
const realExporterStream = "Start@Pong@$\r\n" +
	"Meta@Pong@$\r\n" +
	"Start@Passing@c=4600997|ct=UH|t=14:43:12.966|d=260925|l=2|dv=1|re=0|an=-1|g=46|n=46-997|b=997" +
	"@c=0000235|ct=UH|t=14:43:12.972|d=260925|l=2|dv=1|re=0|an=-1|g=0|n=235|b=235@2@$\r\n"

// TestRealExporterStream is the bug found on 25 Sep: the "\r\n" after each
// terminator was kept as the start of the next message, so every location but
// the first on a connection began with it, and the trailing pair at the end of
// the stream was reported as a message cut short.
func TestRealExporterStream(t *testing.T) {
	for _, tc := range []struct {
		name string
		wrap bool
	}{
		{name: "whole stream"},
		{name: "one byte per read", wrap: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var s *bufio.Scanner
			if tc.wrap {
				s = NewScanner(iotest.OneByteReader(strings.NewReader(realExporterStream)))
			} else {
				s = NewScanner(strings.NewReader(realExporterStream))
			}

			var sources []string
			for s.Scan() {
				m, err := ParseMessage(s.Text())
				if err != nil {
					t.Fatalf("ParseMessage(%q) = %v", s.Text(), err)
				}
				sources = append(sources, m.Source)
			}
			if err := s.Err(); err != nil {
				t.Errorf("Err() = %v, want nil: a line break after the last message is a clean end", err)
			}
			want := []string{"Start", "Meta", "Start"}
			if !slices.Equal(sources, want) {
				t.Errorf("sources = %q, want %q", sources, want)
			}
		})
	}
}

// TestV1AckGetInfoDoesNotFrame pins the vendor inconsistency found on page 4:
// the V1 AckGetInfo examples end "xp$", with no "@" before the "$". Under V2
// framing they have no terminator at all, so the stream runs to EOF and is
// reported as truncated. That is the wanted outcome -- the alternative is a
// framer that invents a boundary and hands the parser a message that was never
// sent.
func TestV1AckGetInfoDoesNotFrame(t *testing.T) {
	msgs := loadExamples(t, "testdata/spec-v1.txt")

	var nonFraming []string
	for _, m := range msgs {
		if strings.Contains(m, "AckGetInfo") {
			nonFraming = append(nonFraming, m)
		}
	}
	if len(nonFraming) != 3 {
		t.Fatalf("expected 3 V1 AckGetInfo examples, found %d", len(nonFraming))
	}

	s := NewScanner(strings.NewReader(strings.Join(nonFraming, "")))
	if s.Scan() {
		t.Errorf("framed %q, want no message", s.Text())
	}
	if err := s.Err(); !errors.Is(err, ErrTruncated) {
		t.Errorf("Err() = %v, want ErrTruncated", err)
	}
}

func TestScannerTruncatedTail(t *testing.T) {
	s := NewScanner(strings.NewReader("Bag@GetInfo@$Finish@Pong"))

	if !s.Scan() {
		t.Fatalf("first Scan = false, want the complete message")
	}
	if got := s.Text(); got != "Bag@GetInfo" {
		t.Errorf("first message = %q, want %q", got, "Bag@GetInfo")
	}
	if s.Scan() {
		t.Errorf("second Scan returned %q, want false", s.Text())
	}
	if err := s.Err(); !errors.Is(err, ErrTruncated) {
		t.Errorf("Err() = %v, want ErrTruncated", err)
	}
}

func TestScannerRejectsOversizeMessage(t *testing.T) {
	s := NewScanner(strings.NewReader(strings.Repeat("A", MaxMessageSize+1) + "@$"))

	if s.Scan() {
		t.Errorf("Scan = true, want false on a message over MaxMessageSize")
	}
	if err := s.Err(); !errors.Is(err, bufio.ErrTooLong) {
		t.Errorf("Err() = %v, want bufio.ErrTooLong", err)
	}
}

// A message just under the bound must still be delivered -- the cap exists to
// stop a peer exhausting memory, not to limit a large but legitimate Passing.
func TestScannerAcceptsLargeMessageUnderBound(t *testing.T) {
	body := "10KM@Passing@" + strings.Repeat("x", MaxMessageSize-1024)
	s := NewScanner(strings.NewReader(body + "@$"))

	if !s.Scan() {
		t.Fatalf("Scan = false (Err = %v), want the message", s.Err())
	}
	if got := s.Text(); got != body {
		t.Errorf("message length = %d, want %d", len(got), len(body))
	}
	if err := s.Err(); err != nil {
		t.Errorf("Err() = %v, want nil", err)
	}
}
