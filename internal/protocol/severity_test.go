package protocol

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
)

// The zero value has to be the safe one: an incomplete switch or an
// uninitialised variable must cost a connection, not wave a bad stream through.
func TestZeroSeverityIsFatal(t *testing.T) {
	var s Severity
	if s != Fatal {
		t.Errorf("zero Severity = %v, want fatal", s)
	}
	if Fatal == Malformed || Malformed == Unsupported || Fatal == Unsupported {
		t.Error("the three severities are not distinct")
	}
}

func TestSeverityString(t *testing.T) {
	for _, tc := range []struct {
		s    Severity
		want string
	}{
		{Fatal, "fatal"},
		{Malformed, "malformed"},
		{Unsupported, "unsupported"},
		{Severity(99), "fatal"},
	} {
		if got := tc.s.String(); got != tc.want {
			t.Errorf("Severity(%d).String() = %q, want %q", int(tc.s), got, tc.want)
		}
	}
}

func TestSeverityOf(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want Severity
	}{
		{"unsupported", ErrUnsupported, Unsupported},
		{"unsupported, wrapped", fmt.Errorf("dispatch: %w", ErrUnsupported), Unsupported},
		{"malformed", ErrMalformed, Malformed},
		{"malformed, wrapped twice", fmt.Errorf("a: %w", fmt.Errorf("b: %w", ErrMalformed)), Malformed},
		{"truncated", ErrTruncated, Fatal},
		{"over the size bound", bufio.ErrTooLong, Fatal},
		{"an io error from below", io.ErrUnexpectedEOF, Fatal},
		{"an error from nowhere in particular", errors.New("boom"), Fatal},
		{"nil", nil, Fatal},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := SeverityOf(tc.err); got != tc.want {
				t.Errorf("SeverityOf(%v) = %v, want %v", tc.err, got, tc.want)
			}
		})
	}
}

// TestEverySeverityIsReachable guards the taxonomy against becoming decorative:
// a category nothing produces is one nobody has thought about.
func TestEverySeverityIsReachable(t *testing.T) {
	seen := map[Severity]bool{}
	for _, err := range allPackageErrors(t) {
		seen[SeverityOf(err)] = true
	}
	for _, s := range []Severity{Fatal, Malformed, Unsupported} {
		if !seen[s] {
			t.Errorf("no error in this package classifies as %v", s)
		}
	}
}

// TestEveryErrorPathIsClassified walks every way this package can fail and
// pins what it costs. A new error path that nobody adds here still classifies
// — as Fatal, by the default — so this table is what stops that default being
// reached by accident rather than by decision.
func TestEveryErrorPathIsClassified(t *testing.T) {
	for _, tc := range packageErrorPaths(t) {
		t.Run(tc.name, func(t *testing.T) {
			if tc.err == nil {
				t.Fatal("this path did not produce an error")
			}
			if got := SeverityOf(tc.err); got != tc.want {
				t.Errorf("%v\n  classifies as %v, want %v", tc.err, got, tc.want)
			}
		})
	}
}

type errorPath struct {
	name string
	err  error
	want Severity
}

func allPackageErrors(t *testing.T) []error {
	t.Helper()
	var errs []error
	for _, p := range packageErrorPaths(t) {
		errs = append(errs, p.err)
	}
	return errs
}

func packageErrorPaths(t *testing.T) []errorPath {
	t.Helper()

	recordsErr := func(raw string) error {
		m, err := ParseMessage(raw)
		if err != nil {
			t.Fatalf("ParseMessage(%q): %v", raw, err)
		}
		_, _, _, err = m.Records()
		return err
	}
	scannerErr := func(stream string) error {
		s := NewScanner(strings.NewReader(stream))
		for s.Scan() {
		}
		return s.Err()
	}
	ackErr := func(number string) error {
		e, err := NewEncoder("Test")
		if err != nil {
			t.Fatalf("NewEncoder: %v", err)
		}
		_, err = e.AckPassing(number)
		return err
	}
	// The error carried by the first record Records could not read. It is not
	// returned as an error, because it does not cost the message, but it is
	// stored with the record and it still has to say what kind of fault it is.
	unreadableErr := func(raw string) error {
		m, err := ParseMessage(raw)
		if err != nil {
			t.Fatalf("ParseMessage(%q): %v", raw, err)
		}
		_, unreadable, _, err := m.Records()
		if err != nil || len(unreadable) == 0 {
			t.Fatalf("Records(%q) = %d unreadable, %v; want one unreadable record", raw, len(unreadable), err)
		}
		return unreadable[0].Err
	}
	second := func(_ any, err error) error { return err }

	return []errorPath{
		// Framing: the stream is the casualty, not the message.
		{"framing, truncated tail", scannerErr("Bag@GetInfo@$Finish@Pong"), Fatal},
		{"framing, over the bound", scannerErr(strings.Repeat("A", MaxMessageSize+1) + "@$"), Fatal},

		// The envelope: one message, and the stream is still good.
		{"envelope, no separator", second(ParseMessage("GetInfo")), Malformed},
		{"envelope, empty source", second(ParseMessage("@GetInfo")), Malformed},
		{"envelope, empty function", second(ParseMessage("Bag@")), Malformed},

		// Records: same again, one message.
		{"record, pair without =", second(ParseRecord("c=1|garbage")), Malformed},
		{"record, empty key", second(ParseRecord("=5")), Malformed},
		{"record, duplicate key", second(ParseRecord("c=1|c=9")), Malformed},

		{"passing, no data", recordsErr("10KM@Passing"), Malformed},
		{"passing, no record", recordsErr("10KM@Passing@1016"), Malformed},
		{"passing, empty number", recordsErr("10KM@Passing@t=13:11:30.904|c=1@"), Malformed},
		{"passing, a record where the number goes", recordsErr("10KM@Passing@t=13:11:30.904|c=1@c=2"), Malformed},
		{"passing, an empty record", unreadableErr("10KM@Passing@t=13:11:30.904|c=1@@1016"), Malformed},

		// A well-formed message this agent has nothing to do with.
		{"records asked of the wrong function", recordsErr("Test@AckPing"), Unsupported},

		// Our own faults. Fatal because they are not the peer's doing and
		// carrying on would mean silently failing to acknowledge.
		{"encoder, name the wire cannot carry", second(NewEncoder("a@b")), Fatal},
		{"encoder, empty name", second(NewEncoder("")), Fatal},
		{"encoder, name with a line break", second(NewEncoder("\r\nTest")), Fatal},
		{"encoder, empty message number", ackErr(""), Fatal},
		{"encoder, number that never came off the wire", ackErr("1@2"), Fatal},
	}
}
