package protocol

import (
	"errors"
	"fmt"
	"strings"
	"unicode/utf8"
)

const (
	fieldSep = "@"
	pairSep  = "|"
	kvSep    = "="
)

// ErrMalformed reports a message this package cannot read at all, as opposed to
// one it can read and does not recognise. The two need opposite handling —
// unreadable is a fault, unrecognised is routine — and part 4 splits this into
// the full taxonomy.
var ErrMalformed = errors.New("protocol: malformed message")

// Message is one framed message split into the three parts the grammar defines:
//
//	SourceName@Function[@Data]@$
//
// Only these three are positional, because the grammar gives no other way to
// read them. Data is kept exactly as it arrived, in wire order, because what a
// data field means is decided by Function and not by the envelope: for a
// Passing they are chip records followed by a message number, for an AckPong
// they are a version and two field lists.
type Message struct {
	Source   string
	Function string
	Data     []string
}

// ParseMessage splits a framed message — one with its "@$" already stripped by
// the scanner — into source, function and data fields.
//
// It takes a string rather than a []byte on purpose. The conversion at the call
// site copies once, and every field below is then a substring sharing that one
// immutable backing, so a parsed Message can outlive the Scanner buffer it came
// from. Parsing from Bytes would alias that buffer and hand callers fields that
// change under them on the next Scan.
//
// The function name is not checked against any list. A name this agent does not
// implement is not a malformed message, and conflating the two would turn a
// protocol extension into a fault.
func ParseMessage(s string) (Message, error) {
	fields := strings.Split(s, fieldSep)
	if len(fields) < 2 {
		return Message{}, fmt.Errorf("%w: no %q separating source from function, in %q",
			ErrMalformed, fieldSep, excerpt(s))
	}
	m := Message{Source: fields[0], Function: fields[1]}
	if m.Source == "" {
		return Message{}, fmt.Errorf("%w: empty source name, in %q", ErrMalformed, excerpt(s))
	}
	if m.Function == "" {
		return Message{}, fmt.Errorf("%w: empty function name, in %q", ErrMalformed, excerpt(s))
	}
	if len(fields) > 2 {
		m.Data = fields[2:]
	}
	return m, nil
}

// Record is one data field read as key/value pairs.
//
// A map rather than an ordered structure, because the specification states that
// the order of pairs within a message is not guaranteed. A map cannot be
// indexed by position, so the guarantee the vendor declines to give is one this
// type cannot accidentally come to rely on.
//
// It is deliberately untyped and uninterpreted. The same key means different
// things in different records — n is bib text in a Passing, the marker name in
// a Marker and the device name in a DeviceInfo — so there is no correct global
// mapping from key to field, and this layer does not attempt one.
type Record map[string]string

// ParseRecord reads one data field of the form key=value|key=value.
//
// Unknown keys are kept rather than rejected: the specification says servers
// that do not recognise a new key should ignore it, so a parser that refused
// would break on the vendor's next release.
func ParseRecord(s string) (Record, error) {
	if s == "" {
		return Record{}, nil
	}
	pairs := strings.Split(s, pairSep)
	r := make(Record, len(pairs))
	for _, p := range pairs {
		k, v, ok := strings.Cut(p, kvSep)
		if !ok {
			return nil, fmt.Errorf("%w: %q is not key%svalue", ErrMalformed, excerpt(p), kvSep)
		}
		if k == "" {
			return nil, fmt.Errorf("%w: empty key in %q", ErrMalformed, excerpt(p))
		}
		if _, dup := r[k]; dup {
			return nil, fmt.Errorf("%w: key %q appears twice, which is what a value "+
				"containing %q looks like from here", ErrMalformed, k, pairSep)
		}
		r[k] = v
	}
	return r, nil
}

const excerptMax = 64

// excerpt bounds what a parse error quotes back. A Passing can be tens of
// kilobytes, and an error naming the whole of one is an error nobody reads.
//
// The cut steps back to the start of a character, so it does not split one,
// but at most utf8.UTFMax-1 bytes: a character is no longer than that, so a
// start further back is not there to find. Text that is not UTF-8 at all is
// cut at excerptMax instead. Stepping back with no limit kept nothing of 65
// bytes that were all continuation bytes; found by the verifier on 22 Nov
// 2026.
func excerpt(s string) string {
	if len(s) <= excerptMax {
		return s
	}
	end := excerptMax
	for i := 0; i < utf8.UTFMax-1 && !utf8.RuneStart(s[end]); i++ {
		end--
	}
	if !utf8.RuneStart(s[end]) {
		end = excerptMax
	}
	return s[:end] + "..."
}
