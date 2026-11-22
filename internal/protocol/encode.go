package protocol

import (
	"errors"
	"fmt"
	"strings"
)

// Function names, both directions.
const (
	FuncPong       = "Pong"
	FuncAckPong    = "AckPong"
	FuncPing       = "Ping"
	FuncAckPing    = "AckPing"
	FuncPassing    = "Passing"
	FuncAckPassing = "AckPassing"
	FuncMarker     = "Marker"
	FuncAckMarker  = "AckMarker"
)

// Version2 is the token that selects protocol version 2, and the only thing
// that does. Timing & Scoring opens with the same Pong either way; an AckPong
// carrying this string gets key/value records, and one without it gets V1's
// fixed-width ReadLite. It is a constant because a typo at a call site would
// change the format of every passing that followed, and report nothing.
const Version2 = "Version2.1"

// structural lists the characters the format gives meaning to. It defines no
// way to escape any of them, so anything of ours that reaches the wire is
// checked once for all three rather than quoted.
const structural = fieldSep + pairSep + "$"

// keyTime is the time of day a Passing or Marker happened at. Records needs a
// record to have one; see there for why.
const keyTime = "t"

// Unreadable is a record inside a Passing or Marker that could not be read:
// ParseRecord refused it, or it has no time (see Records).
//
// It is handed on rather than dropped. The message around it is still
// acknowledged once everything in it is stored, so after that the sender has
// forgotten it, and this is the only copy: the store keeps Raw as it arrived.
type Unreadable struct {
	Raw string // the record exactly as it arrived, between its two separators
	Err error  // why it could not be read

	// Message is every record of the message it came in, as they arrived,
	// with the separator between them, and Index is its place among them,
	// from 0. The store names it by both, and by Raw: its text alone did not
	// tell two apart. A name typed as Lap@B leaves the same B in every message
	// that carries it, and the empty field of Lap@ is the same everywhere, so
	// a second message's leftover was taken for the first's and not stored,
	// although its message was acknowledged. Found by the verifier on 21 Nov
	// 2026.
	Message string
	Index   int
}

// Records splits a Passing or Marker into its records and the message number
// that acknowledges it. Those two functions share a shape the rest do not:
//
//	(LocationName)@Passing@(Record1)[@(RecordN)]@messageNumber@$
//
// The number is returned as it arrived and is never converted. It identifies
// the message to the sender, so "007" and "7" are not interchangeable, and
// nothing here needs its value — only its bytes, to hand back.
//
// A record that cannot be read does not cost the message. It is returned in
// unreadable, the rest in recs, in the order they arrived. Failing the whole
// message instead meant the 99 good records beside one bad one were never
// stored, and since the sender resends the same bytes, never would be: the
// same refusal every 20 seconds, for ever. A Marker's name is typed by an
// operator, and the format has no way to escape a "|" or an "=" in it.
//
// An empty field is unreadable too, not an empty record. It is what a value
// ending in "@" leaves behind: a Marker named "Lap@" arrives as "n=Lap@@4", the
// name reads as "Lap", and the empty field after it is the only sign it was
// cut. Read as a record, it was stored as a passing with nothing in it and
// reported nowhere. ParseRecord still reads "" as an empty record, because the
// uploader parses stored records with it; the rule is here, where fields come
// off the wire.
//
// So is a record with no time, t, or an empty one. Every Passing and Marker
// carries t, and this agent never asks for fewer keys than the default. A
// value with a typed "@" in it is cut into pieces, and only the first keeps
// the t, so the rest are caught here, whatever they look like. Without this,
// a bib text typed as A@x=1 left x=1|b=997, which reads, and was stored and
// sent as a passing with a bib, no chip and no time; found by the verifier on
// 22 Nov 2026. The empty field above is the same rule, given its own message.
// It is the one key this layer looks at by name, and the cost is that a
// record from some future exporter without a t would be kept here and not
// sent. The first piece of a cut value still reads, with the value cut short.
//
// err is only for a message whose records cannot be told from its number: the
// wrong function, no records, or a last field that cannot be a number at all.
// That is an empty one, or one containing "=", which is a record sitting where
// the number goes because the sender left the number off; taking it as the
// number acknowledged a message whose last record was never stored.
//
// The number is not checked for being something the acknowledgement can write
// back out. A "|" or "$" in it comes back here with no error, and AckPassing or
// AckMarker refuses it. That order is deliberate: the records are stored first
// and the message is left unacknowledged, which the sender resends. Refusing
// here would leave the passings with the sender instead, resent the same way
// and never on disk.
func (m Message) Records() (recs []Record, unreadable []Unreadable, number string, err error) {
	// Unsupported rather than malformed: an AckPing is valid V2, perfectly
	// readable, and simply not a thing records can be taken out of. Calling it
	// malformed would put a well-formed message in the category that means the
	// sender got it wrong.
	if m.Function != FuncPassing && m.Function != FuncMarker {
		return nil, nil, "", fmt.Errorf("%w: %q carries no records and no message number",
			ErrUnsupported, m.Function)
	}
	if len(m.Data) < 2 {
		return nil, nil, "", fmt.Errorf("%w: %s needs at least one record and a message number, got %d data fields",
			ErrMalformed, m.Function, len(m.Data))
	}

	number = m.Data[len(m.Data)-1]
	if number == "" {
		return nil, nil, "", fmt.Errorf("%w: %s has an empty message number, so nothing could acknowledge it",
			ErrMalformed, m.Function)
	}
	if strings.Contains(number, kvSep) {
		return nil, nil, "", fmt.Errorf("%w: %s ends with %q where its message number goes, which is a "+
			"record, not a number", ErrMalformed, m.Function, excerpt(number))
	}

	fields := m.Data[:len(m.Data)-1]
	recs = make([]Record, 0, len(fields))
	for i, f := range fields {
		if f == "" {
			unreadable = append(unreadable, Unreadable{Raw: f, Index: i, Err: fmt.Errorf(
				"%w: an empty record, which is what a value ending in %q looks like from here",
				ErrMalformed, fieldSep)})
			continue
		}
		r, err := ParseRecord(f)
		if err != nil {
			unreadable = append(unreadable, Unreadable{Raw: f, Index: i, Err: err})
			continue
		}
		if r[keyTime] == "" {
			unreadable = append(unreadable, Unreadable{Raw: f, Index: i, Err: fmt.Errorf(
				"%w: a record with no time, which is what the rest of a value cut by a typed %q looks like",
				ErrMalformed, fieldSep)})
			continue
		}
		recs = append(recs, r)
	}
	if len(unreadable) > 0 {
		whole := strings.Join(fields, fieldSep)
		for i := range unreadable {
			unreadable[i].Message = whole
		}
	}
	return recs, unreadable, number, nil
}

// Encoder writes the agent to Timing & Scoring direction. It holds the name
// this agent answers to, which leads every message it sends.
type Encoder struct {
	name string
}

// NewEncoder checks the server name once, here, rather than on every message.
// The name is copied onto the wire unaltered — there is no escaping to fall
// back on — so a name carrying a structural character would corrupt not just
// one message but every message for the life of the process. That is worth
// refusing to start over.
func NewEncoder(serverName string) (*Encoder, error) {
	if err := CheckName(serverName); err != nil {
		return nil, fmt.Errorf("protocol: server name: %w", err)
	}
	return &Encoder{name: serverName}, nil
}

// CheckName reports whether a string of ours may be put on the wire as it is.
//
// A line break is refused as well as the structural characters, anywhere in
// the name. Framing skips line breaks in front of a message, because Timing &
// Scoring writes "\r\n" after every one, so a name beginning with one read back
// as a shorter name, or as none. Only the front is affected, but a name is one
// line, and one rule is easier to state than two. They are not added to
// structural, which also governs message numbers, where a line break harms
// nothing.
//
// It is exported so that config can refuse a bad agent_id at validate time
// rather than leaving NewEncoder to refuse it at run time, at a venue, with
// somebody standing there. Two copies of this rule would be worse than one:
// they would agree until the day the format grew a fourth structural character
// and only one of them was updated.
func CheckName(name string) error {
	if name == "" {
		return errors.New("it is empty, and every message begins with it")
	}
	if i := strings.IndexAny(name, structural); i >= 0 {
		return fmt.Errorf("%q contains %q at %d, which the format gives meaning to "+
			"and offers no way to escape", name, name[i:i+1], i)
	}
	if i := strings.IndexAny(name, "\r\n"); i >= 0 {
		return fmt.Errorf("%q contains a line break at %d, and a name is one line: "+
			"line breaks in front of a message are skipped as the space between messages", name, i)
	}
	return nil
}

// Name returns the name this encoder puts on every message.
func (e *Encoder) Name() string { return e.name }

// AckPong answers the Pong that opens a connection, and selects version 2.
//
// The protocol also allows the reply to name which fields Timing & Scoring
// should report. That is deliberately not implemented: the default set already
// carries chip code, chip type, time, date, lap and bib, which is everything
// this agent relays, and an unused parameter is a way to be misconfigured.
func (e *Encoder) AckPong() string { return e.msg(FuncAckPong, Version2) }

// AckPing answers a liveness check from Timing & Scoring.
func (e *Encoder) AckPing() string { return e.msg(FuncAckPing) }

// AckPassing acknowledges a Passing by echoing its message number.
//
// Nothing may call this before the passing is on disk. The acknowledgement is a
// promise that the data is durable, and it is the one promise this program
// exists to keep.
func (e *Encoder) AckPassing(number string) (string, error) { return e.ack(FuncAckPassing, number) }

// AckMarker acknowledges a Marker, which is required whether or not the marker
// is kept. Timing & Scoring resends anything unacknowledged every 20 seconds,
// so discarding a marker silently does not end the marker — it only ends the
// quiet.
func (e *Encoder) AckMarker(number string) (string, error) { return e.ack(FuncAckMarker, number) }

func (e *Encoder) ack(function, number string) (string, error) {
	if number == "" {
		return "", fmt.Errorf("protocol: %s needs a message number", function)
	}
	// Every structural character, not just the separator. An earlier version
	// checked only "@", on the reasoning that a number came from a split on "@"
	// and so could not contain one — which was true and beside the point. The
	// fuzz test found it in a second: a number beginning with "$" completes the
	// terminator using the separator written in front of it, so AckPassing("$")
	// produced "name@AckPassing@$@$", which frames as two messages.
	//
	// Refusing does mean an unacknowledged message the sender will retry. That
	// is the better of the two: a corrupt frame desynchronises the far end's
	// parser as well, and a message number carrying a structural character
	// means something upstream is already wrong.
	if i := strings.IndexAny(number, structural); i >= 0 {
		return "", fmt.Errorf("protocol: message number %q contains %q at %d, which the format "+
			"gives meaning to and offers no way to escape", number, number[i:i+1], i)
	}
	return e.msg(function, number), nil
}

// msg assembles SourceName@Function[@Data]@$, which is the only place in this
// package that writes the format rather than reading it.
func (e *Encoder) msg(function string, data ...string) string {
	var b strings.Builder
	b.WriteString(e.name)
	b.WriteString(fieldSep)
	b.WriteString(function)
	for _, d := range data {
		b.WriteString(fieldSep)
		b.WriteString(d)
	}
	b.Write(terminator)
	return b.String()
}
