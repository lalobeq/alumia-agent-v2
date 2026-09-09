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

// Records splits a Passing or Marker into its records and the message number
// that acknowledges it. Those two functions share a shape the rest do not:
//
//	(LocationName)@Passing@(Record1)[@(RecordN)]@messageNumber@$
//
// The number is returned as it arrived and is never converted. It identifies
// the message to the sender, so "007" and "7" are not interchangeable, and
// nothing here needs its value — only its bytes, to hand back.
func (m Message) Records() ([]Record, string, error) {
	// Unsupported rather than malformed: an AckPing is valid V2, perfectly
	// readable, and simply not a thing records can be taken out of. Calling it
	// malformed would put a well-formed message in the category that means the
	// sender got it wrong.
	if m.Function != FuncPassing && m.Function != FuncMarker {
		return nil, "", fmt.Errorf("%w: %q carries no records and no message number",
			ErrUnsupported, m.Function)
	}
	if len(m.Data) < 2 {
		return nil, "", fmt.Errorf("%w: %s needs at least one record and a message number, got %d data fields",
			ErrMalformed, m.Function, len(m.Data))
	}

	number := m.Data[len(m.Data)-1]
	if number == "" {
		return nil, "", fmt.Errorf("%w: %s has an empty message number, so nothing could acknowledge it",
			ErrMalformed, m.Function)
	}

	fields := m.Data[:len(m.Data)-1]
	recs := make([]Record, 0, len(fields))
	for i, f := range fields {
		r, err := ParseRecord(f)
		if err != nil {
			return nil, "", fmt.Errorf("record %d of %d: %w", i+1, len(fields), err)
		}
		recs = append(recs, r)
	}
	return recs, number, nil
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
