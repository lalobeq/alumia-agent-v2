package protocol

import (
	"bufio"
	"errors"
)

// Severity answers the only question a caller really has about an error from
// this package: how much has to be thrown away.
//
// It is a property of the damage, not of the wrongness. Two errors with
// nothing else in common share a severity when they cost the same thing, and
// that is the distinction worth encoding — a caller that branches on anything
// finer is branching on something it cannot act on differently.
type Severity int

const (
	// Fatal means the byte stream can no longer be trusted, so the connection
	// goes. After a framing failure there is no way back: the format has no
	// resynchronisation marker, so the next apparent boundary is a guess, and a
	// guessed boundary hands the parser a message nobody sent.
	//
	// This is the zero value deliberately. An error nothing recognises should
	// cost a connection rather than be waved through, and the zero value is
	// what an incomplete switch or an uninitialised variable produces.
	Fatal Severity = iota

	// Malformed means this one message could not be read, while the stream
	// around it still frames correctly. It costs one message and nothing else.
	//
	// The response is to log it and, specifically, NOT to acknowledge it.
	// Acknowledging a message that could not be read is the one response that
	// loses data permanently. Declining is not a recovery, though: Timing &
	// Scoring resends anything unacknowledged every 20 seconds, but it resends
	// the same bytes, which fail the same way. It is simply the only answer
	// there is for a message with no envelope or no usable number, because
	// there is nothing that could be acknowledged.
	//
	// A record that cannot be read, inside a Passing or Marker that otherwise
	// can, is not this case. Records returns it apart from the rest, so that it
	// is stored with them and the message is acknowledged; treating it as this
	// case cost the good records beside it, for ever.
	Malformed

	// Unsupported means the message was read perfectly well and this agent has
	// nothing to do with it. It costs nothing and the reading continues.
	//
	// The specification is explicit that new keys and messages may appear and
	// that a server should ignore what it does not recognise, so this category
	// is a protocol requirement rather than a convenience.
	Unsupported
)

func (s Severity) String() string {
	switch s {
	case Malformed:
		return "malformed"
	case Unsupported:
		return "unsupported"
	default:
		return "fatal"
	}
}

// ErrUnsupported marks valid V2 that this agent does not implement. Callers
// wrap it when they meet a function they have no handler for, so that a
// protocol extension classifies as routine rather than as a fault.
var ErrUnsupported = errors.New("protocol: unsupported")

// SeverityOf classifies an error, defaulting to Fatal for anything it does not
// recognise — including errors from outside this package, which is what a
// caller's io failures and its own wrapping will look like from here.
//
// Defaulting to Fatal is safe only because of a property of this protocol:
// dropping a connection costs nothing. Timing & Scoring reconnects on its own
// and resends everything it has not had acknowledged, so a connection closed in
// doubt is a connection reopened a moment later with the same data behind it.
// The opposite default — carry on and hope — has no such backstop.
//
// Call it only with a non-nil error. A nil reports Fatal, on the same principle
// that governs everything else it does not recognise.
func SeverityOf(err error) Severity {
	switch {
	case errors.Is(err, ErrUnsupported):
		return Unsupported
	case errors.Is(err, ErrMalformed):
		return Malformed
	// This case changes nothing: both would reach the same answer through the
	// default below, and no test can tell it from its absence. It is here to
	// record that the two ways framing can fail were decided rather than swept
	// up — ErrTooLong especially, since a message over the bound could be
	// skipped past instead, and that means trusting a peer which has just done
	// something impossible. The reconnect costs less than the doubt.
	case errors.Is(err, ErrTruncated), errors.Is(err, bufio.ErrTooLong):
		return Fatal
	default:
		return Fatal
	}
}
