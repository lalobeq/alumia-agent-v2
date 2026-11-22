package listener

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"time"

	"github.com/lalobeq/alumia-agent-v2/internal/protocol"
)

// Batch is one Passing or Marker, ready to be made durable.
//
// Unreadable are the records in it that could not be read. They are part of
// the batch, not left out of it: the acknowledgement covers the whole message,
// so a sink must keep them as well, or acknowledge records it never stored.
type Batch struct {
	Location   string // the SourceName off the wire, not anything configured
	Function   string // protocol.FuncPassing or protocol.FuncMarker
	Records    []protocol.Record
	Unreadable []protocol.Unreadable
}

// Sink is handed every Passing and Marker that arrives.
//
// Returning nil is a promise that the batch is durable — its unreadable records
// included — and it is the only thing that produces an acknowledgement.
// Nothing else in this package sends one for a passing, so the promise cannot
// be made by accident.
//
// Returning an error is not a loss. Timing & Scoring holds up to ten
// unacknowledged messages and then waits, so declining to answer stalls the
// sender and leaves the passings with it, which is where they are safest until
// this succeeds.
type Sink func(ctx context.Context, b Batch) error

// Handle returns a Handler that reads framed messages off a connection,
// answers the ones this agent implements, and gives every Passing and Marker
// to sink.
//
// idle bounds both directions: how long a connection may stay silent, and how
// long a reply may take to go out. A peer that has stopped reading blocks a
// write exactly as thoroughly as a peer that has stopped writing blocks a read.
//
// Reading and replying happen on the one goroutine, in that order. There is no
// writer goroutine, so there is no lock and no question about what order two
// replies reach the wire in.
func Handle(sink Sink, enc *protocol.Encoder, idle time.Duration, log *slog.Logger) Handler {
	return handle(sink, enc, idle, messageLimitFloor, log)
}

// handle is Handle with the message limit's floor given, so that the tests of
// the limit can bring it down to an idle timeout of a few hundred
// milliseconds. Everything else, the program and every other test, goes
// through Handle and gets the floor it has in production.
func handle(sink Sink, enc *protocol.Encoder, idle, floor time.Duration, log *slog.Logger) Handler {
	if log == nil {
		log = slog.Default()
	}

	return func(ctx context.Context, conn net.Conn) {
		s := &session{
			conn: conn,
			enc:  enc,
			sink: sink,
			idle: idle,
			log:  log,
			peer: conn.RemoteAddr().String(),
		}

		// The scanner carries the memory bound: one message at a time, capped,
		// with a buffer that starts small and grows only if a large Passing
		// actually arrives. idleConn carries the time bounds: the silence
		// limit, and the looser message limit.
		ic := &idleConn{Conn: conn, idle: idle, limit: max(messageLimitFactor*idle, floor)}
		sc := protocol.NewScanner(ic)

		// ic.waiting runs after every message, the continue below included, so
		// the message limit restarts once each one has been handled.
		for ic.waiting(); sc.Scan(); ic.waiting() {
			// A stop has been asked for. Whatever is still in the buffer is
			// left unanswered: none of it is acknowledged, so the sender still
			// holds it and sends it again to whoever starts next. Handing it to
			// the sink after the stop only produced a write that failed because
			// the stop had cancelled it, and an ERROR line apiece, in the log
			// somebody reads to see whether the agent stopped cleanly.
			if ctx.Err() != nil {
				return
			}

			// The exact bytes, before anything tries to understand them.
			//
			// Before ParseMessage on purpose. A message the parser rejects is
			// the one worth having in full, and the error it produces carries
			// only a 64-character excerpt — enough to recognise a problem and
			// not enough to diagnose one. This is what turns "it discarded a
			// message" into "it discarded this message".
			//
			// At debug, so an agent running at info pays nothing: slog decides
			// before the arguments are formatted. Turned on by one line in the
			// configuration, which is what a first meeting with a real
			// exporter is for.
			log.Debug("received", "peer", s.peer, "raw", sc.Text())

			m, err := protocol.ParseMessage(sc.Text())
			if err != nil {
				// The return is unreachable today: ParseMessage only ever
				// reports malformed, so survivable is always true here. It
				// stays because honouring the taxonomy at every call site is
				// the point of having one.
				if !survivable(log, s.peer, err) {
					return
				}
				continue
			}
			if !s.dispatch(ctx, m) {
				return
			}
		}

		// Scan returning false is not by itself an end of stream: a message
		// over the bound, a peer that vanished mid-message and a connection
		// that went quiet all look like this, and only Err tells them apart
		// from a clean close.
		if err := sc.Err(); err != nil {
			survivable(log, s.peer, err)
		}
	}
}

// session is one connection's worth of state. It exists so the reply path has
// somewhere to live that is not a stack of closures.
type session struct {
	conn net.Conn
	enc  *protocol.Encoder
	sink Sink
	idle time.Duration
	log  *slog.Logger
	peer string

	warned map[string]bool // the unknown functions already warned about
}

// dispatch handles one message and reports whether the connection survives it.
func (s *session) dispatch(ctx context.Context, m protocol.Message) bool {
	switch m.Function {
	case protocol.FuncPong:
		// The reply that selects protocol version 2. Answering without it
		// leaves the link in V1, where chip records are fixed-width and
		// nothing that follows can be read.
		return s.reply(s.enc.AckPong())

	case protocol.FuncPing:
		return s.reply(s.enc.AckPing())

	case protocol.FuncPassing, protocol.FuncMarker:
		return s.store(ctx, m)

	default:
		// Valid V2 this agent has no handler for. The specification says a
		// server should ignore what it does not recognise, so a vendor
		// addition must not take the connection down.
		s.unknownFunction(m)
		return true
	}
}

// implemented reports whether dispatch has a case for function. It must list
// the same functions as dispatch does.
func implemented(function string) bool {
	switch function {
	case protocol.FuncPong, protocol.FuncPing, protocol.FuncPassing, protocol.FuncMarker:
		return true
	}
	return false
}

// unknownFunctionsWarned bounds how many different unknown functions one
// connection is warned about. Past it they go to debug, so a peer that sends
// a new name in every message cannot grow the set without end.
const unknownFunctionsWarned = 8

// unknownFunction says that m is being ignored: at Warn, once per function on
// a connection, and at debug after that.
//
// Timing & Scoring sends nothing on its own that this agent does not
// implement, so an unknown function is either the vendor adding one, worth one
// line, or a location name with an "@" in it. The format cannot escape an
// "@", so that moves every field one place right: Fin@ish reads as location
// Fin sending a function called ish, and everything from it is ignored, its
// Pong included. Nothing is lost, since the sender keeps what is not
// acknowledged, but the location never reaches the server. At debug only, as
// this was until 22 Nov 2026, nobody was told why; found by the verifier.
func (s *session) unknownFunction(m protocol.Message) {
	if s.warned[m.Function] || len(s.warned) >= unknownFunctionsWarned {
		s.log.Debug("ignoring a function this agent does not implement",
			"peer", s.peer, "location", m.Source, "function", m.Function)
		return
	}
	if s.warned == nil {
		s.warned = make(map[string]bool)
	}
	s.warned[m.Function] = true

	if len(m.Data) > 0 && implemented(m.Data[0]) {
		s.log.Warn("ignoring a location whose name seems to contain an \"@\", which the format "+
			"cannot carry: nothing from it is answered or stored",
			"peer", s.peer, "location", m.Source+"@"+m.Function, "function", m.Data[0])
		return
	}
	s.log.Warn("ignoring a function this agent does not implement",
		"peer", s.peer, "location", m.Source, "function", m.Function)
}

// store is the one place an acknowledgement for data is produced, and the
// ordering in it is the whole program.
func (s *session) store(ctx context.Context, m protocol.Message) bool {
	recs, unreadable, number, err := m.Records()
	if err != nil {
		return survivable(s.log, s.peer, err)
	}

	b := Batch{Location: m.Source, Function: m.Function, Records: recs, Unreadable: unreadable}
	if err := s.sink(ctx, b); err != nil {
		// The write failed because the agent is stopping, not because the
		// disk did. Still no acknowledgement, and the sender keeps the message;
		// but it is the stop working as it should, so it is not an error, and
		// the connection is not kept for more.
		if stopping(ctx, err) {
			s.log.Info("stopping: the message in hand is not acknowledged, and the sender keeps it",
				"peer", s.peer, "location", m.Source, "function", m.Function, "number", number)
			return false
		}

		// No acknowledgement, deliberately. An acknowledgement says the data is
		// on disk, and it is not. Silence is not a loss: the sender holds ten
		// unacknowledged messages and then waits, so the passings stay with it
		// until this starts working again. Reading continues, because the disk
		// may come back and because the peer has done nothing wrong.
		s.log.Error("not acknowledging: these passings are not stored",
			"peer", s.peer, "location", m.Source, "function", m.Function,
			"records", len(recs)+len(unreadable), "err", err)
		return true
	}

	// Logged here, where the message number is known, so the line can be
	// matched to what Timing & Scoring shows, and once the sink has stored
	// it: logged before, it said the record was kept when the write then
	// failed. A warning, not an error: the record is not lost, it is stored
	// with its raw text and counted with the quarantined events, but nothing
	// will ever send it to the server.
	for _, u := range unreadable {
		s.log.Warn("a record could not be read; keeping it as it arrived, and it will not be sent",
			"peer", s.peer, "location", m.Source, "function", m.Function,
			"number", number, "record", u.Raw, "err", u.Err)
	}

	ack, err := s.acknowledgement(m.Function, number)
	if err != nil {
		// Stored but unacknowledgeable, because the message number carries a
		// character the wire format gives meaning to. The sender will send it
		// again; see the note on reply below for why that is survivable.
		s.log.Error("stored, but the message number cannot be acknowledged",
			"peer", s.peer, "number", number, "err", err)
		return true
	}
	return s.reply(ack)
}

// stopping reports whether err is the stop itself: ctx has been cancelled and
// err carries that cancellation. Both, because a write that fails for its own
// reason while the stop is arriving is still a real failure worth an error.
func stopping(ctx context.Context, err error) bool {
	return ctx.Err() != nil && errors.Is(err, ctx.Err())
}

func (s *session) acknowledgement(function, number string) (string, error) {
	if function == protocol.FuncMarker {
		return s.enc.AckMarker(number)
	}
	return s.enc.AckPassing(number)
}

// reply writes one message, under a deadline of its own.
//
// A failed write ends the connection: the peer is not listening, and nothing
// further can be said to it. When the failure comes after a successful store,
// the passings are on disk and the sender does not know it — so it will send
// them again on the next connection, and they will be stored twice. That
// duplicate is not avoidable here. It is why the store derives an event's
// identity from its content rather than generating one per parse, which is
// Phase 3.
func (s *session) reply(msg string) bool {
	// The other half of the conversation. Logged before the write rather than
	// after it, so a reply that fails to send still appears — the interesting
	// case is the one where this side said something and the peer never got
	// it, and a line written only on success would hide exactly that.
	s.log.Debug("replying", "peer", s.peer, "raw", msg)

	if err := s.conn.SetWriteDeadline(time.Now().Add(s.idle)); err != nil {
		return survivable(s.log, s.peer, err)
	}
	if _, err := io.WriteString(s.conn, msg); err != nil {
		// Wrapped so the log says which direction stalled. A write deadline
		// and a read deadline are the same error, and a peer that stopped
		// reading is a different fault from one that stopped sending.
		return survivable(s.log, s.peer, fmt.Errorf("writing a reply: %w", err))
	}
	return true
}

// survivable logs err at a level matching what it costs, and reports whether
// the connection outlives it.
//
// The taxonomy decides, rather than this function guessing. Anything fatal ends
// the connection — cheap here, because Timing & Scoring reconnects on its own
// and resends whatever it has not had acknowledged.
func survivable(log *slog.Logger, peer string, err error) bool {
	// This side closed the connection: a shutdown, or the listener going down.
	// It is the same trap the accept loop has, arriving by a different route —
	// reporting our own stop as a failure puts an error in the log every time
	// the agent exits cleanly, and an error log that cries wolf is not read on
	// the day it means something.
	if errors.Is(err, net.ErrClosed) {
		log.Debug("connection closed from this side", "peer", peer)
		return false
	}

	// Named before the taxonomy sees it. The taxonomy would call this fatal —
	// which is right — but say only "dropping the connection", and a link that
	// went quiet and a stream that went wrong need to be told apart by whoever
	// is reading the log at the venue. This is also the expected way a
	// connection ends when Timing & Scoring is simply shut down.
	// The message limit, before the silence one, because it is also a
	// deadline: the peer is sending and never finishing a message, which is
	// not what "stopped responding" means.
	if errors.Is(err, errNoMessage) {
		log.Info("closing a connection that has completed no message for too long", "peer", peer, "err", err)
		return false
	}
	if errors.Is(err, os.ErrDeadlineExceeded) {
		// The error is carried too, because a read deadline and a write
		// deadline are the same error and mean opposite things: a peer that
		// stopped sending, or one that stopped reading what it is sent.
		log.Info("closing a connection that stopped responding", "peer", peer, "err", err)
		return false
	}

	switch protocol.SeverityOf(err) {
	case protocol.Unsupported:
		log.Debug("ignoring a message this agent does not implement", "peer", peer, "err", err)
		return true
	case protocol.Malformed:
		// One message, and the stream around it still frames. It is deliberately
		// not acknowledged: silence is what asks the sender to send it again.
		log.Warn("discarding a message that could not be read", "peer", peer, "err", err)
		return true
	default:
		log.Error("dropping the connection", "peer", peer, "err", err)
		return false
	}
}
