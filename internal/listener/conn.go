package listener

import (
	"context"
	"log/slog"
	"net"

	"github.com/lalobeq/alumia-agent-v2/internal/protocol"
)

// Deliver is given every message read from a connection, in the order it
// arrived. It does not report failure, because nothing yet depends on whether
// it succeeded: the acknowledgement path arrives in part 4, and that is what
// will need to know.
type Deliver func(ctx context.Context, m protocol.Message)

// Handle returns a Handler that reads framed messages off a connection and
// gives each one to deliver.
//
// It reads and never writes. A conversation needs replies — an AckPong is what
// selects protocol version 2, and without it Timing & Scoring sends nothing
// this agent can read — and those belong with the acknowledgements in part 4,
// where the rule about what may be acknowledged and when can be stated and
// tested in one place.
func Handle(deliver Deliver, log *slog.Logger) Handler {
	if log == nil {
		log = slog.Default()
	}

	return func(ctx context.Context, conn net.Conn) {
		peer := conn.RemoteAddr().String()

		// The scanner carries the memory bound: one message at a time, capped,
		// with a buffer that starts small and grows only if a large Passing
		// actually arrives.
		s := protocol.NewScanner(conn)

		for s.Scan() {
			m, err := protocol.ParseMessage(s.Text())
			if err == nil {
				deliver(ctx, m)
				continue
			}
			// The return is unreachable today: ParseMessage only ever reports
			// malformed, so survivable is always true here. It stays because
			// honouring the taxonomy at every call site is the point of having
			// one — a parse error that later becomes fatal would otherwise be
			// read past. No test can distinguish this from `continue`.
			if !survivable(log, peer, err) {
				return
			}
		}

		// Scan returning false is not by itself an end of stream: a message over
		// the bound and a peer that vanished mid-message both look like this,
		// and only Err tells them apart from a clean close.
		if err := s.Err(); err != nil {
			survivable(log, peer, err)
		}
	}
}

// survivable logs err at a level matching what it costs, and reports whether
// the connection outlives it.
//
// The taxonomy decides, rather than this function guessing. Anything fatal ends
// the connection — cheap here, because Timing & Scoring reconnects on its own
// and resends whatever it has not had acknowledged.
func survivable(log *slog.Logger, peer string, err error) bool {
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
