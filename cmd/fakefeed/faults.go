package main

import (
	"fmt"
	"net"
	"strings"
)

// The ways this feed can behave badly, each one a thing Timing & Scoring or the
// network between it and the agent can actually do.
//
// They are named for what this program does, not for what the agent should do
// about it. Which of the three severities the agent picks — fatal to the
// connection, fatal to one message, or ignore it — is the thing being watched,
// and naming a fault after the expected answer is how you stop noticing the
// wrong one.
const (
	faultGarbage   = "garbage"   // a message that is not V2 at all
	faultSplit     = "split"     // one message delivered in two writes
	faultDuplicate = "duplicate" // the same passing sent twice, unprompted
	faultDrop      = "drop"      // the connection reset, mid-race, no goodbye
	faultHalfClose = "halfclose" // stops sending, keeps reading
	faultUnknown   = "unknown"   // a valid V2 function the agent has no handler for
)

// faultPlan is what to do and when.
type faultPlan struct {
	Modes map[string]bool
	After int // messages to send before the fault fires
	conn  net.Conn
	fired map[string]bool
}

// newFaultPlan validates the flags, and takes no connection.
//
// Everything that can be wrong about the arguments is decided before anything
// is opened. It was the other way round once, and "-faults explode" reported
// "connection refused" — the wrong complaint, and only if the agent happened to
// be down. A program that dials first tells you about your typo last.
func newFaultPlan(modes []string, after int) (*faultPlan, error) {
	p := &faultPlan{Modes: map[string]bool{}, After: after, fired: map[string]bool{}}
	for _, m := range modes {
		m = strings.TrimSpace(m)
		if m == "" {
			continue
		}
		switch m {
		case faultGarbage, faultSplit, faultDuplicate, faultDrop, faultHalfClose, faultUnknown:
			p.Modes[m] = true
		default:
			return nil, fmt.Errorf("unknown fault %q", m)
		}
	}
	return p, nil
}

// bind gives the plan the connection the drop and half-close faults act on.
func (p *faultPlan) bind(conn net.Conn) { p.conn = conn }

func (p *faultPlan) due(mode string, sent int) bool {
	if p == nil || !p.Modes[mode] || sent < p.After || p.fired[mode] {
		return false
	}
	p.fired[mode] = true
	return true
}

// corrupt damages the message on its way out.
//
// This is why the wire format is written by hand in this program. An encoder
// that refuses to emit a value containing a structural character — which is
// what the agent's own encoder does, correctly — cannot produce any of these.
func (p *faultPlan) corrupt(msg string, sent int) string {
	switch {
	case p.due(faultGarbage, sent):
		// Not a message at all. The agent should discard this one and keep the
		// connection: malformed is fatal to a message, not to a link.
		return "this is not a message" + terminator

	case p.due(faultUnknown, sent):
		// Well-formed V2 the agent has no handler for. The specification says
		// ignore it, so this must cost nothing at all — not the message, not
		// the connection.
		return "10KM" + fieldSep + "Heartbeat" + fieldSep + "1" + terminator
	}
	return msg
}

// after runs the faults that fire between messages.
//
// It returns an extra message for the caller to send rather than sending it
// here, because the caller owns the outstanding set and an untracked message is
// a message nothing waits for. Writing it directly — which is how this was
// first written — let Run finish as soon as the real passing was acknowledged,
// closing the connection before the agent had read the extra one. The test
// caught it a quarter of the time under the race detector, and real Timing &
// Scoring would expect an acknowledgement for it in any case.
func (p *faultPlan) after(f *feed) (extra, number string, err error) {
	switch {
	case p.due(faultDuplicate, f.sent):
		// The same passing again, immediately, with a new message number. The
		// number is not part of the event's identity — deliberately, since it
		// varies between transmissions — so the outbox should store one event
		// and the board should count one duplicate.
		f.log.Info("sending a passing twice on purpose")
		number = f.nextNumber()
		return passing("10KM", []record{{
			Time: "13:11:30.904", Chip: "0001000", Type: "UH", Date: "120606",
			Lap: "1", Device: "4", Reader: "0", Antenna: "00001111",
			Gate: "0", Bib: "41", Name: "41",
		}}, number), number, nil

	case p.due(faultDrop, f.sent):
		// A reset rather than a close: no FIN, no goodbye, the way a pulled
		// cable or a crashed exporter looks. Anything unacknowledged is still
		// unacknowledged, and this program exits rather than pretending to
		// reconnect — reconnecting is the drill's job, by running it again.
		f.log.Warn("dropping the connection without warning")
		if tcp, ok := p.conn.(*net.TCPConn); ok {
			tcp.SetLinger(0)
		}
		p.conn.Close()
		return "", "", fmt.Errorf("connection dropped on purpose after %d messages", f.sent)

	case p.due(faultHalfClose, f.sent):
		// Stops sending but keeps reading. A server that treats this as a
		// disconnect throws away the acknowledgements it still owes.
		f.log.Warn("half-closing: no more passings, still listening")
		if tcp, ok := p.conn.(*net.TCPConn); ok {
			return "", "", tcp.CloseWrite()
		}
	}
	return "", "", nil
}

// send puts the message on the wire, splitting it if that fault is due.
func (p *faultPlan) send(f *feed, msg string) error {
	if p.due(faultSplit, f.sent) {
		f.log.Info("splitting a message across two writes, through the terminator")
		return p.split(f, msg)
	}
	return f.write(msg)
}

// split writes a message in two pieces with the terminator straddling them.
//
// It is the one fault here aimed at a specific line of the agent rather than at
// a behaviour: the framing has to work on the accumulated buffer, because "@"
// can arrive in one packet and "$" in the next. A scanner that looked at each
// read on its own would find no terminator in either half and hang until the
// idle watchdog closed the connection.
func (p *faultPlan) split(f *feed, msg string) error {
	cut := len(msg) - 1 // between the "@" and the "$"
	if err := f.write(msg[:cut]); err != nil {
		return err
	}
	return f.write(msg[cut:])
}
