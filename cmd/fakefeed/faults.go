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

// garbageMessage is not V2 at all. The agent should discard it and keep the
// connection: malformed is fatal to a message, not to a link.
func garbageMessage() string { return "this is not a message" + terminator + lineEnd }

// unknownMessage is well-formed V2 carrying a function this agent has no
// handler for. The specification says ignore it, so it must cost nothing at all
// — not the message, not the connection.
func unknownMessage() string {
	return "10KM" + fieldSep + "Heartbeat" + fieldSep + "1" + terminator + lineEnd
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
func (p *faultPlan) after(f *feed, just []crossing) (extra, number string, err error) {
	switch {
	case p.due(faultDuplicate, f.sent):
		// The message that has just gone, again, with a new message number. The
		// number is not part of the event's identity — deliberately, since it
		// varies between transmissions — so the outbox should store nothing new
		// and the board should count a duplicate.
		//
		// It repeats the real message rather than inventing a passing, which is
		// the correction that makes this fault mean its name. Sending a made-up
		// record was sending a *different* passing: two events, no duplicate,
		// and an identity that changed on every transmission would have passed
		// the drill built on it.
		f.log.Info("sending a passing twice on purpose")
		number = f.nextNumber()
		return passing(just[0].Location, records(just), number), number, nil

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

// send puts the message on the wire, with whatever damage is due first.
//
// The bad messages are sent *in addition to* the real one, and are not tracked
// as outstanding. Both halves of that are corrections made by trying to use
// these faults in a drill.
//
// They were replacements at first, which destroyed the passings in the message
// they stood in for — so the "unknown function costs nothing" fault was itself
// losing twelve passings, and proving the opposite of its name. And because a
// replacement was still recorded as outstanding, the agent quite correctly
// never acknowledged it and the feed resent it every interval for ever: a drill
// that could not finish. Nothing waits for an acknowledgement that will never
// come.
func (p *faultPlan) send(f *feed, msg string) error {
	if p.due(faultGarbage, f.sent) {
		f.log.Info("sending something that is not a message at all")
		if err := f.write(garbageMessage()); err != nil {
			return err
		}
	}
	if p.due(faultUnknown, f.sent) {
		f.log.Info("sending a function this agent does not implement")
		if err := f.write(unknownMessage()); err != nil {
			return err
		}
	}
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
//
// The cut is found from the terminator, not counted from the end of the
// message. It was len(msg)-1 until messages gained a line end, and from then
// on it fell between the "\r" and the "\n": the fault still ran, the passing
// still arrived whole, the drill still passed — and the terminator went in one
// piece, so nothing it is named for was being tested.
func (p *faultPlan) split(f *feed, msg string) error {
	cut := strings.LastIndex(msg, terminator) + 1 // between the "@" and the "$"
	if err := f.write(msg[:cut]); err != nil {
		return err
	}
	return f.write(msg[cut:])
}
