package main

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"strings"
	"time"
)

// inflight is a message sent and not yet acknowledged.
type inflight struct {
	msg   string
	sent  time.Time
	tries int
}

// feed plays Timing & Scoring at the agent.
type feed struct {
	conn   net.Conn
	name   string
	log    *slog.Logger
	faults *faultPlan

	// window is how many messages may be unacknowledged before this stops
	// sending, and it is the most important number here.
	//
	// The agent's whole safety property — never acknowledge before it is on
	// disk — is only safe because the sender stops when it is not answered. A
	// feed that ignored acknowledgements would keep pushing into an agent whose
	// disk had gone, prove nothing, and make the drill in part 7 look like a
	// success. The vendor holds ten and then waits; so does this.
	window int

	// keepalive is how long the link may be silent before a Ping goes.
	//
	// It has to be comfortably under the agent's idle timeout, which is three
	// minutes by default. This is the behaviour that makes a long quiet
	// stretch — the half hour between an exporter connecting and the first
	// runner crossing — survivable, and it was missing entirely: the reply
	// reader had a case for AckPing and nothing ever sent the Ping it answers.
	keepalive time.Duration

	// resendAfter is how long an unacknowledged message waits before it goes
	// again. It is what produces duplicates at the agent, which is what the
	// content-derived identity in the outbox exists for — without it, dedupe is
	// never exercised from the wire at all.
	resendAfter time.Duration

	sent      int
	resent    int
	acked     int
	pinged    int
	ponged    int
	lastWrite time.Time
	outbound  int // the next message number
}

// Run plays the whole race and returns when everything has been acknowledged.
//
// All the state lives in this one goroutine. The reader is a separate goroutine
// because a socket read blocks and sending must not wait on it, but it owns
// nothing: it turns bytes into acknowledgements and posts them to a channel.
// The alternative — a map of outstanding messages guarded by a mutex and
// touched by both — is the shape that produces a data race under load, which is
// exactly when a feed is worth having.
func (f *feed) Run(ctx context.Context, msgs [][]crossing) error {
	if err := f.handshake(); err != nil {
		return err
	}

	acks := make(chan string, 64)
	readErr := make(chan error, 1)
	go func() { readErr <- f.readAcks(acks) }()

	outstanding := map[string]*inflight{}
	timer := time.NewTimer(time.Hour)
	defer timer.Stop()
	resend := time.NewTicker(f.resendAfter / 2)
	defer resend.Stop()

	quiet := time.NewTicker(f.keepalive / 2)
	defer quiet.Stop()

	start := time.Now()
	i := 0

	// The loop ends when everything has been sent and acknowledged; keepalives
	// are not tracked as outstanding, because nothing is owed for them.
	for i < len(msgs) || len(outstanding) > 0 {
		// due is nil while the window is full, which is the stall: this select
		// then waits for an acknowledgement or a resend and sends nothing. That
		// is the behaviour being modelled, not a limitation of the loop.
		var due <-chan time.Time
		if i < len(msgs) && len(outstanding) < f.window {
			wait := time.Until(start.Add(msgs[i][0].At))
			if wait < 0 {
				wait = 0
			}
			stopTimer(timer)
			timer.Reset(wait)
			due = timer.C
		}

		select {
		case <-ctx.Done():
			return ctx.Err()

		case err := <-readErr:
			return fmt.Errorf("the agent stopped talking after %d sent, %d acknowledged: %w",
				f.sent, f.acked, err)

		case number := <-acks:
			if number == "" {
				// A keepalive was answered. Nothing is outstanding for it.
				f.ponged++
				continue
			}
			if _, ok := outstanding[number]; !ok {
				// An acknowledgement for something not outstanding. Worth
				// saying out loud: it means the agent answered twice, or
				// answered a number nobody sent.
				f.log.Warn("acknowledgement for a message not outstanding", "number", number)
				continue
			}
			delete(outstanding, number)
			f.acked++

		case <-quiet.C:
			// Only when there is nothing else going on. A keepalive sent
			// alongside a stream of passings is noise: the passings are already
			// telling the agent the link is alive.
			if time.Since(f.lastWrite) < f.keepalive {
				continue
			}
			f.pinged++
			if err := f.write(ping(f.name)); err != nil {
				return err
			}

		case <-resend.C:
			for number, m := range outstanding {
				if time.Since(m.sent) < f.resendAfter {
					continue
				}
				m.tries++
				m.sent = time.Now()
				f.resent++
				f.log.Info("resending an unacknowledged message",
					"number", number, "try", m.tries+1)
				if err := f.write(m.msg); err != nil {
					return err
				}
			}

		case <-due:
			number := f.nextNumber()
			msg := passing(msgs[i][0].Location, records(msgs[i]), number)

			if err := f.faults.send(f, msg); err != nil {
				return err
			}
			outstanding[number] = &inflight{msg: msg, sent: time.Now()}
			f.sent++

			// An extra message from a fault is tracked like any other, or Run
			// would finish while it was still in flight. msgs[i] is still the
			// message just sent: the duplicate fault repeats it, so the index
			// advances afterwards.
			extra, extraNumber, err := f.faults.after(f, msgs[i])
			i++
			if err != nil {
				return err
			}
			if extra != "" {
				if err := f.write(extra); err != nil {
					return err
				}
				outstanding[extraNumber] = &inflight{msg: extra, sent: time.Now()}
				f.sent++
			}
		}
	}
	return nil
}

// handshake opens the link and checks the agent chose version 2.
//
// A bare AckPong is not a failure to connect; it is the agent silently agreeing
// to V1, where passings are fixed-width ReadLite and none of this program's
// messages mean what it thinks. Reporting it is the point: a feed that carried
// on would produce a race's worth of misparsed data and no error anywhere.
func (f *feed) handshake() error {
	if err := f.write(pong(f.name)); err != nil {
		return err
	}

	f.conn.SetReadDeadline(time.Now().Add(10 * time.Second))
	defer f.conn.SetReadDeadline(time.Time{})

	sc := newScanner(f.conn)
	if !sc.Scan() {
		return fmt.Errorf("no answer to Pong: %w", sc.Err())
	}
	reply := sc.Text()

	function, version, err := parseAck(reply)
	if err != nil {
		return err
	}
	if function != "AckPong" {
		return fmt.Errorf("answered %q, want AckPong", reply)
	}
	if version != version2 {
		return fmt.Errorf("the agent answered %q: the link is version 1, "+
			"and every passing after this would be misread", reply)
	}
	f.log.Info("connected", "agent", strings.SplitN(reply, fieldSep, 2)[0], "version", version)
	return nil
}

// version2 is the token that selects V2, and the only thing that does.
const version2 = "Version2.1"

// readAcks turns replies into message numbers until the connection ends.
func (f *feed) readAcks(acks chan<- string) error {
	sc := newScanner(f.conn)
	for sc.Scan() {
		function, number, err := parseAck(sc.Text())
		if err != nil {
			f.log.Warn("unreadable reply", "err", err)
			continue
		}
		switch function {
		case "AckPassing", "AckMarker":
			acks <- number
		case "AckPing":
			// The answer to a keepalive. Counted rather than ignored: an agent
			// that stopped answering them would look exactly like one that was
			// fine, right up until the connection died.
			acks <- ""
		default:
			f.log.Warn("unexpected reply", "function", function)
		}
	}
	if err := sc.Err(); err != nil {
		return err
	}
	return io.EOF
}

func (f *feed) write(msg string) error {
	_, err := io.WriteString(f.conn, msg)
	if err != nil {
		return fmt.Errorf("writing to the agent: %w", err)
	}
	f.lastWrite = time.Now()
	return nil
}

func (f *feed) nextNumber() string {
	f.outbound++
	return fmt.Sprintf("%d", f.outbound)
}

func records(cs []crossing) []record {
	out := make([]record, len(cs))
	for i, c := range cs {
		out[i] = c.Record
	}
	return out
}

// newScanner cuts the agent's replies on the terminator, written out here for
// the same reason the sending side is: reading the agent's framing with the
// agent's own framing code would make a bug in it invisible from both ends.
func newScanner(r io.Reader) *bufio.Scanner {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 4096), 256<<10)
	sc.Split(func(data []byte, atEOF bool) (int, []byte, error) {
		if i := bytes.Index(data, []byte(terminator)); i >= 0 {
			return i + len(terminator), data[:i], nil
		}
		if atEOF {
			return 0, nil, io.EOF
		}
		return 0, nil, nil
	})
	return sc
}

func stopTimer(t *time.Timer) {
	if !t.Stop() {
		select {
		case <-t.C:
		default:
		}
	}
}
