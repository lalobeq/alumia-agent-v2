package listener

import (
	"errors"
	"fmt"
	"net"
	"os"
	"time"
)

// messageLimitFactor and messageLimitFloor set the message limit: how long a
// connection may go without completing a message. Four times the idle
// timeout, and never less than ten minutes: 12 minutes at the default of 3.
//
// It is a second bound, looser by design, and not a replacement for the
// silence limit: a deadline on message length is the trap the silence limit
// exists to avoid, because it cuts a slow, healthy Passing. One is at most
// 256 KB, and even 50 KB at 1 KB/s arrives in under a minute. Derived rather
// than configured, so there is no second setting to get wrong.
//
// The floor because the multiple alone made a short idle timeout a short
// limit on message length. At 10 s, which the drills use, the limit was 40 s,
// and a 50 KB message at 1 KB/s needs 50; the sender resends the same bytes at
// the same speed, so the cut came back on every connection and the message
// never arrived. Found by the verifier on 21 Nov 2026. The cost: at a short
// idle timeout, a peer that never finishes a message holds a connection slot
// for up to ten minutes.
const (
	messageLimitFactor = 4
	messageLimitFloor  = 10 * time.Minute
)

// errNoMessage marks a connection closed by the message limit, so the log can
// say so: the peer is not silent, which is what the other limit reports, it is
// sending and never finishing.
var errNoMessage = errors.New("completed no message")

// idleConn closes the gap between "this connection is open" and "this
// connection is working", which TCP does not close on its own.
//
// TCP keepalive closes part of it. Go turns it on for every accepted
// connection: after 15 s of silence it probes every 15 s and gives up after
// nine unanswered probes, so a peer whose machine has vanished is found in
// about two and a half minutes. What it cannot see is a peer whose machine is
// up and whose program has hung: the operating system answers the probes on
// its behalf, and the connection looks healthy for ever. That is what this
// is for, and it does not depend on how the operating system is set up.
//
// The deadline is refreshed before every Read, so what it bounds is the pause
// between one arrival and the next. A deadline set once per message would bound
// something else entirely — how long the message takes — and would cut off a
// hundred-record Passing arriving over a slow link, which is the healthiest
// thing that can happen here.
//
// That alone left one hole. A peer that sends a byte just inside each idle
// period and never finishes a message is never silent, so it held a connection
// slot until 256 KB had arrived: years, at a byte every three minutes. limit
// closes it, counted from when the agent last began waiting for a message, and
// each Read's deadline is whichever of the two ends first.
type idleConn struct {
	net.Conn
	idle  time.Duration
	limit time.Duration // the larger of messageLimitFactor * idle and the floor

	since   time.Time // when the agent last began waiting for a message
	byLimit bool      // whether the deadline last set was the message limit's
}

// waiting restarts the message limit. It is called each time the agent begins
// waiting for a message: when the connection opens, and after each message has
// been handled rather than when it arrived, so that time spent on the agent's
// own work, a slow disk, never counts against the sender.
func (c *idleConn) waiting() { c.since = time.Now() }

// Read refreshes the deadline and then reads.
//
// idle must be positive; config.Validate guarantees it, and the validator says
// why there is no "disabled" value. A non-positive one makes every read time
// out at once, which is the right direction for that mistake to fail in: a
// watchdog that is silently off leaves a half-open socket holding a connection
// slot until the process restarts.
func (c *idleConn) Read(p []byte) (int, error) {
	deadline := time.Now().Add(c.idle)
	c.byLimit = false
	if end := c.since.Add(c.limit); end.Before(deadline) {
		deadline, c.byLimit = end, true
	}
	if err := c.Conn.SetReadDeadline(deadline); err != nil {
		return 0, err
	}
	n, err := c.Conn.Read(p)
	if err != nil && c.byLimit && errors.Is(err, os.ErrDeadlineExceeded) {
		err = fmt.Errorf("%w in %s: %w", errNoMessage, c.limit, err)
	}
	return n, err
}
