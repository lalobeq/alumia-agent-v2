package listener

import (
	"net"
	"time"
)

// idleConn closes the gap between "this connection is quiet" and "this
// connection is gone", which TCP does not close on its own.
//
// The deadline is refreshed before every Read, so what it bounds is the pause
// between one arrival and the next. A deadline set once per message would bound
// something else entirely — how long the message takes — and would cut off a
// hundred-record Passing arriving over a slow link, which is the healthiest
// thing that can happen here.
type idleConn struct {
	net.Conn
	idle time.Duration
}

// Read refreshes the deadline and then reads.
//
// idle must be positive; config.Validate guarantees it, and the validator says
// why there is no "disabled" value. A non-positive one makes every read time
// out at once, which is the right direction for that mistake to fail in: a
// watchdog that is silently off leaves a half-open socket holding a connection
// slot until the process restarts.
func (c *idleConn) Read(p []byte) (int, error) {
	if err := c.Conn.SetReadDeadline(time.Now().Add(c.idle)); err != nil {
		return 0, err
	}
	return c.Conn.Read(p)
}
