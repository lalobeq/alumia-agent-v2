// Package listener accepts connections from MYLAPS Timing & Scoring and hands
// each one to a handler. It owns sockets and goroutines and knows nothing about
// the wire format, which lives in internal/protocol.
package listener

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"sync"
	"time"

	"github.com/lalobeq/alumia-agent-v2/internal/config"
)

// Handler is given one accepted connection and the context governing it. It
// returns when the conversation is over; the connection is closed afterwards
// either way, so a handler never has to.
type Handler func(ctx context.Context, conn net.Conn)

// MaxConnections bounds how many connections are served at once, across every
// listener. The per-message cap in internal/protocol bounds what one connection
// holds; without this, nothing bounds how many connections there are, and a
// peer that reconnects in a loop exhausts memory a few hundred kilobytes at a
// time. Sixty-four is far more than the handful of exporters a venue runs, and
// puts the worst case near 16MB.
const MaxConnections = 64

// Server holds the bound sockets. Binding happens in Bind so that a port
// already in use is reported while somebody is still watching, rather than
// after the process has claimed to be running.
type Server struct {
	handler Handler
	log     *slog.Logger
	sources []config.Source
	lns     []net.Listener
	slots   chan struct{}
}

// Bind opens every configured listener, or none.
//
// A partial bind is refused deliberately. Startup is when a human is present
// and a port conflict or a typo is fixable in seconds; the alternative is a
// process reporting "running" while one checkpoint's passings never arrive,
// with nothing anywhere saying so. Sockets opened before the failure are closed
// again, so a refusal does not leave ports held.
func Bind(sources []config.Source, h Handler, log *slog.Logger) (*Server, error) {
	if h == nil {
		return nil, errors.New("listener: no handler, so every connection would be accepted and dropped")
	}
	if log == nil {
		log = slog.Default()
	}

	s := &Server{
		handler: h,
		log:     log,
		sources: sources,
		slots:   make(chan struct{}, MaxConnections),
	}
	for _, src := range sources {
		ln, err := net.Listen("tcp", src.Listen)
		if err != nil {
			s.closeAll()
			return nil, fmt.Errorf("listener %q on %s: %w", src.Name, src.Listen, err)
		}
		s.lns = append(s.lns, ln)
	}
	return s, nil
}

// Addrs returns the address each listener actually bound, in configuration
// order. It is not the configured string: a port of 0 means the operating
// system chose one, and this is the only way to learn which.
func (s *Server) Addrs() []string {
	addrs := make([]string, len(s.lns))
	for i, ln := range s.lns {
		addrs[i] = ln.Addr().String()
	}
	return addrs
}

// Serve accepts until ctx is cancelled, then waits for every connection in
// flight to finish.
//
// There is no error return, because after a successful Bind there is nothing
// left that can fail terminally: accept errors are transient and retried, and
// a cancellation that was asked for is not a failure.
func (s *Server) Serve(ctx context.Context) {
	// Accept cannot watch a context, so the cancellation is turned into the one
	// thing that does unblock it. The derived context is what reaches the
	// handlers, so that a Bind-level failure could stop them too.
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	defer context.AfterFunc(ctx, s.closeAll)()

	var wg sync.WaitGroup
	for i, ln := range s.lns {
		wg.Add(1)
		go func() {
			defer wg.Done()
			s.accept(ctx, &wg, ln, s.sources[i].Name)
		}()
	}

	// One group for both acceptors and connections. Safe because an acceptor
	// only ever adds while holding its own count, so the counter cannot reach
	// zero while any acceptor is still able to add to it.
	wg.Wait()
}

// Close releases the sockets without serving. Serve does this itself; this is
// for a caller that binds and then decides not to run.
func (s *Server) Close() { s.closeAll() }

func (s *Server) closeAll() {
	for _, ln := range s.lns {
		ln.Close()
	}
}

func (s *Server) accept(ctx context.Context, wg *sync.WaitGroup, ln net.Listener, name string) {
	var delay time.Duration

	for {
		conn, err := ln.Accept()
		if err != nil {
			// A shutdown always arrives here as an error. Reporting it as one
			// would put a failure in the log on every clean stop, which is how
			// an error log stops being read.
			if ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				return
			}

			// Anything else is transient until proven otherwise — running out
			// of file descriptors is the usual cause, and it passes. Returning
			// here would leave the agent alive, listening to nothing, for the
			// rest of the race. The delay exists because a listener that cannot
			// accept and does not pause spins a core instead.
			delay = nextDelay(delay)
			s.log.Warn("accept failed, retrying",
				"listener", name, "addr", ln.Addr().String(),
				"delay", delay, "err", err)
			select {
			case <-time.After(delay):
			case <-ctx.Done():
				return
			}
			continue
		}
		delay = 0

		// Refusing is better than queueing: a peer that is told no reconnects,
		// whereas one left waiting holds a socket here and learns nothing. The
		// slot is taken before the goroutine starts, so the count cannot drift
		// above the limit under a burst.
		select {
		case s.slots <- struct{}{}:
		default:
			s.log.Warn("refusing a connection, already at the limit",
				"listener", name, "peer", conn.RemoteAddr().String(),
				"limit", MaxConnections)
			conn.Close()
			continue
		}

		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() { <-s.slots }()
			defer conn.Close()
			// Closing the listener does nothing to a handler already blocked
			// reading from a peer that has gone quiet. Without this the wait at
			// the end of Serve never returns and shutdown hangs.
			defer context.AfterFunc(ctx, func() { conn.Close() })()

			s.handler(ctx, conn)
		}()
	}
}

// nextDelay backs off from 5ms to a second, the shape net/http uses for the
// same problem. Short enough that a one-off error costs nothing, capped so a
// persistent one does not become a busy loop.
func nextDelay(d time.Duration) time.Duration {
	switch {
	case d == 0:
		return 5 * time.Millisecond
	case d >= time.Second:
		return time.Second
	default:
		return 2 * d
	}
}
