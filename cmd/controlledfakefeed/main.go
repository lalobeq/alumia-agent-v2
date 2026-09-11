// Command fakefeed plays Timing & Scoring at the relay agent: it dials in,
// negotiates version 2, and sends a scripted race, acknowledging nothing and
// expecting to be acknowledged for everything.
//
// It is the other half of the local harness. devserver is what the agent talks
// to; this is what talks to the agent, so both ends can be driven at once and
// there is something to break while it runs.
// controlledfakefeed is fakefeed with a hand on it: it prints every message it
// sends and waits for a keypress before sending the next one.
//
// It is a copy, and that is a deliberate choice with a real cost. cmd/fakefeed
// is what the drills and the four-hour soak run against, and its timing is part
// of what they measure; a mode flag on it would put interactive code in the
// path of every automated run. A copy cannot break them.
//
// The cost is drift. These are two files that must be changed together and will
// not be. **cmd/fakefeed is the authoritative one**: a fix to the protocol, the
// window, the resend logic or the faults belongs there first and should be
// carried here afterwards. What lives only here is the echo and the stepping.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"strings"
	"time"
)

func main() {
	var (
		addr      = flag.String("addr", "127.0.0.1:3097", "the agent's listener")
		name      = flag.String("name", "FakeFeed", "the exporter name this feed reports")
		runners   = flag.Int("runners", 40, "how many runners are in the race")
		matList   = flag.String("mats", "5KM,10KM,FINISH", "the mats, in course order")
		length    = flag.Duration("length", 30*time.Second, "how long the race takes to play")
		claim     = flag.Duration("claim", 0, "the duration the passings claim to span; empty means the same as -length")
		seed      = flag.Uint64("seed", 1, "the race is deterministic given this")
		window    = flag.Int("window", 10, "unacknowledged messages before the feed stalls")
		resend    = flag.Duration("resend", 20*time.Second, "how long before an unacknowledged message goes again")
		keepalive = flag.Duration("keepalive", 30*time.Second, "how long the link may be silent before a Ping")
		faults    = flag.String("faults", "", "comma-separated: garbage, split, duplicate, drop, halfclose, unknown")
		echo      = flag.Bool("echo", true, "print every message sent and every acknowledgement received")
		step      = flag.Bool("step", true, "wait for a line on stdin before each message; -step=false plays the race on the clock")
		after     = flag.Int("fault-after", 5, "messages to send before the faults fire")
	)
	flag.Parse()

	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))

	if err := run(*addr, *name, *matList, *faults, *runners, *window, *after,
		*length, *claim, *resend, *keepalive, *seed, *echo, *step, log); err != nil {
		log.Error("fakefeed stopped", "err", err)
		os.Exit(1)
	}
}

func run(addr, name, matList, faultList string, runners, window, after int,
	length, claim, resend, keepalive time.Duration, seed uint64,
	echo, stepping bool, log *slog.Logger) error {

	mats := splitMats(matList)
	if len(mats) == 0 {
		return fmt.Errorf("no mats")
	}
	if runners < 1 {
		return fmt.Errorf("%d runners", runners)
	}
	if window < 1 {
		return fmt.Errorf("a window of %d would send nothing", window)
	}
	if resend <= 0 {
		return fmt.Errorf("a resend interval of %s", resend)
	}
	if keepalive <= 0 {
		return fmt.Errorf("a keepalive interval of %s: the link would be dropped as idle", keepalive)
	}

	// Every argument is checked before anything is opened, so a typo is
	// reported as a typo rather than as whatever the network happens to say.
	plan, err := newFaultPlan(strings.Split(faultList, ","), after)
	if err != nil {
		return err
	}

	// Interrupt first, so ctrl-C during a drill is a clean stop rather than a
	// half-written message the agent has to make sense of.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	conn, err := net.DialTimeout("tcp", addr, 10*time.Second)
	if err != nil {
		return fmt.Errorf("dialling the agent at %s: %w", addr, err)
	}
	defer conn.Close()
	plan.bind(conn)

	// Grouped the way a mat reports: several runners in one message when they
	// cross together. One message per crossing would exercise less — a Passing
	// carries up to a hundred records, and storing them as one transaction is
	// the reason an acknowledgement can be trusted.
	// The times on the wire are stretched to -claim while the sending stays at
	// -length, so a demonstration can run for five minutes and show a marathon.
	// Left alone the two are equal and nothing is scaled at all.
	scale := 1.0
	if claim > 0 && length > 0 {
		scale = float64(claim) / float64(length)
	}
	//
	// Stepping takes them one at a time instead. A keypress that sent fifty
	// passings at once would be a worse demonstration than one that sends a
	// single runner crossing a single mat, which is the thing being explained.
	perMessage := 50
	if stepping {
		perMessage = 1
	}
	msgs := batches(script(runners, mats, length, seed, scale), 300*time.Millisecond, perMessage)

	f := &feed{
		conn: conn, name: name, log: log, faults: plan,
		window: window, resendAfter: resend, keepalive: keepalive,
		echo: echo,
	}

	// The keypress does not send anything itself. It feeds the same select arm
	// the schedule normally feeds, so the window, the resends and the keepalive
	// all keep working exactly as they do on the clock — press nothing for two
	// minutes and you will watch a Ping go out on its own.
	//
	// That is why this is a chan time.Time rather than a chan struct{}: it
	// substitutes for a timer, so the loop needs no second case and no second
	// way of deciding it is allowed to send.
	if stepping {
		var cancel context.CancelFunc
		ctx, cancel = context.WithCancel(ctx)
		defer cancel()
		f.step = stepper(ctx, os.Stdin, cancel, log)
	}

	log.Info("playing a race",
		"runners", runners, "mats", mats, "messages", len(msgs),
		"length", length, "seed", seed, "window", window,
		"step", stepping, "echo", echo)
	if stepping {
		log.Info("press Enter to send the next message, q to stop " +
			"(a terminal hands over a line at a time, so a bare keypress waits for Enter)")
	}

	err = f.Run(ctx, msgs)
	log.Info("finished", "sent", f.sent, "acknowledged", f.acked, "resent", f.resent,
		"pings", f.pinged, "pongs", f.ponged)

	// Stopping on purpose is not a failure. Typing q, or closing stdin, cancels
	// the context the same way ctrl-C does, and this program exists to be
	// stopped halfway — reporting that as an error would make every ordinary
	// use of it exit non-zero.
	if errors.Is(err, context.Canceled) {
		log.Info("stopped", "at", fmt.Sprintf("%d of %d messages", f.sent, len(msgs)))
		return nil
	}
	if err != nil {
		return err
	}
	if f.acked != f.sent {
		return fmt.Errorf("%d messages sent, %d acknowledged", f.sent, f.acked)
	}
	return nil
}

func splitMats(s string) []string {
	var out []string
	for _, m := range strings.Split(s, ",") {
		if m = strings.TrimSpace(m); m != "" {
			out = append(out, m)
		}
	}
	return out
}
