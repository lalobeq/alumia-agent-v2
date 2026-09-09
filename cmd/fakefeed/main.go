// Command fakefeed plays Timing & Scoring at the relay agent: it dials in,
// negotiates version 2, and sends a scripted race, acknowledging nothing and
// expecting to be acknowledged for everything.
//
// It is the other half of the local harness. devserver is what the agent talks
// to; this is what talks to the agent, so both ends can be driven at once and
// there is something to break while it runs.
package main

import (
	"context"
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
		seed      = flag.Uint64("seed", 1, "the race is deterministic given this")
		window    = flag.Int("window", 10, "unacknowledged messages before the feed stalls")
		resend    = flag.Duration("resend", 20*time.Second, "how long before an unacknowledged message goes again")
		keepalive = flag.Duration("keepalive", 30*time.Second, "how long the link may be silent before a Ping")
		faults    = flag.String("faults", "", "comma-separated: garbage, split, duplicate, drop, halfclose, unknown")
		after     = flag.Int("fault-after", 5, "messages to send before the faults fire")
	)
	flag.Parse()

	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))

	if err := run(*addr, *name, *matList, *faults, *runners, *window, *after,
		*length, *resend, *keepalive, *seed, log); err != nil {
		log.Error("fakefeed stopped", "err", err)
		os.Exit(1)
	}
}

func run(addr, name, matList, faultList string, runners, window, after int,
	length, resend, keepalive time.Duration, seed uint64, log *slog.Logger) error {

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
	msgs := batches(script(runners, mats, length, seed), 300*time.Millisecond, 50)

	f := &feed{
		conn: conn, name: name, log: log, faults: plan,
		window: window, resendAfter: resend, keepalive: keepalive,
	}

	log.Info("playing a race",
		"runners", runners, "mats", mats, "messages", len(msgs),
		"length", length, "seed", seed, "window", window)

	err = f.Run(ctx, msgs)
	log.Info("finished", "sent", f.sent, "acknowledged", f.acked, "resent", f.resent,
		"pings", f.pinged, "pongs", f.ponged)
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
