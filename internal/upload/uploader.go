package upload

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"time"

	"github.com/lalobeq/alumia-agent-v2/internal/store"
)

// Sender puts one payload on the wire. HTTPSender is the real one; a test
// supplies one that succeeds or refuses on demand.
//
// It is an interface so that the drain loop can be tested against a server that
// refuses a specific event, which is the only way to exercise the bisection.
type Sender interface {
	Send(ctx context.Context, p Payload) error
}

// errWaiting says the head of the queue is refused and the clock will not allow
// another quarantine yet.
//
// It is a sentinel rather than an ordinary error because it is not a failure:
// nothing has gone wrong that was not already wrong, the events are queued and
// safe, and there is nothing to do but come back. Returned as a plain error it
// made the drain log a warning on every pass — and passes are as frequent as
// passings, so a slow-burning refusal would have buried the log it exists to
// make readable.
var errWaiting = errors.New("upload: refused, and not yet eligible to quarantine")

// quarantineEvery is the shortest time that may pass between two quarantines.
//
// The cap used to be one per drain pass, which sounded like a rate and is not:
// a pass is triggered by the wake channel, so during a race passes happen as
// fast as passings arrive. A soak found a server refusing every batch
// quarantining eighteen passings in two seconds — the whole point of the cap,
// which was to be slow enough for a person to notice, bounded nothing at all.
//
// Thirty seconds is long enough that a broken validator at the far end shows up
// as a growing backlog and a warning in the log rather than as an emptied race,
// and short enough that a genuinely poisoned event is out of the way inside a
// minute. What it costs is that everything behind that event waits those
// seconds — waits, and is not lost, because the outbox is holding it.
const quarantineEvery = 30 * time.Second

// refusalsBeforeHolding is how many events the server may refuse, and the
// agent quarantine, in a row with nothing accepted between them, before the
// agent stops quarantining and holds the queue.
//
// quarantineEvery paces quarantines; it does not bound them. A server that
// refuses everything, from a bad deploy or a location nobody has mapped yet,
// took one passing every 30 seconds into quarantine, for as long as the race
// lasted, and each needed a person on the timing PC to get back. After three
// in a row the agent cannot tell a broken server from bad data, so it stops
// deciding. Three rather than one, so that a short run of genuinely bad events
// does not stop the feed: a batch taken whole between them starts the count
// again. Not half of a split; see drain.
const refusalsBeforeHolding = 3

// minWait is the shortest batch wait New accepts, and config's floor on
// batch_max_wait.
const minWait = 10 * time.Millisecond

// errHolding says the server has refused event after event and accepted none,
// so the drain has stopped quarantining and is holding the queue: everything
// stays on disk, the drain backs off as after any failure, and each pass asks
// once whether the server takes the head batch again. Released by the server
// taking that batch, or by restarting the agent, which a person does once they
// have looked.
var errHolding = errors.New("upload: holding the queue")

// Uploader drains the outbox into the server.
type Uploader struct {
	store   *store.Store
	send    Sender
	agentID string
	batch   int
	wait    time.Duration
	log     *slog.Logger

	// lastQuarantine is touched only by the drain goroutine, which is the only
	// thing that quarantines.
	lastQuarantine time.Time

	// refusedInARow counts the events quarantined after a refusal by the
	// server since a batch was last taken whole; see refusalsBeforeHolding.
	// Only the drain goroutine touches it, and it is not saved: a restart
	// starts it again, which is how a person releases a hold.
	refusedInARow int

	// blocked says the head of the queue is something the drain cannot get past
	// until the clock allows another quarantine.
	//
	// Without it the waiting was free only from the outbox's point of view. The
	// drain is woken by every stored passing, so each arriving passing made it
	// re-claim the same batch and bisect it again — eight refused requests to
	// rediscover the event it already knew about, over and over for thirty
	// seconds, against a server that is by definition already unhappy. Waiting
	// means waiting.
	//
	// It is a flag rather than a deadline of its own, because a second clock
	// derived from the first is a second clock to keep in step: this one is
	// simply "still blocked", and mayQuarantine decides when that stops being
	// true.
	blocked bool

	// quarantineEvery is a field rather than the constant so a test can make it
	// small enough to reach. A rule expressed in wall-clock time cannot be
	// tested in a unit test that must not take half a minute.
	quarantineEvery time.Duration

	// retryMin and retryMax bound the wait after a failed pass, which grows
	// from one to the other while the passes keep failing.
	retryMin, retryMax time.Duration

	// failures counts the passes in a row that ended in an error. Touched only
	// by the Run goroutine.
	failures int

	// sleep is how Run waits after a failed pass, so a test can record the
	// waits instead of timing them, as HTTPSender's tests do.
	sleep func(ctx context.Context, d time.Duration) error
}

// New builds an uploader. batch and wait are upload.batch_max_events and
// batch_max_wait; retryMin and retryMax are retry_min and retry_max, which
// bound the wait after a failed pass.
//
// It refuses what cannot work, as NewHTTPSender does, rather than run it. A
// batch below one claims nothing, so the drain takes the outbox for empty and
// sends nothing, without a word. A wait below minWait makes the loop spin:
// zero was refused and 1ns was not, and at 1ns the drain kept a whole
// processor core busy claiming an empty outbox. A wait above quarantineEvery
// is how long the passings behind one set aside wait when no new passing
// wakes the drain, and at 1h that was an hour at the end of a race; found by
// the verifier on 22 Nov 2026. A retryMax past retryAfterMax
// stops the sending for that long, with new passings not waking it.
// config.Validate refuses all of these first, with the same limits, so this
// is for any caller that does not come through it.
func New(st *store.Store, send Sender, agentID string, batch int, wait, retryMin, retryMax time.Duration, log *slog.Logger) (*Uploader, error) {
	if batch < 1 {
		return nil, fmt.Errorf("upload: a batch of %d events would send nothing", batch)
	}
	if wait < minWait {
		return nil, fmt.Errorf("upload: a batch wait of %s is under %s, and the drain would spin", wait, minWait)
	}
	if wait > quarantineEvery {
		return nil, fmt.Errorf("upload: a batch wait of %s is over %s, and the passings behind one set aside "+
			"would wait that long when nothing new arrives", wait, quarantineEvery)
	}
	if retryMax > retryAfterMax {
		return nil, fmt.Errorf("upload: a retry_max of %s is over %s, and could stop the sending that long",
			retryMax, retryAfterMax)
	}
	if log == nil {
		log = slog.Default()
	}
	return &Uploader{store: st, send: send, agentID: agentID, batch: batch, wait: wait,
		retryMin: retryMin, retryMax: retryMax, sleep: sleepUntil,
		log: log, quarantineEvery: quarantineEvery}, nil
}

// Wake nudges an uploader that something has arrived. It never blocks.
//
// The caller is the connection goroutine that has just stored a passing, and
// blocking it would push backpressure onto Timing & Scoring for no reason at
// all — the store already succeeded, so the passing is safe. A wake that finds
// one already pending is redundant anyway: the uploader drains until the outbox
// is empty, so one signal covers any number of arrivals.
func Wake(ch chan<- struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

// NewWake makes a channel suitable for Wake.
func NewWake() chan struct{} { return make(chan struct{}, 1) }

// Run drains the outbox until the context is cancelled.
//
// After a drain that worked it waits for either a wake or the batch interval,
// whichever comes first. After one that failed it waits out waitAfter instead,
// and does not listen for wakes while it does. The wake is what keeps a quiet race responsive: with only the
// interval, a lone passing waits up to a full batch_max_wait before it reaches
// the board — and that is the first runner across, which is exactly when
// somebody is watching. Waking on arrival puts the latency where it belongs,
// low when the queue is short, while batching takes over when it is long.
func (u *Uploader) Run(ctx context.Context, wake <-chan struct{}) {
	timer := time.NewTimer(u.wait)
	defer timer.Stop()

	for {
		n, err := u.drain(ctx)
		switch {
		case err != nil && ctx.Err() != nil && errors.Is(err, ctx.Err()):
			// The pass ended because the agent is stopping, which is not a
			// failure to warn about: the events are queued and go on the next
			// start. An outage made every stop log one.
			return

		case err != nil:
			// A failed pass waits before the next one, and the wait grows while
			// the passes keep failing. Wakes are not listened to while it does:
			// every stored passing wakes this loop, so during a race a failed
			// pass used to be followed by another at once for each passing that
			// arrived, against a server already failing, a request at a time.
			// A wake that comes meanwhile is not lost; the channel keeps it, and
			// the next pass drains everything anyway.
			u.failures++
			d := u.waitAfter(err)
			u.log.Warn("upload failed; the passings stay on disk and are sent later",
				"sent", n, "failed_passes", u.failures, "next_try_in", d, "err", err)
			if u.sleep(ctx, d) != nil {
				return
			}
			continue

		case u.failures > 0:
			u.log.Info("upload working again", "after_failed_passes", u.failures, "sent", n)
			u.failures = 0
		}

		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		timer.Reset(u.wait)

		select {
		case <-ctx.Done():
			return
		case <-wake:
		case <-timer.C:
		}
	}
}

// waitAfter is how long to wait after a failed pass: the backoff for the
// number of passes that have failed in a row, from retryMin doubling up to
// retryMax with full jitter, or what the server asked for in Retry-After, plus
// up to a tenth more at random, if that is longer.
//
// The sender has already tried a few times with short pauses, within the pass.
// This is the wait between passes, and it is the one that reaches retryMax: a
// server that is down is asked about once a pass, and once a minute or so when
// it stays down.
//
// The tenth is jitter, for the reason backoff gives. What the server asked for
// is the shortest wait, and it used to be the wait exactly: a date is an
// absolute time, so every agent told the same date came back at the same
// instant, at the moment the server said it would be ready, and so did every
// agent handed the same number of seconds at once. HTTP lets a client wait
// longer than asked; it only asks it not to wait less.
func (u *Uploader) waitAfter(err error) time.Duration {
	d := backoff(u.retryMin, u.retryMax, u.failures)
	if asked, ok := ServerAskedToWait(err); ok {
		d = max(d, asked+time.Duration(rand.Int64N(int64(asked/10)+1)))
	}
	return d
}

// drain sends batches until the outbox has nothing left, and reports how many
// events went.
//
// At most one event is quarantined per quarantineEvery, measured on the clock,
// and the pass ends when one is. That is the guard on the whole idea:
// quarantine is a decision to stop sending a passing, and one bug — in the
// parser here, or in the validator at the other end — could otherwise make that
// decision about the entire race.
//
// It was one per pass until a soak measured it. A pass is triggered by the wake
// channel, so a race produces passes as fast as it produces passings: a server
// refusing every batch quarantined eighteen of thirty-six in two seconds. A
// counter over an event-driven loop bounds nothing in the units anybody cares
// about, which are seconds.
//
// A genuinely poisoned event now costs up to that interval before the queue
// behind it moves. It waits rather than being lost, because the outbox is
// holding it, and that is the trade: a slower recovery from one bad passing in
// exchange for a bad deploy at the far end not being able to empty a race.
func (u *Uploader) drain(ctx context.Context) (int, error) {
	total := 0
	for {
		if ctx.Err() != nil {
			return total, nil
		}
		if u.blocked && !u.mayQuarantine(time.Now()) {
			// The head of the queue cannot be got past yet. Claiming would
			// return the same rows and asking again would get the same answer,
			// so this pass does nothing at all.
			return total, nil
		}
		u.blocked = false

		events, err := u.store.Claim(ctx, u.batch)
		if err != nil {
			return total, fmt.Errorf("upload: claiming: %w", err)
		}
		if len(events) == 0 {
			return total, nil
		}

		// Quarantined before the send rather than after, so that the batch
		// makes progress even if the send then hangs or the process dies. The
		// blockage is cleared first; sending is what happens next.
		//
		// One of them, not all of them, and only if the clock allows: the same
		// rule a refusal gets, for the same reason. ParseRecord getting
		// stricter in a release would make every stored record unreadable, and
		// a loop here would act on that across the whole backlog before anyone
		// saw the first warning. The others stay queued.
		p, bad := NewPayload(u.agentID, events)
		quarantined := false
		if len(bad) > 0 && u.mayQuarantine(time.Now()) {
			if err := u.quarantine(ctx, bad[0].ID, "unreadable in the outbox: "+bad[0].Reason); err != nil {
				return total, err
			}
			quarantined = true
		}

		sent, stuck, err := u.sendBatch(ctx, p)
		total += sent
		switch {
		case errors.Is(err, errWaiting):
			// Blocked rather than broken. The events stay queued, and the
			// status page already says so, because the send that provoked this
			// failed and was seen. Nothing more is attempted until the clock
			// says a quarantine is allowed, or every wake would pay for the
			// bisection again.
			u.blocked = true
			return total, nil
		case err != nil:
			return total, err
		}
		if len(p.Events) > 0 && sent == len(p.Events) && stuck == 0 {
			// Every event in the batch went, and none was refused, so the
			// server takes what it is given and the count starts again.
			//
			// Only a whole batch. It used to restart on any delivery, and a
			// split delivers the events beside a refused one before it reaches
			// it: against a server refusing one location, every split reset the
			// count just before the next refusal added one, so it never passed
			// one, and that location went into quarantine a passing every 30
			// seconds for the whole race.
			//
			// Not on a batch with nothing in it to send, which says nothing
			// about the server.
			u.refusedInARow = 0
		}
		if quarantined || stuck > 0 {
			return total, nil
		}
		if len(bad) > 0 {
			// An unreadable record the clock will not let us act on yet. It is
			// still at the head of the queue, so claiming again would return it
			// again — the pass ends and the wait is respected here as it is for
			// a refusal.
			//
			// Not for ordering: the good events in this batch have already gone
			// past it, so order beyond the blockage is broken before this line
			// is reached. Saying so, because the reason written here first was
			// exactly that, and a comment naming the wrong mechanism is how the
			// right one gets deleted.
			u.blocked = true
			return total, nil
		}

		// A short batch means the outbox is empty; asking again would only
		// return nothing.
		if len(events) < u.batch {
			return total, nil
		}
	}
}

// sendBatch sends one payload and, if the server refuses it, finds out which
// event was the problem by halving.
//
// The server says the batch is wrong; it does not say which of two hundred
// events made it wrong. Quarantining all of them on that answer would throw
// away a hundred and ninety-nine good passings, and quarantining none of them
// leaves the batch to be refused identically for ever. Splitting turns one
// useless answer into a handful of precise ones: about log2(n) extra requests,
// once, to find a single event and leave everything else untouched.
//
// It stops at the first quarantine and does not go on to the other half. With a
// single poisoned event that costs one drain cycle; with a server that has
// started refusing everything, it is the difference between losing one passing
// and losing the race.
//
// The counts come back rather than the error carrying them, because both are
// normal outcomes here. Quarantining is a thing that happened, not a failure.
func (u *Uploader) sendBatch(ctx context.Context, p Payload) (sent, stuck int, err error) {
	if len(p.Events) == 0 {
		return 0, 0, nil
	}

	err = u.send.Send(ctx, p)
	switch {
	case err == nil:
		// Only after the server has them. If this fails they are sent again,
		// which the server can absorb because every event carries its identity.
		if err := u.store.MarkDelivered(ctx, p.IDs()); err != nil {
			return 0, 0, fmt.Errorf("upload: marking %d delivered: %w", len(p.Events), err)
		}
		// The refusal count is not reset here. This may be half of a split,
		// and a half going through says nothing about the event the split is
		// looking for; see drain.
		return len(p.Events), 0, nil

	case !errors.Is(err, ErrRejected):
		// Transient, or the server refusing this agent rather than this data.
		// Nothing is marked, so every one of these is still queued and the next
		// drain returns them. Not marking is the whole of "requeue".
		return 0, 0, fmt.Errorf("upload: sending %d events: %w", len(p.Events), err)

	case u.refusedInARow >= refusalsBeforeHolding:
		// Holding. Not split, because the event it would find is one the agent
		// has decided not to quarantine: one request a pass, not the eight or
		// so a split costs, against a server already refusing.
		return 0, 0, fmt.Errorf("%w: the server has refused %d events in a row and accepted none, "+
			"so the rest stay queued until it accepts one or the agent is restarted: %w",
			errHolding, u.refusedInARow, err)

	case len(p.Events) == 1:
		// Refused on its own, so it is the cause and not a passenger — but not
		// necessarily one that may be quarantined yet. Under a server refusing
		// everything, this is reached constantly, and the interval is the only
		// thing standing between that and an emptied race.
		if !u.mayQuarantine(time.Now()) {
			return 0, 0, errWaiting
		}
		if qerr := u.quarantine(ctx, p.Events[0].ID, err.Error()); qerr != nil {
			return 0, 0, qerr
		}
		u.refusedInARow++
		return 0, 1, nil
	}

	mid := len(p.Events) / 2
	left := Payload{AgentID: p.AgentID, Events: p.Events[:mid]}
	right := Payload{AgentID: p.AgentID, Events: p.Events[mid:]}

	ls, lq, lerr := u.sendBatch(ctx, left)
	if lerr != nil || lq > 0 {
		return ls, lq, lerr
	}
	rs, rq, rerr := u.sendBatch(ctx, right)
	return ls + rs, lq + rq, rerr
}

// mayQuarantine reports whether enough time has passed since the last one.
//
// Wall clock rather than passes, because passes are event-driven and a race
// produces them as fast as it produces passings. The first quarantine after a
// start is always allowed: a zero time is longer ago than any interval, and an
// agent that had to wait half a minute before dealing with a poisoned event
// left over from yesterday would be stuck for no reason.
func (u *Uploader) mayQuarantine(now time.Time) bool {
	return now.Sub(u.lastQuarantine) >= u.quarantineEvery
}

// quarantine wraps the store call with the log line, and every quarantine in
// this package goes through it. A quarantine nobody hears about is a passing
// dropped silently, which is the failure this whole program is built against,
// so there is one place it happens and one place it is announced. The reason
// says which kind it was — "unreadable in the outbox" or the server's own
// words — and the id looks the passing up in Quarantines.
func (u *Uploader) quarantine(ctx context.Context, id, reason string) error {
	// The store call first, and the clock and the warning only if it worked.
	//
	// Stamping before it meant a quarantine that failed still spent the
	// interval — and with the waiting path staying quiet, the next thirty
	// seconds reported nothing at all while the outbox stayed blocked. A
	// warning saying an event was quarantined when it was not is worse than
	// either.
	if err := u.store.Quarantine(ctx, id, reason); err != nil {
		return fmt.Errorf("upload: quarantining %s: %w", id, err)
	}
	u.lastQuarantine = time.Now()
	u.log.Warn("quarantined a stored event", "id", id, "reason", reason)
	return nil
}
