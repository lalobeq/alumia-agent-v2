package upload

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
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

// Uploader drains the outbox into the server.
type Uploader struct {
	store   *store.Store
	send    Sender
	agentID string
	batch   int
	wait    time.Duration
	log     *slog.Logger
}

func New(st *store.Store, send Sender, agentID string, batch int, wait time.Duration, log *slog.Logger) *Uploader {
	if log == nil {
		log = slog.Default()
	}
	return &Uploader{store: st, send: send, agentID: agentID, batch: batch, wait: wait, log: log}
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
// After every drain it waits for either a wake or the batch interval, whichever
// comes first. The wake is what keeps a quiet race responsive: with only the
// interval, a lone passing waits up to a full batch_max_wait before it reaches
// the board — and that is the first runner across, which is exactly when
// somebody is watching. Waking on arrival puts the latency where it belongs,
// low when the queue is short, while batching takes over when it is long.
func (u *Uploader) Run(ctx context.Context, wake <-chan struct{}) {
	timer := time.NewTimer(u.wait)
	defer timer.Stop()

	for {
		if n, err := u.drain(ctx); err != nil {
			// Stopping rather than looping: if the server is down every send
			// fails, and a drain that kept trying would burn a core doing it.
			// The sender has already backed off across its own attempts; the
			// wait below is the outer interval before the next pass.
			u.log.Warn("upload stopped short", "sent", n, "err", err)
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

// drain sends batches until the outbox has nothing left, and reports how many
// events went.
//
// At most one event is quarantined per pass, and the pass ends when one is.
// That is the guard on the whole idea: quarantine is a decision to stop sending
// a passing, and one bug — in the parser here, or in the validator at the other
// end — could otherwise make that decision about the entire race inside a
// single pass. Capping it at one per interval, with a warning each time, is
// slow enough for a person to notice and stop it. A genuinely poisoned event
// costs one extra cycle; the good events in its batch still go, in this pass.
func (u *Uploader) drain(ctx context.Context) (int, error) {
	total := 0
	for {
		if ctx.Err() != nil {
			return total, nil
		}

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
		// One of them, not all of them, for the same reason a refusal
		// quarantines one: ParseRecord getting stricter in a release would make
		// every stored record unreadable, and a loop here would act on that
		// across the whole backlog before anyone saw the first warning. The
		// others stay queued and come back next pass. The invariant is uniform
		// — at most one event leaves the queue per pass, whatever the cause.
		p, bad := NewPayload(u.agentID, events)
		if len(bad) > 0 {
			if err := u.quarantine(ctx, bad[0].ID, "unreadable in the outbox: "+bad[0].Reason); err != nil {
				return total, err
			}
		}

		sent, stuck, err := u.sendBatch(ctx, p)
		total += sent
		if err != nil {
			return total, err
		}
		if len(bad) > 0 || stuck > 0 {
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
		return len(p.Events), 0, nil

	case !errors.Is(err, ErrRejected):
		// Transient, or the server refusing this agent rather than this data.
		// Nothing is marked, so every one of these is still queued and the next
		// drain returns them. Not marking is the whole of "requeue".
		return 0, 0, fmt.Errorf("upload: sending %d events: %w", len(p.Events), err)

	case len(p.Events) == 1:
		// Refused on its own, so it is the cause and not a passenger.
		if qerr := u.quarantine(ctx, p.Events[0].ID, err.Error()); qerr != nil {
			return 0, 0, qerr
		}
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

// quarantine wraps the store call with the log line, and every quarantine in
// this package goes through it. A quarantine nobody hears about is a passing
// dropped silently, which is the failure this whole program is built against,
// so there is one place it happens and one place it is announced. The reason
// says which kind it was — "unreadable in the outbox" or the server's own
// words — and the id looks the passing up in Quarantines.
func (u *Uploader) quarantine(ctx context.Context, id, reason string) error {
	u.log.Warn("quarantining a stored event", "id", id, "reason", reason)
	if err := u.store.Quarantine(ctx, id, reason); err != nil {
		return fmt.Errorf("upload: quarantining %s: %w", id, err)
	}
	return nil
}
