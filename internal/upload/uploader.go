package upload

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/lalobeq/alumia-agent-v2/internal/store"
)

// Sender puts one payload on the wire. The HTTPS client, with its retries and
// backoff, is part 3; a test supplies one that succeeds or fails on demand.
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
			// Waiting below is a crude backoff until part 3 brings a real one.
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

		p, err := NewPayload(u.agentID, events)
		if err != nil {
			return total, err
		}
		if err := u.send.Send(ctx, p); err != nil {
			// Nothing is marked, so every one of these is still queued and the
			// next drain returns them. Not marking is the whole of "requeue".
			return total, fmt.Errorf("upload: sending %d events: %w", len(events), err)
		}

		// Only after the server has them. If this fails they are sent again,
		// which the server can absorb because every event carries its identity.
		if err := u.store.MarkDelivered(ctx, p.IDs()); err != nil {
			return total, fmt.Errorf("upload: marking %d delivered: %w", len(events), err)
		}

		total += len(events)
		u.log.Debug("uploaded a batch", "events", len(events))

		// A short batch means the outbox is empty; asking again would only
		// return nothing.
		if len(events) < u.batch {
			return total, nil
		}
	}
}
