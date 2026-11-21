package main

import (
	"context"
	"errors"
	"net"
	"runtime"
	"sync"
	"time"

	"github.com/lalobeq/alumia-agent-v2/internal/config"
	"github.com/lalobeq/alumia-agent-v2/internal/listener"
	"github.com/lalobeq/alumia-agent-v2/internal/store"
	"github.com/lalobeq/alumia-agent-v2/internal/upload"
)

// The four words the status page can say, in the order they take precedence.
//
// They name the situation rather than its severity, so that whoever is standing
// there can act without knowing how any of this is built. A colour would say
// how worried to be and nothing about what to do.
const (
	// FAILING: passings are arriving and cannot be stored, so nothing is being
	// acknowledged. Nothing is lost yet — Timing & Scoring is holding it all —
	// but it will be, and this is the only state that means act now.
	stateFailing = "FAILING"

	// HOLDING: storing works and uploading does not. The backlog is on disk and
	// safe. Somebody should find out why, and the race is unaffected.
	stateHolding = "HOLDING"

	// SILENT: passings have arrived before and none have for a while. The agent
	// is fine; something upstream of it may not be.
	stateSilent = "SILENT"

	// OK: everything that should be moving is moving.
	stateOK = "OK"
)

// silentAfter is how long a gap has to be before the page says SILENT.
//
// It is a guess, and a conservative one. A small race genuinely has quiet
// stretches between mats, and a page that goes amber during a normal gap is a
// page people stop reading by mid-morning. Five minutes is longer than any gap
// that is not worth asking about, and short enough that a dead exporter is
// noticed while there is still a race to fix it for.
const silentAfter = 5 * time.Minute

// countsEvery is how often the outbox numbers on the page are refreshed.
//
// The page never queries the store itself. Whoever loads it does so because
// something looks wrong, and if the disk is what is wrong then a handler that
// asks the disk a question is a page that hangs at exactly the moment it is
// needed. A number two seconds old is worth more than a page that will not
// load.
const countsEvery = 2 * time.Second

// health is everything the status page knows, and it learns all of it by being
// wrapped around things rather than by anything reporting to it.
//
// No package under internal/ knows this type exists. The sink already sees
// every store attempt; the Sender is an interface, so it can be wrapped; and
// listener.Handler is a function, so connections can be counted by wrapping
// that too. Observation belongs to the assembly, which is the only place that
// can see the whole program at once.
type health struct {
	mu sync.Mutex

	started time.Time
	conns   int
	peak    int

	lastPassing  time.Time
	passings     int
	duplicates   int
	lastStoreErr time.Time
	storeErr     string

	lastUpload    time.Time
	uploaded      int
	lastUploadErr time.Time
	uploadErr     string

	pending     int
	quarantined int
	total       int
	countsAt    time.Time
	countsErr   string

	// pendingSince is when the outbox count last went from none waiting to
	// some, as the poll saw it; zero while nothing waits.
	pendingSince time.Time
	// unsentAfter is how long passings may wait with nothing sent before the
	// page says HOLDING; see unsentAfter the function.
	unsentAfter time.Duration
}

// newHealth starts with the default configuration's allowance; assemble sets
// the one the agent was configured with.
func newHealth() *health {
	return &health{started: time.Now(), unsentAfter: unsentAfter(config.Defaults().Upload)}
}

// unsentAfter is the longest one healthy send can take to show: a whole batch
// wait, a whole request timeout, and the age of the outbox count it is judged
// by. Passings waiting longer than that, with nothing sent, are not waiting
// for a send; the server is not taking them.
//
// The uploader reports a failure only when its last attempt fails, which with
// the defaults is over a minute of attempts at 15 seconds each, and until then
// the page said OK and "reaching the server". Found by the verifier on 20 Nov
// 2026.
func unsentAfter(u config.Upload) time.Duration {
	return u.BatchMaxWait.Std() + u.Timeout.Std() + countsEvery
}

func (h *health) connected() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.conns++
	if h.conns > h.peak {
		h.peak = h.conns
	}
}

func (h *health) disconnected() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.conns--
}

// stored records that a batch reached the disk, which is the moment the agent
// takes responsibility for it.
func (h *health) stored(n int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.lastPassing = time.Now()
	h.passings += n
	h.storeErr = ""
}

// deduplicated records passings that arrived and were already held.
//
// Not an error and not a loss: an event is named by its content, so the same
// passing arriving twice is the same row, and the store saying "already there"
// is the thing that makes a resend safe.
//
// It is on the page because without it two opposite situations look identical.
// Five passings arriving at a fresh outbox and five arriving at one that
// already holds them both read as "5 stored" — and the second means the race
// is a replay, nothing will ever be uploaded, and the board will stay empty
// however long anybody waits. That cost an evening to work out from three
// separate probes; it should cost one glance.
func (h *health) deduplicated(n int) {
	if n <= 0 {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.duplicates += n
}

func (h *health) storeFailed(err error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.lastStoreErr = time.Now()
	h.storeErr = err.Error()
}

func (h *health) sent(n int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.lastUpload = time.Now()
	h.uploaded += n
	h.uploadErr = ""
}

func (h *health) sendFailed(err error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.lastUploadErr = time.Now()
	h.uploadErr = err.Error()
}

func (h *health) counts(pending, quarantined, total int, err error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.countsAt = time.Now()
	if err != nil {
		h.countsErr = err.Error()
		return
	}
	h.pending, h.quarantined, h.total = pending, quarantined, total
	h.countsErr = ""
	switch {
	case pending == 0:
		h.pendingSince = time.Time{}
	case h.pendingSince.IsZero():
		h.pendingSince = h.countsAt
	}
}

// statusView is one reading, taken under the lock so that nothing in it is torn
// across an update.
//
// That is not the same as everything in it being equally fresh, and the
// difference showed up the first time a real outage was watched: a ping said
// HOLDING with nothing pending, and the next one said OK with 25 pending. The
// word comes from events as they happen; the outbox counts come from a poll up
// to countsEvery old, so a state that changes faster than the poll can outrun
// its own numbers. It corrects itself within a couple of seconds and the
// alternative is a page that asks the disk a question, which is worse. Written
// down because the comment here used to claim more than the code does.
type statusView struct {
	State   string `json:"state"`
	Detail  string `json:"detail"`
	AgentID string `json:"agent_id"`

	Uptime      string `json:"uptime"`
	Connections int    `json:"connections"`
	Passings    int    `json:"passings_stored"`
	Duplicates  int    `json:"passings_already_held"`
	Uploaded    int    `json:"events_uploaded"`
	Pending     int    `json:"pending"`
	Quarantined int    `json:"quarantined"`
	Total       int    `json:"events_on_disk"`

	// Goroutines is here for a soak rather than for a person, and it is the
	// cheapest leak detector this program has: every connection, drain and ping
	// runs on one, so a count that climbs across four hours is a goroutine that
	// is never finishing. It costs a function call.
	Goroutines int `json:"goroutines"`

	LastPassing string `json:"last_passing"`
	LastUpload  string `json:"last_upload"`
	StoreError  string `json:"store_error,omitempty"`
	UploadError string `json:"upload_error,omitempty"`
	CountsError string `json:"counts_error,omitempty"`
}

// view decides the word.
//
// Order is precedence, and the order is the point: a machine that cannot store
// is in trouble whether or not it can upload, and a quiet feed matters less
// than either. Each test is about what has happened rather than what is
// configured, because a page that reports its own configuration back is
// answering a question nobody asked.
func (h *health) view(agentID string, now time.Time) statusView {
	h.mu.Lock()
	defer h.mu.Unlock()

	v := statusView{
		AgentID:     agentID,
		Goroutines:  runtime.NumGoroutine(),
		Uptime:      since(h.started, now),
		Connections: h.conns,
		Passings:    h.passings,
		Duplicates:  h.duplicates,
		Uploaded:    h.uploaded,
		Pending:     h.pending,
		Quarantined: h.quarantined,
		Total:       h.total,
		LastPassing: ago(h.lastPassing, now),
		LastUpload:  ago(h.lastUpload, now),
		StoreError:  h.storeErr,
		UploadError: h.uploadErr,
		CountsError: h.countsErr,
	}

	switch {
	case h.storeErr != "":
		v.State = stateFailing
		v.Detail = "passings are arriving and cannot be stored, so none is being " +
			"acknowledged. Timing & Scoring is holding them: nothing is lost yet. " +
			"Check the disk."

	case h.uploadErr != "":
		v.State = stateHolding
		v.Detail = "passings are being stored but not sent on. They are safe on this " +
			"machine and will go when the server can take them. The race is not affected."

	// The same word before the uploader has given up: passings have waited
	// longer than one send takes, and the server has taken none of them. The
	// clock starts at whichever is later, the first passing waiting or the
	// last batch the server took, so a long backlog going out a batch at a
	// time is not a fault.
	case h.pending > 0 && !h.pendingSince.IsZero() &&
		now.Sub(later(h.pendingSince, h.lastUpload)) > h.unsentAfter:
		v.State = stateHolding
		v.Detail = "passings are being stored, and the server has taken none for " +
			since(later(h.pendingSince, h.lastUpload), now) + ". They are safe on this machine " +
			"and will go when the server can take them. The race is not affected."

	case !h.lastPassing.IsZero() && now.Sub(h.lastPassing) > silentAfter:
		v.State = stateSilent
		v.Detail = "nothing has arrived for " + ago(h.lastPassing, now) +
			". This agent is fine; check whether Timing & Scoring is still sending."

	default:
		v.State = stateOK
		switch {
		case h.lastPassing.IsZero() && h.conns == 0:
			// Deliberately still OK. Before a race this is the normal state,
			// and a word that goes red in the car park is a word nobody reads
			// by nine o'clock. The detail carries the truth instead.
			v.Detail = "listening. Nothing has connected yet."
		case h.lastPassing.IsZero():
			v.Detail = "connected, waiting for the first passing."
		case h.uploaded == 0:
			// Said only once something has. From the first passing to the
			// first batch the server takes, the page said "reaching the
			// server" about passings that had not.
			v.Detail = "passings are arriving and being stored. None has been sent on yet."
		default:
			v.Detail = "passings are arriving and reaching the server."
		}
	}
	return v
}

// later is the later of two times.
func later(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}

func ago(t, now time.Time) string {
	if t.IsZero() {
		return "never"
	}
	// "just now" already says when. Appending "ago" to it produced "just now
	// ago" on the page, which is the kind of thing no test notices and every
	// reader does.
	d := since(t, now)
	if d == "just now" {
		return d
	}
	return d + " ago"
}

// since rounds, because "3m12s" is read faster than "3m12.418s" and nothing on
// this page is worth a millisecond.
func since(t, now time.Time) string {
	d := now.Sub(t).Round(time.Second)
	if d < time.Second {
		return "just now"
	}
	return d.String()
}

// watchSink counts what the store is asked to do. It is the sink from relay.go
// with an observer around it, so the rule it enforces is unchanged and stated
// in one place only.
func watchSink(inner listener.Sink, h *health) listener.Sink {
	return func(ctx context.Context, b listener.Batch) error {
		if err := inner(ctx, b); err != nil {
			// A write cancelled by the stop is not a disk that failed. Marked
			// as one, the page said FAILING, "Check the disk", on every stop
			// during traffic. The same test as the listener's: the stop was
			// asked for and the error carries it, so a real failure that
			// happens to arrive during a stop is still reported.
			if !(ctx.Err() != nil && errors.Is(err, ctx.Err())) {
				h.storeFailed(err)
			}
			return err
		}
		h.stored(len(b.Records))
		return nil
	}
}

// watchHandler counts connections. listener.Handler is a function type, which
// is what makes this possible without the listener package knowing anything.
func watchHandler(inner listener.Handler, h *health) listener.Handler {
	return func(ctx context.Context, conn net.Conn) {
		h.connected()
		defer h.disconnected()
		inner(ctx, conn)
	}
}

// watchSender counts uploads. upload.Sender is an interface for the drain
// loop's tests; this is the second thing that earns.
type watchSender struct {
	inner upload.Sender
	h     *health
}

func (w watchSender) Send(ctx context.Context, p upload.Payload) error {
	if err := w.inner.Send(ctx, p); err != nil {
		w.h.sendFailed(err)
		return err
	}
	w.h.sent(len(p.Events))
	return nil
}

// pollCounts keeps the outbox numbers fresh without the page ever asking the
// disk a question.
func pollCounts(ctx context.Context, st *store.Store, h *health) {
	t := time.NewTicker(countsEvery)
	defer t.Stop()

	for {
		h.counts(readCounts(ctx, st))

		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

func readCounts(ctx context.Context, st *store.Store) (pending, quarantined, total int, err error) {
	if pending, err = st.Pending(ctx); err != nil {
		return 0, 0, 0, err
	}
	if quarantined, err = st.Quarantined(ctx); err != nil {
		return 0, 0, 0, err
	}
	total, err = st.Count(ctx)
	return pending, quarantined, total, err
}
