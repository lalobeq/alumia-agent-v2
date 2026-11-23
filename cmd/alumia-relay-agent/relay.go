package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/lalobeq/alumia-agent-v2/internal/config"
	"github.com/lalobeq/alumia-agent-v2/internal/listener"
	"github.com/lalobeq/alumia-agent-v2/internal/protocol"
	"github.com/lalobeq/alumia-agent-v2/internal/store"
	"github.com/lalobeq/alumia-agent-v2/internal/upload"
	"gopkg.in/natefinch/lumberjack.v2"
)

// pruneEvery is how often delivered events older than the retention are
// deleted. Hourly rather than on a timer tied to retention: the work is a
// single DELETE, and an agent that runs all season should not depend on being
// restarted to reclaim its disk.
const pruneEvery = time.Hour

// logger builds the one logger everything shares, and returns what closes it.
//
// A Windows service has no console: stderr is an invalid handle, and writing
// to it does not vanish quietly — it fails. Everything between "started" and
// "stopped" — a quarantined passing, a refused batch, an idle disconnect, the
// reason the board says HOLDING — has nowhere to go. The file is what makes a
// service observable at all, which is why `service install` refuses without
// one.
//
// When a file is configured it gets everything, and the console gets it too if
// there is one. Both rather than either: a person running this in a terminal
// wants to see it happening and wants the record afterwards.
//
// Which one is allowed to fail is the whole of it; see logWriter.
func logger(cfg config.Config, console io.Writer) (*slog.Logger, io.Closer) {
	level := slog.LevelInfo
	switch strings.ToLower(cfg.Log.Level) {
	case "debug":
		level = slog.LevelDebug
	case "warn", "warning":
		level = slog.LevelWarn
	case "error":
		level = slog.LevelError
	}

	opts := &slog.HandlerOptions{Level: level}
	handler := func(w io.Writer) slog.Handler {
		if strings.EqualFold(cfg.Log.Format, "json") {
			return slog.NewJSONHandler(w, opts)
		}
		return slog.NewTextHandler(w, opts)
	}

	var out io.Writer = console
	var closer io.Closer = noopCloser{}

	if cfg.Log.File != "" {
		// Rotation is lumberjack's rather than ours, and that is a deliberate
		// choice about risk. Rotating means renaming a file the process holds
		// open, and Go does not open files with FILE_SHARE_DELETE — so the
		// obvious implementation works on macOS and fails on Windows, which is
		// the one platform this ships to and the one nothing here can test.
		// A hundred lines of our own file-renaming code, unverified on the
		// only system that runs it, is the worse risk.
		//
		// What lumberjack does when its rename fails is the part it gets
		// wrong for us, and keepLogging is the part that is ours; see there.
		rotating := &lumberjack.Logger{
			Filename:   cfg.Log.File,
			MaxSize:    cfg.Log.MaxSizeMB,
			MaxBackups: cfg.Log.Keep,
			// No MaxAge. Age is the wrong axis here: a quiet season would
			// delete the record of the last race that mattered, while a busy
			// one is already bounded by size and count.
			Compress: false,
		}
		file := &keepLogging{
			rotating: rotating,
			now:      time.Now,
			// The two lines it writes about itself, in the log's own format,
			// and on the console too when there is one.
			note: func(w io.Writer, msg string, args ...any) {
				slog.New(handler(w)).Warn(msg, args...)
				if console != nil {
					slog.New(handler(console)).Warn(msg, args...)
				}
			},
		}
		out = logWriter{record: file, console: console}
		closer = file
	}

	return slog.New(handler(out)), closer
}

// rotationRetry is how long the log appends past its size limit after a
// write fails, before writing the usual way is tried again. Not on every line:
// each try can be a rename, and a file held open stays held for minutes, not
// milliseconds.
const rotationRetry = time.Minute

// keepLogging is the log file: lumberjack's rotation, with somewhere for the
// lines to go when a write fails.
//
// lumberjack closes the file before it renames it, and when the rename fails
// it has no file open, so every later line fails too until a rename works; slog
// drops each error, and a service has no console. On Windows the rename fails
// whenever another program holds the file open, as a log viewer, an editor or
// a virus scan does. In the verifier's run on 20 Nov 2026, 7 of 20 error lines
// reached the file.
//
// So when a write fails, the line is appended to the file as it is, past its
// size limit, and the usual way is tried again after rotationRetry. Each time
// this starts and stops is said once, in the log. While it lasts the log is not
// bounded, and grows only as fast as the agent writes to it; losing the lines
// is the worse trade, because they are the record of the race.
//
// Any other failed write, a full disk say, leaves lumberjack's file open at the
// position its own writes have reached. It is closed before the file is opened
// to append to: left open, its first write after the retry landed at that old
// position, over every line appended in the meantime. Closed, it opens the file
// again on that write, and adds to the end. Found by the verifier on 21 Nov
// 2026, on a disk that was really full.
type keepLogging struct {
	mu       sync.Mutex
	rotating *lumberjack.Logger
	fallback *os.File  // open only while writing is failing
	retryAt  time.Time // when to try the usual way again
	cause    error     // why writing failed; nil while it works
	said     bool      // whether cause has reached the file
	now      func() time.Time
	note     func(w io.Writer, msg string, args ...any)
}

func (w *keepLogging) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.fallback != nil {
		if w.now().Before(w.retryAt) {
			return w.appendLine(p)
		}
		// Closed before the retry: on Windows this handle of the agent's own
		// would be enough to stop the rename.
		w.fallback.Close()
		w.fallback = nil
	}

	n, err := w.rotating.Write(p)
	if err == nil {
		if w.cause != nil {
			w.sayFailed(w.rotating)
			w.note(w.rotating, "writing the log works again", "file", w.rotating.Filename)
			w.cause, w.said = nil, false
		}
		return n, nil
	}

	if w.cause == nil {
		w.cause = err
	}
	// Whatever failed; see the type's comment.
	w.rotating.Close()
	f, ferr := os.OpenFile(w.rotating.Filename, os.O_APPEND|os.O_WRONLY|os.O_CREATE, 0o600)
	if ferr != nil {
		return n, err // nowhere at all to write; the original reason is the useful one
	}
	w.fallback, w.retryAt = f, w.now().Add(rotationRetry)
	// Only what lumberjack did not write: a full disk can take part of a line.
	m, err := w.appendLine(p[n:])
	return n + m, err
}

// appendLine writes to the file opened to append to, and says why writing
// failed with the first line that gets there.
//
// After the line rather than before it, because part of the line may be in the
// file already, and the note would split it. Not until a line has got there,
// because on a full disk the note was written while nothing fitted, and lost,
// and nothing in the log then said why lines were missing.
func (w *keepLogging) appendLine(p []byte) (int, error) {
	n, err := w.fallback.Write(p)
	if err == nil {
		w.sayFailed(w.fallback)
	}
	return n, err
}

// sayFailed writes, once, why writing the log failed.
func (w *keepLogging) sayFailed(to io.Writer) {
	if w.said {
		return
	}
	w.said = true
	w.note(to, "writing the log failed; adding to the same file, past its size limit if need be, "+
		"and trying again once a minute to write it the usual way",
		"file", w.rotating.Filename, "err", w.cause)
}

func (w *keepLogging) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.fallback != nil {
		w.fallback.Close()
		w.fallback = nil
	}
	return w.rotating.Close()
}

// logWriter sends every line to the record, and then, as a courtesy, to the
// console. The two are not equals and the type exists to say so.
//
// This was an io.MultiWriter until 9 Sep, when the first CI run that ever
// started this program as a Windows service found that it produced no log
// file at all. MultiWriter is ordered and fails fast:
//
//	for _, w := range t.writers {
//		n, err = w.Write(p)
//		if err != nil {
//			return          // every later writer is skipped
//		}
//
// A process started by the Service Control Manager has no console, and its
// stderr is not a sink that discards — it is an invalid handle that returns an
// error on every write. So the console failed, MultiWriter stopped there, and
// the file never received a byte. lumberjack creates the file on its first
// write, so there was not even an empty one to notice. slog discards a
// handler's write error, so nothing anywhere complained.
//
// Ordering alone would have fixed that instance. This does not rely on
// ordering: the console cannot stop the record whatever it does, whatever
// order they are in, and a future third destination cannot either. The error
// returned is the record's, because the record is the thing that must survive
// — a console that has gone away is not a fact worth propagating, and there is
// nowhere to propagate it to anyway.
type logWriter struct {
	record  io.Writer // the file; its failure is the one that means something
	console io.Writer // best effort, and on a service usually a dead handle
}

// No lock: slog's handler holds one across the whole write, so lines arrive
// here one at a time, and lumberjack takes its own for rotation.
func (w logWriter) Write(p []byte) (int, error) {
	n, err := w.record.Write(p)
	if w.console != nil {
		// Deliberately unchecked. There is no useful action, and taking one
		// here is exactly the mistake this type replaced.
		_, _ = w.console.Write(p)
	}
	return n, err
}

type noopCloser struct{}

func (noopCloser) Close() error { return nil }

// relay is the assembled program: sockets on one side, the outbox in the
// middle, the web server on the other.
//
// Nothing here is new behaviour. Every part of it has been built and tested on
// its own, and this is only the wiring — which is exactly why it is worth
// reading carefully, because wiring is where a working part gets connected to
// the wrong thing and nothing complains.
type relay struct {
	log    *slog.Logger
	store  *store.Store
	srv    *listener.Server
	up     *upload.Uploader
	status *statusServer
	ping   *pinger
	health *health
	wake   chan struct{}
	keep   time.Duration
}

// assemble does everything that can fail, and starts nothing.
//
// The order matters and it is the reverse of the order things are used. The
// name is checked first because it is the cheapest, then the outbox is opened,
// then the sender is built, and the sockets are bound last — so a configuration
// that cannot work never reaches the point of holding a port open. This is the
// Phase 2 decision applied to the whole program rather than to the listener: a
// half-started relay that answers on one mat and drops another is worse than
// one that refuses to start and says why.
func assemble(cfg config.Config, log *slog.Logger) (r *relay, err error) {
	// The name at the front of every reply this agent sends. Reusing agent_id
	// means the venue names itself once; config.Validate applies the same check
	// as this constructor, so a bad one is refused before anyone gets here.
	enc, err := protocol.NewEncoder(cfg.AgentID)
	if err != nil {
		return nil, err
	}

	st, err := store.Open(cfg.Store.Path)
	if err != nil {
		return nil, err
	}
	// Anything that fails after this point has to give the outbox back, or a
	// failed start leaves a lock on a database file and the next attempt fails
	// for a different reason than the first.
	defer func() {
		if err != nil {
			st.Close()
		}
	}()

	h := newHealth()
	h.unsentAfter = unsentAfter(cfg.Upload)

	send, err := upload.NewHTTPSender(upload.HTTPConfig{
		Endpoint: cfg.Upload.Endpoint,
		// One of the three places the key is unwrapped, with the health ping
		// below and reconcile's request. config.Secret redacts itself in every
		// other context — String, MarshalText, the Redacted dump — so grep for
		// Reveal() lists every route from the file to the wire. HTTPConfig is
		// deliberately never logged.
		APIKey:   cfg.Upload.APIKey.Reveal(),
		Timeout:  time.Duration(cfg.Upload.Timeout),
		Attempts: retryAttempts,
		RetryMin: time.Duration(cfg.Upload.RetryMin),
		RetryMax: time.Duration(cfg.Upload.RetryMax),
	}, log)
	if err != nil {
		return nil, err
	}

	wake := upload.NewWake()
	// Every observer is a wrapper. No package under internal/ knows the status
	// page exists, and none of them reports to it: the sink is already ours, a
	// Sender is an interface, and a Handler is a function. Watching the program
	// is the assembly's job, because the assembly is the only thing that can
	// see all of it at once.
	up, err := upload.New(st, watchSender{inner: send, h: h}, cfg.AgentID,
		cfg.Upload.BatchMaxEvents, time.Duration(cfg.Upload.BatchMaxWait),
		time.Duration(cfg.Upload.RetryMin), time.Duration(cfg.Upload.RetryMax), log)
	if err != nil {
		return nil, err
	}

	handler := listener.Handle(watchSink(sink(st, h, wake), h), enc,
		time.Duration(cfg.Feed.IdleTimeout), log)

	srv, err := listener.Bind(cfg.Sources, watchHandler(handler, h), log)
	if err != nil {
		return nil, err
	}

	// Last, and allowed to fail: see bindStatus.
	status := bindStatus(statusConfig{Listen: cfg.Status.Listen, AgentID: cfg.AgentID}, h, log)

	ping := newPinger(statusPingConfig{
		Endpoint:       cfg.Status.Endpoint,
		UploadEndpoint: cfg.Upload.Endpoint,
		APIKey:         cfg.Upload.APIKey.Reveal(),
		AgentID:        cfg.AgentID,
		Interval:       time.Duration(cfg.Status.Interval),
	}, h, log)

	return &relay{
		log: log, store: st, srv: srv, up: up, status: status, ping: ping, health: h, wake: wake,
		keep: time.Duration(cfg.Store.RetentionDays) * 24 * time.Hour,
	}, nil
}

// StatusAddr is where the status page is being served, or empty if it is off.
func (r *relay) StatusAddr() string { return r.status.Addr() }

// retryAttempts is how many times one batch is posted before the drain gives up
// and leaves it queued. It is a constant rather than a setting because the
// outbox is the real retry loop: this number only decides how long a single
// pass waits before handing the work back, and nobody at a venue has the
// information to tune it.
const retryAttempts = 5

// sink is the adapter between the listener and the outbox, and the single most
// important function in this program.
//
// The listener acknowledges a Passing if and only if this returns nil. That is
// the whole of the rule the project is built on, and it is enforced here by one
// `return err` — swallow it, write `_ = st.Append(...)`, and the code compiles,
// every existing test still passes, and the agent acknowledges every passing
// while storing none. Timing & Scoring then discards them, and they are gone:
// the runner has already gone past.
//
// It is a named function rather than a closure written inline at the Bind call
// for that reason alone. It is the line that deserves to be looked at.
// The health counter is told how many of the batch were new, which is the one
// thing the status page could not previously say. "Five arrived" and "five
// arrived and every one of them was already held" looked identical on it, and
// they mean opposite things: the first is a race, the second is a replay
// against an outbox that was never cleared.
func sink(st *store.Store, h *health, wake chan struct{}) listener.Sink {
	return func(ctx context.Context, b listener.Batch) error {
		// The unreadable records go in with the rest, in the same transaction:
		// the acknowledgement that follows covers the whole message.
		inserted, err := st.Append(ctx, b.Location, b.Function, b.Records, b.Unreadable)
		if err != nil {
			return err
		}
		// The unreadable records count here too, and are not among the
		// passings stored, which the page shows apart as quarantined. Since 21
		// Nov 2026 each is named by the message it came in, so one is already
		// held only when its message is sent again: a resend, as for the rest.
		// Named by its text alone, two messages that left the same leftover
		// raised this on a race where nothing was resent.
		h.deduplicated(len(b.Records) + len(b.Unreadable) - inserted)

		// After the store, never before: a wake sent first would start a drain
		// looking for something that is not there yet. It never blocks, because
		// the caller is the connection goroutine and making Timing & Scoring
		// wait on the uploader would push backpressure the wrong way — the
		// passing is already safe.
		upload.Wake(wake)
		return nil
	}
}

// Addrs are the addresses actually bound, which is not the same as the ones
// configured: ":0" is how a test asks for any free port.
func (r *relay) Addrs() []string { return r.srv.Addrs() }

// Run serves until ctx is cancelled, then shuts down in the reverse of the
// order things were started.
//
// The order is the point. Serve returns only once every connection in flight
// has finished, so waiting for it is what guarantees no goroutine is inside
// Append when the outbox closes. Closing the store first would not lose a
// passing — a failed Append means no acknowledgement, and Timing & Scoring
// resends — but it would turn an orderly stop into a burst of errors at the
// one moment somebody is reading the log to find out whether it stopped
// cleanly.
//
// There is deliberately no final flush of the uploader. A shutdown that tried
// to empty the outbox first would hang for as long as the server was
// unreachable, which is precisely when somebody is trying to stop the process.
// Anything still queued is on disk and goes on the next start: the outbox is
// the flush, and that it survives a restart is the reason it exists.
func (r *relay) Run(ctx context.Context) error {
	var wg sync.WaitGroup
	wg.Add(6)

	go func() {
		defer wg.Done()
		r.srv.Serve(ctx)
	}()
	go func() {
		defer wg.Done()
		r.up.Run(ctx, r.wake)
	}()
	go func() {
		defer wg.Done()
		r.prune(ctx)
	}()
	go func() {
		defer wg.Done()
		pollCounts(ctx, r.store, r.health)
	}()
	go func() {
		defer wg.Done()
		r.status.Serve(ctx)
	}()
	go func() {
		defer wg.Done()
		r.ping.Run(ctx)
	}()

	wg.Wait()

	if err := r.store.Close(); err != nil {
		return fmt.Errorf("closing the outbox: %w", err)
	}
	return nil
}

// prune deletes delivered events older than the retention, on a ticker and once
// at startup.
//
// Once at startup because an agent that is restarted daily would otherwise
// never reach the first tick, and a machine left running all season would
// otherwise never reclaim anything. A failure here is logged and not returned:
// running out of disk eventually is bad, and stopping the relay because a
// DELETE failed is worse.
func (r *relay) prune(ctx context.Context) {
	// Unreachable through a validated configuration — config.Validate refuses a
	// retention of zero, which is what an uninitialised field looks like — and
	// kept because assemble does not itself call Validate, so a caller that
	// skipped it would otherwise get an error from Prune every hour for the
	// life of the process. No test distinguishes this from its absence: the
	// data is safe either way, since Prune refuses a non-positive retention on
	// its own. It buys one clear warning instead of an endless quiet one.
	if r.keep <= 0 {
		r.log.Warn("retention is not positive; nothing will ever be pruned", "keep", r.keep)
		return
	}

	t := time.NewTicker(pruneEvery)
	defer t.Stop()

	for {
		n, err := r.store.Prune(ctx, r.keep)
		switch {
		// Shutdown arriving mid-DELETE is not a failure, and calling it one
		// puts an ERROR line at the end of every clean stop — which teaches
		// whoever reads the log that ERROR lines here are normal. The prune
		// is a single statement in a single transaction: it either happened
		// or it did not, and whatever it did not delete this time is deleted
		// on the next start, which is why prune runs at startup at all.
		case errors.Is(err, context.Canceled):
			return
		case err != nil:
			r.log.Error("pruning failed", "err", err)
		case n > 0:
			r.log.Info("pruned delivered events", "events", n, "olderThan", r.keep)
		}

		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}
