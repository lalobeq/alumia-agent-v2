package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/lalobeq/alumia-agent-v2/internal/listener"
	"github.com/lalobeq/alumia-agent-v2/internal/protocol"
)

// The word is the whole feature, so every one of them gets a test that says
// what makes it true.
func TestTheWord(t *testing.T) {
	now := time.Now()

	cases := []struct {
		name  string
		setup func(*health)
		want  string
	}{
		{
			// Before a race this is the normal state, and a page that goes red
			// in the car park is a page nobody reads by nine o'clock.
			name:  "nothing has happened yet",
			setup: func(h *health) {},
			want:  stateOK,
		},
		{
			name:  "connected, no passings yet",
			setup: func(h *health) { h.connected() },
			want:  stateOK,
		},
		{
			name:  "passings arriving and going out",
			setup: func(h *health) { h.connected(); h.stored(3); h.sent(3) },
			want:  stateOK,
		},
		{
			// Storing works, uploading does not. Safe on disk, and the race is
			// unaffected — so not the same word as a disk that has gone.
			name:  "uploads failing",
			setup: func(h *health) { h.stored(3); h.sendFailed(errors.New("500")) },
			want:  stateHolding,
		},
		{
			// The only state that means act now.
			name:  "cannot store",
			setup: func(h *health) { h.storeFailed(errors.New("disk gone")) },
			want:  stateFailing,
		},
		{
			// Precedence: a machine that cannot store is in trouble whether or
			// not its uploads are also failing, and saying HOLDING there would
			// describe the smaller problem.
			name: "cannot store and cannot upload",
			setup: func(h *health) {
				h.sendFailed(errors.New("500"))
				h.storeFailed(errors.New("disk gone"))
			},
			want: stateFailing,
		},
		{
			name: "a long gap after passings have arrived",
			setup: func(h *health) {
				h.connected()
				h.stored(1)
				h.lastPassing = now.Add(-silentAfter - time.Minute)
			},
			want: stateSilent,
		},
		{
			// A gap shorter than the threshold is a normal stretch between
			// mats, not a fault.
			name: "a short gap",
			setup: func(h *health) {
				h.stored(1)
				h.lastPassing = now.Add(-silentAfter + 30*time.Second)
			},
			want: stateOK,
		},
		{
			// Recovery is a state too: a failure that stops failing has to stop
			// being reported, or the page is a log rather than a status.
			name: "storing recovered",
			setup: func(h *health) {
				h.storeFailed(errors.New("disk gone"))
				h.stored(2)
			},
			want: stateOK,
		},
		{
			name: "uploading recovered",
			setup: func(h *health) {
				h.stored(2)
				h.sendFailed(errors.New("500"))
				h.sent(2)
			},
			want: stateOK,
		},
		{
			// A server that takes the request and never answers. The uploader
			// reports a failure only after its last attempt, over a minute with
			// the defaults, and until then the page said OK and "reaching the
			// server". Found by the verifier, 20 Nov 2026.
			name: "passings waiting longer than a send takes",
			setup: func(h *health) {
				h.stored(3)
				h.counts(3, 0, 3, nil)
				h.pendingSince = now.Add(-h.unsentAfter - time.Second)
			},
			want: stateHolding,
		},
		{
			// Waiting for the next batch is not a fault.
			name: "passings waiting less than a send takes",
			setup: func(h *health) {
				h.stored(3)
				h.counts(3, 0, 3, nil)
				h.pendingSince = now.Add(-h.unsentAfter + time.Second)
			},
			want: stateOK,
		},
		{
			// A long backlog going out a batch at a time: pending throughout,
			// and the server taking each batch.
			name: "a backlog draining",
			setup: func(h *health) {
				h.stored(3)
				h.counts(3000, 0, 3000, nil)
				h.pendingSince = now.Add(-time.Hour)
				h.sent(200)
			},
			want: stateOK,
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			h := newHealth()
			c.setup(h)
			v := h.view("venue-42", now)
			if v.State != c.want {
				t.Errorf("state %q, want %q (detail: %s)", v.State, c.want, v.Detail)
			}
			if v.Detail == "" {
				t.Errorf("no detail line; the word alone does not say what to do")
			}
		})
	}
}

// A word with no explanation is a word people invent meanings for.
func TestEveryWordSaysWhatToDo(t *testing.T) {
	seen := map[string]string{}
	for _, c := range []struct {
		state string
		setup func(*health)
	}{
		{stateOK, func(h *health) { h.stored(1); h.sent(1) }},
		{stateHolding, func(h *health) { h.stored(1); h.sendFailed(errors.New("x")) }},
		{stateFailing, func(h *health) { h.storeFailed(errors.New("x")) }},
	} {
		h := newHealth()
		c.setup(h)
		v := h.view("venue-42", time.Now())
		if len(v.Detail) < 30 {
			t.Errorf("%s: the detail is too short to be useful: %q", c.state, v.Detail)
		}
		seen[v.State] = v.Detail
	}
	if len(seen) != 3 {
		t.Errorf("three setups produced %d distinct words: %v", len(seen), seen)
	}
}

// HOLDING has to say the passings are safe, because the whole point of that
// word is to stop somebody stopping the race over something that costs nothing.
func TestHoldingSaysTheDataIsSafe(t *testing.T) {
	h := newHealth()
	h.stored(5)
	h.sendFailed(errors.New("500 Internal Server Error"))

	v := h.view("venue-42", time.Now())
	if !strings.Contains(v.Detail, "safe") {
		t.Errorf("HOLDING does not say the passings are safe: %q", v.Detail)
	}
	if v.UploadError == "" {
		t.Errorf("the reason is not reported, so nobody can act on it")
	}
}

// FAILING has to say the passings are not lost yet, or it reads as a
// catastrophe when it is a warning with time on it.
func TestFailingSaysNothingIsLostYet(t *testing.T) {
	h := newHealth()
	h.storeFailed(errors.New("disk I/O error"))

	v := h.view("venue-42", time.Now())
	if !strings.Contains(v.Detail, "nothing is lost") {
		t.Errorf("FAILING does not say what has and has not happened: %q", v.Detail)
	}
}

func TestConnectionsAreCounted(t *testing.T) {
	h := newHealth()
	h.connected()
	h.connected()
	if got := h.view("v", time.Now()).Connections; got != 2 {
		t.Errorf("connections %d, want 2", got)
	}
	h.disconnected()
	if got := h.view("v", time.Now()).Connections; got != 1 {
		t.Errorf("connections %d after a disconnect, want 1", got)
	}
}

// The observers are wrappers, and a wrapper that changed what it wrapped would
// be a very bad way to watch something.
func TestWatchingDoesNotChangeBehaviour(t *testing.T) {
	h := newHealth()

	boom := errors.New("no disk")
	failing := watchSink(func(context.Context, listener.Batch) error { return boom }, h)
	if err := failing(context.Background(), listener.Batch{}); !errors.Is(err, boom) {
		t.Errorf("the wrapped sink returned %v, want the error it was given", err)
	}
	if h.view("v", time.Now()).State != stateFailing {
		t.Errorf("a failed store was not noticed")
	}

	ok := watchSink(func(context.Context, listener.Batch) error { return nil }, h)
	if err := ok(context.Background(), listener.Batch{Records: make([]protocol.Record, 4)}); err != nil {
		t.Errorf("the wrapped sink invented an error: %v", err)
	}
	if got := h.view("v", time.Now()).Passings; got != 4 {
		t.Errorf("counted %d passings, want 4", got)
	}
}

// A write that failed because the agent is stopping is not a disk that failed.
// Marked as one, the status page said FAILING, "Check the disk", on every stop
// during traffic. A real failure while the agent is running still says so.
func TestAStopIsNotAStoreFailure(t *testing.T) {
	h := newHealth()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	stopped := watchSink(func(ctx context.Context, _ listener.Batch) error {
		return fmt.Errorf("store: beginning a write: %w", ctx.Err())
	}, h)
	if err := stopped(ctx, listener.Batch{}); !errors.Is(err, context.Canceled) {
		t.Errorf("the wrapped sink returned %v, want the cancellation it was given", err)
	}
	if got := h.view("v", time.Now()).State; got == stateFailing {
		t.Errorf("a write cancelled by the stop set the page to %s", got)
	}

	// The same error with the agent still running is a real failure: nothing
	// it was given asked it to stop.
	failing := watchSink(func(context.Context, listener.Batch) error {
		return fmt.Errorf("store: beginning a write: %w", context.Canceled)
	}, h)
	failing(context.Background(), listener.Batch{})
	if got := h.view("v", time.Now()).State; got != stateFailing {
		t.Errorf("a failure while running set the page to %s, want %s", got, stateFailing)
	}
}

func statusOf(t *testing.T, url string) statusView {
	t.Helper()
	resp, err := http.Get(url + "/api/status")
	if err != nil {
		t.Fatalf("asking the status page: %v", err)
	}
	defer resp.Body.Close()

	var v statusView
	if err := json.NewDecoder(resp.Body).Decode(&v); err != nil {
		t.Fatalf("decoding: %v", err)
	}
	return v
}

// The page is served, answers in both shapes, and says the same thing in each.
func TestTheStatusPageServesBothShapes(t *testing.T) {
	h := newHealth()
	h.stored(2)
	s := bindStatus(statusConfig{Listen: "127.0.0.1:0", AgentID: "venue-42"}, h, quietLog())
	if s == nil {
		t.Fatal("the status page did not bind")
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go s.Serve(ctx)

	url := "http://" + s.Addr()

	v := statusOf(t, url)
	if v.State != stateOK || v.AgentID != "venue-42" || v.Passings != 2 {
		t.Errorf("the JSON says %+v", v)
	}

	resp, err := http.Get(url + "/")
	if err != nil {
		t.Fatalf("loading the page: %v", err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if !strings.Contains(string(body), "/api/status") {
		t.Errorf("the page does not ask the agent anything")
	}
}

// The page must load when the disk is the thing that is broken. Whoever opens
// it does so because something looks wrong, and a handler that asks a wedged
// disk a question is a page that hangs at exactly that moment.
func TestTheStatusPageAnswersWithoutTouchingTheStore(t *testing.T) {
	h := newHealth()
	h.storeFailed(errors.New("disk gone"))
	h.counts(0, 0, 0, errors.New("database is closed"))

	s := bindStatus(statusConfig{Listen: "127.0.0.1:0", AgentID: "venue-42"}, h, quietLog())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go s.Serve(ctx)

	done := make(chan statusView, 1)
	go func() { done <- statusOf(t, "http://"+s.Addr()) }()

	select {
	case v := <-done:
		if v.State != stateFailing {
			t.Errorf("state %q, want FAILING", v.State)
		}
		if v.CountsError == "" {
			t.Errorf("the page does not report that it cannot read the outbox")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("the status page did not answer while the store was broken")
	}
}

// A diagnostic that stops the relay is worth less than the relay. The port is
// taken by something else on a machine nobody controls; the passings still
// have to arrive.
func TestAStatusPageThatCannotBindDoesNotStopTheRelay(t *testing.T) {
	busy, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer busy.Close()

	web, _ := webServer(t, http.StatusOK)
	cfg := testConfig(t, web.URL)
	cfg.Status.Listen = busy.Addr().String()

	logs := &syncBuf{}
	r, err := assemble(cfg, slogTo(logs))
	if err != nil {
		t.Fatalf("assemble refused to start over a status page: %v", err)
	}
	if r.StatusAddr() != "" {
		t.Errorf("the status page claims to be at %q", r.StatusAddr())
	}
	if !strings.Contains(logs.String(), "could not bind") {
		t.Errorf("nothing in the log says the page is missing:\n%s", logs.String())
	}

	// And the relay still relays.
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- r.Run(ctx) }()

	ts := dialAgent(t, r.Addrs()[0])
	ts.handshake()
	ts.send(onePassing)
	if _, ok := ts.reply(5 * time.Second); !ok {
		t.Error("the passing was not acknowledged")
	}
	cancel()
	<-done
}

// Switched off is a choice, not a failure.
func TestAnEmptyListenTurnsThePageOff(t *testing.T) {
	web, _ := webServer(t, http.StatusOK)
	cfg := testConfig(t, web.URL)
	cfg.Status.Listen = ""

	r, err := assemble(cfg, quietLog())
	if err != nil {
		t.Fatalf("assemble: %v", err)
	}
	defer r.store.Close()
	if r.StatusAddr() != "" {
		t.Errorf("a page was served at %q with status.listen empty", r.StatusAddr())
	}
	// Serving a nil status server is a no-op rather than a panic.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	r.status.Serve(ctx)
}

// Every one of these appears on the page, and the page is read by somebody in a
// hurry. "just now ago" is what this test exists for: it was on screen before
// anybody thought to write it down.
func TestTimesReadLikeEnglish(t *testing.T) {
	now := time.Now()
	cases := []struct {
		when time.Time
		want string
	}{
		{time.Time{}, "never"},
		{now, "just now"},
		{now.Add(-400 * time.Millisecond), "just now"},
		{now.Add(-90 * time.Second), "1m30s ago"},
		{now.Add(-2 * time.Hour), "2h0m0s ago"},
	}
	for _, c := range cases {
		if got := ago(c.when, now); got != c.want {
			t.Errorf("ago(%v) = %q, want %q", c.when, got, c.want)
		}
	}
	if strings.Contains(ago(now, now), "ago") {
		t.Errorf("ago() still says %q", ago(now, now))
	}
}

// "Reaching the server" is said only once something has. With passings stored
// and none sent, the page claimed it from the first passing on.
func TestOKSaysReachingTheServerOnlyOnceSomethingHas(t *testing.T) {
	h := newHealth()
	h.connected()
	h.stored(1)
	if v := h.view("venue-42", time.Now()); strings.Contains(v.Detail, "reaching the server") {
		t.Errorf("state %s says %q with nothing sent", v.State, v.Detail)
	}
	h.sent(1)
	if v := h.view("venue-42", time.Now()); !strings.Contains(v.Detail, "reaching the server") {
		t.Errorf("after a send, the detail is %q", v.Detail)
	}
}

// How long passings may wait before the page says HOLDING is what one healthy
// send can take: a whole batch wait, a whole request timeout, and the age of
// the outbox count it is judged by. Taken from this configuration, not fixed.
func TestHoldingAllowsOneSendFromThisConfiguration(t *testing.T) {
	srv, _ := webServer(t, http.StatusOK)
	cfg := testConfig(t, srv.URL)
	r, _ := start(t, cfg)
	want := cfg.Upload.BatchMaxWait.Std() + cfg.Upload.Timeout.Std() + countsEvery
	if r.health.unsentAfter != want {
		t.Errorf("unsentAfter = %s, want %s", r.health.unsentAfter, want)
	}
}

// pendingSince is when passings began to wait, as the outbox count saw it: set
// when the count goes from none to some, kept while it stays above none, and
// cleared when it is none again.
func TestPendingSinceIsWhenWaitingBegan(t *testing.T) {
	h := newHealth()
	h.counts(0, 0, 0, nil)
	if !h.pendingSince.IsZero() {
		t.Fatalf("pendingSince set with nothing waiting")
	}
	h.counts(3, 0, 3, nil)
	first := h.pendingSince
	if first.IsZero() {
		t.Fatalf("pendingSince not set when passings began to wait")
	}
	h.counts(5, 0, 5, nil)
	if !h.pendingSince.Equal(first) {
		t.Errorf("pendingSince moved while passings went on waiting")
	}
	h.counts(0, 0, 5, errors.New("disk busy"))
	if !h.pendingSince.Equal(first) {
		t.Errorf("a failed count changed pendingSince")
	}
	h.counts(0, 0, 5, nil)
	if !h.pendingSince.IsZero() {
		t.Errorf("pendingSince kept with nothing waiting")
	}
}
