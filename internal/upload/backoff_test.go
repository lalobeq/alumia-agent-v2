package upload

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lalobeq/alumia-agent-v2/internal/protocol"
)

// logBuf collects log lines written by the Run goroutine while a test reads
// them.
type logBuf struct {
	mu sync.Mutex
	b  strings.Builder
}

func (l *logBuf) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *logBuf) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

// scriptedSender answers every Send with whatever result says, and counts the
// calls.
type scriptedSender struct {
	calls  atomic.Int32
	result func(ctx context.Context) error
}

func (s *scriptedSender) Send(ctx context.Context, _ Payload) error {
	s.calls.Add(1)
	return s.result(ctx)
}

// runUntil runs u in the background and returns a function that stops it and
// waits for Run to return.
func runUntil(t *testing.T, u *Uploader, wake <-chan struct{}) (stop func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); u.Run(ctx, wake) }()
	return func() {
		cancel()
		select {
		case <-done:
		case <-time.After(settle):
			t.Fatal("Run did not return after the stop")
		}
	}
}

// A failed pass must be followed by a wait, and wakes must not cut it short.
// Every stored passing wakes the drain, so during a race a failed pass was
// followed by another at once for each passing that arrived: against a server
// answering 503 with Retry-After 120, the verifier counted about 180 requests
// in five minutes at the default settings.
//
// The wake channel is kept full here, as a race would keep it. The waits are
// recorded, and each also sleeps a real millisecond so the loop does not spin.
func TestAFailedPassWaitsAndIgnoresWakes(t *testing.T) {
	s := openStore(t)
	appendEvents(t, s, 3)
	send := &scriptedSender{result: func(context.Context) error {
		return errors.New("upload: server returned 503 Service Unavailable")
	}}
	const lo, hi = time.Millisecond, 10 * time.Millisecond
	u := mustNew(t, s, send, "venue-42", 200, quarantineEvery, lo, hi, quietLog())

	var mu sync.Mutex
	var waits []time.Duration
	u.sleep = func(ctx context.Context, d time.Duration) error {
		mu.Lock()
		waits = append(waits, d)
		mu.Unlock()
		return sleepUntil(ctx, time.Millisecond)
	}

	wake := NewWake()
	flood, stopFlood := context.WithCancel(context.Background())
	go func() {
		for flood.Err() == nil {
			Wake(wake)
			time.Sleep(50 * time.Microsecond)
		}
	}()
	stop := runUntil(t, u, wake)
	time.Sleep(200 * time.Millisecond)
	stop()
	stopFlood()

	mu.Lock()
	defer mu.Unlock()
	sends := int(send.calls.Load())
	if sends < 3 {
		t.Fatalf("only %d sends in 200ms; the test proves nothing", sends)
	}
	if sends > len(waits)+1 {
		t.Errorf("%d sends and %d waits: wakes started passes that the wait should have held back",
			sends, len(waits))
	}

	// Each within its pass's limit, which doubles from lo up to hi. And over
	// this many passes the later ones must go past lo, or the wait is not
	// growing: drawn correctly, they do nine times in ten each.
	limit := lo
	var longest time.Duration
	for i, d := range waits {
		if d <= 0 || d > limit {
			t.Errorf("wait %d was %v, want in (0, %v]", i+1, d, limit)
		}
		if i >= 4 && d > longest {
			longest = d
		}
		limit = min(2*limit, hi)
	}
	if len(waits) > 10 && longest <= lo {
		t.Errorf("%d waits and none past %v after the fourth: the wait is not growing", len(waits), lo)
	}
}

// A pass that works resets the count. Otherwise one outage would leave every
// later failure waiting as long as the worst of it.
func TestAPassThatWorksResetsTheWait(t *testing.T) {
	s := openStore(t)
	appendEvents(t, s, 2)

	var failing atomic.Bool
	failing.Store(true)
	send := &scriptedSender{result: func(context.Context) error {
		if failing.Load() {
			return errors.New("upload: server returned 503 Service Unavailable")
		}
		return nil
	}}
	logs := &logBuf{}
	u := mustNew(t, s, send, "venue-42", 200, quarantineEvery, time.Millisecond, 10*time.Millisecond,
		slog.New(slog.NewTextHandler(logs, nil)))

	var waits atomic.Int32
	u.sleep = func(ctx context.Context, d time.Duration) error {
		if waits.Add(1) == 3 {
			failing.Store(false) // the server comes back after the third failure
		}
		return sleepUntil(ctx, time.Millisecond)
	}

	wake := NewWake()
	stop := runUntil(t, u, wake)
	defer stop()

	waitFor(t, "the recovery to be logged", func() bool {
		return strings.Contains(logs.String(), "after_failed_passes=3")
	})

	// And it goes down again, with a passing that is new: appendEvents would
	// store the first one again, which is the same row, so nothing would be
	// queued and there would be nothing to fail.
	failing.Store(true)
	if _, err := s.Append(context.Background(), "10KM", protocol.FuncPassing,
		[]protocol.Record{{"c": "0000099", "t": "13:12:00.000"}}, nil); err != nil {
		t.Fatalf("Append: %v", err)
	}
	Wake(wake)
	defer func() {
		if t.Failed() {
			t.Logf("log:\n%s", logs.String())
		}
	}()
	waitFor(t, "the next failure to be logged as the first", func() bool {
		out := logs.String()
		return strings.LastIndex(out, "failed_passes=1 ") > strings.Index(out, "after_failed_passes=3")
	})
}

// A server that says how long to leave it alone is left alone that long. The
// sender stops its own attempts at the first such answer, and the drain waits
// at least what was asked: one request, not five a second later. Only 429 and
// 503 carry the request; the wait is capped, because a header of a day, from
// a bug or a proxy, would stop the sending for a day. The drain waits up to a
// tenth longer than asked, at random; see TestTheWaitARetryAfterAsksForIsSpread.
//
// A number of seconds too large for a time.Duration is capped like a day. It
// used to be multiplied first and wrap round: 9223372037 came out negative, so
// the sender tried again at once, and 18446744074 came out as 0.29 seconds.
func TestAServerThatAsksToWaitIsLeftAlone(t *testing.T) {
	spread := func(d time.Duration) time.Duration { return d + d/10 }
	tests := []struct {
		name     string
		status   int
		header   string
		requests int32         // what the server sees in one pass
		atLeast  time.Duration // the shortest the drain may wait after it
		atMost   time.Duration
		honoured bool
	}{
		{"503, seconds", 503, "120", 1, 120 * time.Second, spread(120 * time.Second), true},
		{"429, a date", 429, time.Now().Add(91 * time.Second).UTC().Format(http.TimeFormat), 1,
			85 * time.Second, spread(91 * time.Second), true},
		{"503, a day, capped", 503, "86400", 1, retryAfterMax, spread(retryAfterMax), true},
		{"503, past a Duration, capped", 503, "9223372037", 1, retryAfterMax, spread(retryAfterMax), true},
		{"503, wrapping to 0.29s, capped", 503, "18446744074", 1, retryAfterMax, spread(retryAfterMax), true},
		{"503, past an int, capped", 503, "99999999999999999999", 1, retryAfterMax, spread(retryAfterMax), true},
		{"500 does not carry it", 500, "120", 3, 0, 10 * time.Millisecond, false},
		{"503, unreadable", 503, "soon", 3, 0, 10 * time.Millisecond, false},
		{"503, negative past an int", 503, "-99999999999999999999", 3, 0, 10 * time.Millisecond, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var requests atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				requests.Add(1)
				w.Header().Set("Retry-After", tc.header)
				w.WriteHeader(tc.status)
			}))
			defer srv.Close()

			h, _ := NewHTTPSender(testConfig(srv.URL), quietLog())
			h.sleep = func(context.Context, time.Duration) error { return nil }

			s := openStore(t)
			appendEvents(t, s, 1)
			u := mustNew(t, s, h, "venue-42", 200, quarantineEvery, time.Millisecond, 10*time.Millisecond, quietLog())
			first := make(chan time.Duration, 1)
			u.sleep = func(ctx context.Context, d time.Duration) error {
				select {
				case first <- d:
				default:
				}
				<-ctx.Done() // one pass is all this test is about
				return ctx.Err()
			}

			stop := runUntil(t, u, NewWake())
			var d time.Duration
			select {
			case d = <-first:
			case <-time.After(settle):
				t.Fatal("the drain never waited")
			}
			stop()

			if n := requests.Load(); n != tc.requests {
				t.Errorf("the server saw %d requests in one pass, want %d", n, tc.requests)
			}
			if d < tc.atLeast || d > tc.atMost {
				t.Errorf("the drain waited %v, want between %v and %v", d, tc.atLeast, tc.atMost)
			}
		})
	}
}

// A stop during an outage is not a failure to warn about: the events are
// queued and go on the next start. Every stop during an outage logged one.
func TestAStopDuringAnOutageLogsNothing(t *testing.T) {
	s := openStore(t)
	appendEvents(t, s, 1)

	sending := make(chan struct{})
	var once sync.Once
	send := &scriptedSender{result: func(ctx context.Context) error {
		once.Do(func() { close(sending) })
		<-ctx.Done() // waiting out a backoff when the stop comes
		return fmt.Errorf("upload: 5 attempts: %w", ctx.Err())
	}}
	logs := &logBuf{}
	u := mustNew(t, s, send, "venue-42", 200, quarantineEvery, time.Millisecond, 10*time.Millisecond,
		slog.New(slog.NewTextHandler(logs, nil)))

	stop := runUntil(t, u, NewWake())
	select {
	case <-sending:
	case <-time.After(settle):
		t.Fatal("nothing was sent")
	}
	stop()

	if out := logs.String(); strings.Contains(out, "level=WARN") {
		t.Errorf("an orderly stop during an outage logged a warning:\n%s", out)
	}
}

// What a server asks for is the shortest wait, and the drain adds up to a
// tenth more at random. A date is an absolute time, so every agent told the
// same date came back at the same instant however it was told, and a number of
// seconds handed to several agents at once does the same: the very burst the
// server asked to be spared, at the moment it said it would be ready. The
// verifier drew 200 waits after "Retry-After: 120" and got 2m0s every time.
func TestTheWaitARetryAfterAsksForIsSpread(t *testing.T) {
	s := openStore(t)
	u := mustNew(t, s, newSender(), "venue-42", 200, quarantineEvery, time.Second, time.Minute, quietLog())
	const asked = 120 * time.Second
	seen := map[time.Duration]bool{}
	for i := range 200 {
		u.failures = 1 + i%8
		d := u.waitAfter(&waitRequest{wait: asked, err: errors.New("503")})
		if d < asked || d > asked+asked/10 {
			t.Fatalf("after %d failed passes the drain waited %v, want from %v to %v",
				u.failures, d, asked, asked+asked/10)
		}
		seen[d] = true
	}
	if len(seen) < 100 {
		t.Errorf("200 waits after Retry-After: 120 took only %d values; they are not spread", len(seen))
	}
}
