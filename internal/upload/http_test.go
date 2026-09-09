package upload

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func testConfig(endpoint string) HTTPConfig {
	return HTTPConfig{
		Endpoint: endpoint,
		APIKey:   "sk-not-a-real-key-9c1f",
		Timeout:  2 * time.Second,
		Attempts: 3,
		RetryMin: time.Millisecond,
		RetryMax: 5 * time.Millisecond,
	}
}

func onePayload() Payload {
	p, _ := NewPayload("venue-42", nil)
	return p
}

func TestSendPostsThePayload(t *testing.T) {
	var got struct {
		method string
		auth   string
		ctype  string
		body   Payload
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got.method = r.Method
		got.auth = r.Header.Get("Authorization")
		got.ctype = r.Header.Get("Content-Type")
		json.NewDecoder(r.Body).Decode(&got.body)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	h, err := NewHTTPSender(testConfig(srv.URL), quietLog())
	if err != nil {
		t.Fatalf("NewHTTPSender: %v", err)
	}
	if err := h.Send(context.Background(), onePayload()); err != nil {
		t.Fatalf("Send: %v", err)
	}

	if got.method != http.MethodPost {
		t.Errorf("method = %s, want POST", got.method)
	}
	if want := "Bearer sk-not-a-real-key-9c1f"; got.auth != want {
		t.Errorf("Authorization = %q, want %q", got.auth, want)
	}
	if got.ctype != "application/json" {
		t.Errorf("Content-Type = %q", got.ctype)
	}
	if got.body.AgentID != "venue-42" {
		t.Errorf("agent_id = %q", got.body.AgentID)
	}
}

// 5xx and 429 pass. The server is having a moment and the passings are still
// safe in the outbox meanwhile.
func TestTransientFailuresAreRetried(t *testing.T) {
	for _, status := range []int{http.StatusInternalServerError, http.StatusBadGateway,
		http.StatusServiceUnavailable, http.StatusTooManyRequests} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			var calls atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if calls.Add(1) < 3 {
					w.WriteHeader(status)
					return
				}
				w.WriteHeader(http.StatusOK)
			}))
			defer srv.Close()

			h, _ := NewHTTPSender(testConfig(srv.URL), quietLog())
			if err := h.Send(context.Background(), onePayload()); err != nil {
				t.Fatalf("Send: %v", err)
			}
			if n := calls.Load(); n != 3 {
				t.Errorf("server saw %d attempts, want 3", n)
			}
		})
	}
}

// A refusal will be a refusal on the thousandth attempt too. Retrying a 401 for
// ever is how nobody ever finds out the API key is wrong.
// Which refusals mean "this data" and which mean "this agent" is the
// distinction that decides whether quarantine is safe, so it is checked one
// status at a time rather than as "not 2xx".
func TestRefusalsAreNotRetriedAndAreClassified(t *testing.T) {
	cases := []struct {
		status int
		want   error
	}{
		{http.StatusBadRequest, ErrRejected},
		{http.StatusUnprocessableEntity, ErrRejected},
		// Halving is the right answer to a batch that is too big, so this is
		// content even though it is not about any one event's fields.
		{http.StatusRequestEntityTooLarge, ErrRejected},

		// None of these are about the passings. Quarantining on them would
		// throw away good data because somebody typed the URL wrong.
		{http.StatusUnauthorized, ErrMisconfigured},
		// A duplicate this agent re-sent on purpose must never be quarantined,
		// and 409 is what a unique-key violation answers by default.
		{http.StatusConflict, ErrMisconfigured},
		{http.StatusForbidden, ErrMisconfigured},
		{http.StatusNotFound, ErrMisconfigured},
		{http.StatusMethodNotAllowed, ErrMisconfigured},
		{http.StatusUnsupportedMediaType, ErrMisconfigured},
		// Unrecognised gets the safe answer, not the destructive one.
		{http.StatusTeapot, ErrMisconfigured},
	}

	for _, c := range cases {
		t.Run(http.StatusText(c.status), func(t *testing.T) {
			var calls atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				w.WriteHeader(c.status)
			}))
			defer srv.Close()

			h, _ := NewHTTPSender(testConfig(srv.URL), quietLog())
			err := h.Send(context.Background(), onePayload())
			if !errors.Is(err, c.want) {
				t.Fatalf("Send returned %v, want %v", err, c.want)
			}
			// The two must not be confusable, or the classification is
			// decoration: errors.Is on the wrong one has to say no.
			other := ErrRejected
			if c.want == ErrRejected {
				other = ErrMisconfigured
			}
			if errors.Is(err, other) {
				t.Errorf("%v also matches %v", err, other)
			}
			if n := calls.Load(); n != 1 {
				t.Errorf("server saw %d attempts, want 1 — a refusal must not be retried", n)
			}
		})
	}
}

// A quarantine reason of "400 Bad Request" tells whoever finds it nothing, and
// acting on a quarantined passing is the only thing that makes quarantine
// better than a drop.
func TestARefusalCarriesWhatTheServerSaid(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		// Over the limit, and with the newlines that would break a log line.
		fmt.Fprintf(w, "event id-1:\n  field \"c\" is not a number\n%s", strings.Repeat("x", 400))
	}))
	defer srv.Close()

	h, _ := NewHTTPSender(testConfig(srv.URL), quietLog())
	err := h.Send(context.Background(), onePayload())
	if err == nil {
		t.Fatal("Send accepted a 400")
	}
	msg := err.Error()

	if !strings.Contains(msg, `field "c" is not a number`) {
		t.Errorf("the error does not say what the server objected to: %v", msg)
	}
	if strings.ContainsAny(msg, "\n\r") {
		t.Errorf("the reason spans lines and will break a log: %q", msg)
	}
	if len(msg) > 512 {
		t.Errorf("the reason is %d bytes; a server answering with HTML would fill the outbox", len(msg))
	}
}

// Bounded, because the outbox is the outer retry loop and a better one: it
// survives a restart, and a retry loop does not.
func TestItGivesUpAfterTheAttemptLimit(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()

	h, _ := NewHTTPSender(testConfig(srv.URL), quietLog())
	err := h.Send(context.Background(), onePayload())
	if err == nil {
		t.Fatal("Send succeeded against a server that always fails")
	}
	if errors.Is(err, ErrRejected) {
		t.Error("a 500 was reported as a refusal, so the events would be quarantined")
	}
	if n := calls.Load(); n != 3 {
		t.Errorf("server saw %d attempts, want exactly the 3 configured", n)
	}
}

func TestNetworkFailuresAreRetried(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	url := srv.URL
	srv.Close() // nothing is listening now

	h, _ := NewHTTPSender(testConfig(url), quietLog())
	start := time.Now()
	err := h.Send(context.Background(), onePayload())
	if err == nil {
		t.Fatal("Send succeeded with nothing listening")
	}
	if errors.Is(err, ErrRejected) {
		t.Error("an unreachable server was reported as a refusal")
	}
	if time.Since(start) < time.Millisecond {
		t.Error("it did not pause between attempts")
	}
}

// The same trap as the accept loop and the read watchdog: a shutdown must not
// have to sit out a delay that has grown to the maximum.
func TestCancellationDuringBackoffReturnsPromptly(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()

	cfg := testConfig(srv.URL)
	cfg.Attempts = 20
	cfg.RetryMin = 2 * time.Second
	cfg.RetryMax = 10 * time.Second

	h, _ := NewHTTPSender(cfg, quietLog())
	ctx, cancel := context.WithCancel(context.Background())
	go func() { time.Sleep(60 * time.Millisecond); cancel() }()

	start := time.Now()
	if err := h.Send(ctx, onePayload()); err == nil {
		t.Fatal("Send succeeded")
	}
	if waited := time.Since(start); waited > time.Second {
		t.Errorf("took %v to notice cancellation — it sat out the backoff", waited)
	}
}

// Without jitter every agent behind a failed uplink retries in the same
// instant when it returns, turning one outage into a second, self-inflicted
// one. Full jitter spreads uniformly, so repeated draws must differ.
func TestBackoffIsJitteredAndBounded(t *testing.T) {
	const min, max = 10 * time.Millisecond, 80 * time.Millisecond

	seen := map[time.Duration]bool{}
	for range 200 {
		d := backoff(min, max, 4)
		if d <= 0 || d > max {
			t.Fatalf("backoff produced %v, outside (0, %v]", d, max)
		}
		seen[d] = true
	}
	if len(seen) < 20 {
		t.Errorf("200 draws produced only %d distinct delays — that is not jitter", len(seen))
	}

	// However many attempts, never past the cap.
	for attempt := 1; attempt <= 30; attempt++ {
		if d := backoff(min, max, attempt); d > max {
			t.Fatalf("attempt %d produced %v, over the %v cap", attempt, d, max)
		}
	}

	// And it does grow: late attempts reach higher than early ones can.
	early, late := time.Duration(0), time.Duration(0)
	for range 200 {
		if d := backoff(min, max, 1); d > early {
			early = d
		}
		if d := backoff(min, max, 5); d > late {
			late = d
		}
	}
	if late <= early {
		t.Errorf("attempt 5 tops out at %v against attempt 1's %v — it is not growing", late, early)
	}
}

// A venue on a slow uplink should not pay a fresh TCP and TLS handshake for
// every batch. Reusing the connection needs the body drained before it is
// closed.
func TestTheConnectionIsReused(t *testing.T) {
	var mu sync.Mutex
	conns := map[string]bool{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		conns[r.RemoteAddr] = true
		mu.Unlock()
		io.WriteString(w, strings.Repeat("x", 4096))
	}))
	defer srv.Close()

	h, _ := NewHTTPSender(testConfig(srv.URL), quietLog())
	for range 5 {
		if err := h.Send(context.Background(), onePayload()); err != nil {
			t.Fatalf("Send: %v", err)
		}
	}

	mu.Lock()
	defer mu.Unlock()
	if len(conns) != 1 {
		t.Errorf("five batches used %d connections, want 1 — the body is not being drained", len(conns))
	}
}

func TestNewHTTPSenderRejectsNonsense(t *testing.T) {
	if _, err := NewHTTPSender(HTTPConfig{Attempts: 3}, quietLog()); err == nil {
		t.Error("accepted an empty endpoint")
	}
	if _, err := NewHTTPSender(HTTPConfig{Endpoint: "https://x", Attempts: 0}, quietLog()); err == nil {
		t.Error("accepted zero attempts")
	}
}

// The key rides in a header on every request. It must not ride into a log line
// or an error alongside it.
func TestTheAPIKeyNeverReachesAnError(t *testing.T) {
	const key = "sk-not-a-real-key-9c1f"

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
	}))
	defer srv.Close()

	cfg := testConfig(srv.URL)
	h, _ := NewHTTPSender(cfg, quietLog())
	err := h.Send(context.Background(), onePayload())
	if err == nil {
		t.Fatal("Send succeeded against a 401")
	}
	if strings.Contains(err.Error(), key) {
		t.Errorf("the API key is in the error: %v", err)
	}

	// And when the server is simply not there, which is the error that quotes
	// the most about the request.
	srv.Close()
	h2, _ := NewHTTPSender(cfg, quietLog())
	err2 := h2.Send(context.Background(), onePayload())
	if err2 != nil && strings.Contains(err2.Error(), key) {
		t.Errorf("the API key is in the network error: %v", err2)
	}
}
