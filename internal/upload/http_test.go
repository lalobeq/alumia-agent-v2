package upload

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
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

	cfg := testConfig(url)
	h, _ := NewHTTPSender(cfg, quietLog())

	// The waits are recorded rather than timed. Timing them asked whether the
	// whole send took 1 ms, which random waits from (0, 1 ms] and (0, 2 ms]
	// often do not add up to: it failed about one run in twenty here, and on
	// Windows a slow connection attempt met it with no pause at all.
	var waits []time.Duration
	h.sleep = func(_ context.Context, d time.Duration) error {
		waits = append(waits, d)
		return nil
	}

	err := h.Send(context.Background(), onePayload())
	if err == nil {
		t.Fatal("Send succeeded with nothing listening")
	}
	if errors.Is(err, ErrRejected) {
		t.Error("an unreachable server was reported as a refusal")
	}

	// One pause between each pair of attempts, and none after the last.
	if len(waits) != cfg.Attempts-1 {
		t.Fatalf("paused %d times in %d attempts, want %d", len(waits), cfg.Attempts, cfg.Attempts-1)
	}
	// Each within its attempt's limit, which doubles from RetryMin up to
	// RetryMax; drawn at random below it, so above zero is all that is fixed.
	limit := cfg.RetryMin
	for i, d := range waits {
		if d <= 0 || d > limit {
			t.Errorf("pause %d was %v, want in (0, %v]", i+1, d, limit)
		}
		limit = min(2*limit, cfg.RetryMax)
	}
}

// The test above bounds each pause from above, which a pause that never grew
// would also pass: a random wait has no floor. So over many sends the second
// pause, drawn from (0, 2 ms], must sometimes go past the first one's 1 ms
// limit. Drawn correctly it does half the time; that fifty sends never would
// is about one chance in 10^15. A server that answers, rather than a closed
// port, because Windows is slow to refuse a connection to one.
func TestThePauseGrowsWithEachAttempt(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer srv.Close()

	cfg := testConfig(srv.URL)
	h, _ := NewHTTPSender(cfg, quietLog())
	var longest time.Duration
	var n int
	h.sleep = func(_ context.Context, d time.Duration) error {
		if n++; n%2 == 0 && d > longest { // every second pause of each send
			longest = d
		}
		return nil
	}

	for range 50 {
		h.Send(context.Background(), onePayload())
	}
	if longest <= cfg.RetryMin {
		t.Errorf("the second pause never went past %v in 50 sends: the wait is not growing", cfg.RetryMin)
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
// Doubling a time.Duration overflows before it reaches a ceiling near the top
// of its range, and the negative result made rand.Int64N panic at attempt 41,
// which in the drain's goroutine stops the whole agent. Nothing reaches that
// now that retry_max has a ceiling of ten minutes; backoff should not depend on
// it.
func TestBackoffDoesNotOverflow(t *testing.T) {
	const ceiling = time.Duration(math.MaxInt64)
	for attempt := 1; attempt <= 200; attempt++ {
		func() {
			defer func() {
				if r := recover(); r != nil {
					t.Fatalf("backoff(10ms, %v, %d) panicked: %v", ceiling, attempt, r)
				}
			}()
			if d := backoff(10*time.Millisecond, ceiling, attempt); d <= 0 {
				t.Fatalf("backoff(10ms, %v, %d) = %v, not positive", ceiling, attempt, d)
			}
		}()
	}
}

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

// NewHTTPSender refuses what cannot work, as New does. config.Validate refuses
// all of these first; this is for a caller that does not come through it.
//
// A timeout of zero or less is no timeout at all to http.Client, so one server
// that took the connection and never answered stopped the drain until a
// restart. An endpoint that can never be requested failed every attempt as a
// network error, retried for ever and never reported as the configuration it
// is. And the refusal must not quote the endpoint, which can carry a token.
func TestNewHTTPSenderRejectsNonsense(t *testing.T) {
	ok := HTTPConfig{Endpoint: "https://x/ingest", Attempts: 3, Timeout: time.Second}
	if _, err := NewHTTPSender(ok, quietLog()); err != nil {
		t.Fatalf("refused a sender that works: %v", err)
	}
	for _, tc := range []struct {
		name string
		edit func(*HTTPConfig)
	}{
		{"an empty endpoint", func(c *HTTPConfig) { c.Endpoint = "" }},
		{"zero attempts", func(c *HTTPConfig) { c.Attempts = 0 }},
		{"no timeout", func(c *HTTPConfig) { c.Timeout = 0 }},
		{"a negative timeout", func(c *HTTPConfig) { c.Timeout = -time.Second }},
		{"a port that is not a number", func(c *HTTPConfig) { c.Endpoint = "https://host:notaport/ingest?token=q-secret-77" }},
		{"another scheme", func(c *HTTPConfig) { c.Endpoint = "ftp://host/ingest?token=q-secret-77" }},
		{"no scheme", func(c *HTTPConfig) { c.Endpoint = "not a url?token=q-secret-77" }},
		{"no host", func(c *HTTPConfig) { c.Endpoint = "https:///ingest?token=q-secret-77" }},
		{"a relative path", func(c *HTTPConfig) { c.Endpoint = "/ingest?token=q-secret-77" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := ok
			tc.edit(&cfg)
			_, err := NewHTTPSender(cfg, quietLog())
			if err == nil {
				t.Fatalf("accepted %+v", cfg)
			}
			if strings.Contains(err.Error(), "q-secret-77") {
				t.Errorf("the refusal quotes the endpoint's token: %v", err)
			}
		})
	}
}

// A server, or a proxy in front of it, whose error page repeats the request
// back put the API key into the refusal, and from there into the quarantine
// reason kept on disk, the log, and the status page, which can be posted to
// another host. The key is blanked out of what the server said before any of
// it is kept, including a key the 256-byte cut would have kept only the start
// of, which is still part of the secret.
func TestAKeyTheServerRepeatsBackIsBlankedOut(t *testing.T) {
	const key = "sk-not-a-real-key-9c1f"
	for _, tc := range []struct {
		name string
		body func(auth string) string
	}{
		{"whole", func(auth string) string { return "bad request; you sent Authorization: " + auth }},
		{"cut at the limit", func(auth string) string { return strings.Repeat("x", 242) + " " + auth }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(http.StatusBadRequest)
				fmt.Fprint(w, tc.body(r.Header.Get("Authorization")))
			}))
			defer srv.Close()

			h, _ := NewHTTPSender(testConfig(srv.URL), quietLog())
			err := h.Send(context.Background(), onePayload())
			if !errors.Is(err, ErrRejected) {
				t.Fatalf("Send returned %v, want a refusal", err)
			}
			if strings.Contains(err.Error(), key[:6]) {
				t.Errorf("the key, or the start of it, is in the refusal: %v", err)
			}
		})
	}
}

// A token in the endpoint's query string is a credential too, and a server
// whose error page repeats the request line repeats it. Found by the verifier
// on 21 Nov 2026: the key was blanked out and the token was not, so it reached
// the status page and the health ping, which can go to another host. Blanked
// as the request carried it and decoded, and in full even where the cut falls
// inside it.
func TestATokenInTheEndpointIsBlankedOut(t *testing.T) {
	// Longer than the key, so that reading only a key's length past the
	// bound would cut it.
	const token = "tok-not-real/7e2a+b/0123456789abcdef0123456789"
	for _, tc := range []struct {
		name string
		body func(r *http.Request) string
	}{
		{"the request line", func(r *http.Request) string {
			return "cannot parse the body of POST " + r.URL.RequestURI()
		}},
		{"the query, decoded", func(r *http.Request) string {
			q, _ := url.QueryUnescape(r.URL.RawQuery)
			return "unexpected parameters " + q
		}},
		{"cut at the limit", func(r *http.Request) string {
			return strings.Repeat("x", 220) + " " + r.URL.RequestURI() // the token starts at byte 240
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(http.StatusBadRequest)
				fmt.Fprint(w, tc.body(r))
			}))
			defer srv.Close()

			h, err := NewHTTPSender(testConfig(srv.URL+"/v1/passings?token="+url.QueryEscape(token)), quietLog())
			if err != nil {
				t.Fatal(err)
			}
			err = h.Send(context.Background(), onePayload())
			if !errors.Is(err, ErrRejected) {
				t.Fatalf("Send returned %v, want a refusal", err)
			}
			for _, part := range []string{"tok-not", url.QueryEscape(token)[:9]} {
				if strings.Contains(err.Error(), part) {
					t.Errorf("the token, or the start of it, is in the refusal: %v", err)
				}
			}
		})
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

// A redirect is never delivery. Go follows a 301, 302 or 303 by sending a GET
// with no body, and a 307 or 308 by sending the POST again elsewhere; either
// way the answer that decided "delivered" came from somewhere other than the
// configured endpoint. A sign-in gateway that redirected a wrong credential to
// its login page, which answers 200, marked a whole race delivered that the
// server never saw.
//
// So no redirect is followed. A 3xx is a configuration to fix, like a 401: not
// a delivery, and not a refusal of the data either, which would quarantine
// passings that are perfectly good. The error says where the server pointed,
// without the password or the token a login page's address can carry, because
// the error reaches the log and the status page.
func TestARedirectIsNeverDelivery(t *testing.T) {
	for _, code := range []int{301, 302, 303, 307, 308} {
		t.Run(http.StatusText(code), func(t *testing.T) {
			var followed atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/elsewhere" {
					followed.Add(1)
					return // 200, with nothing stored: a login page
				}
				http.Redirect(w, r, "http://agent:pw-31337@"+r.Host+"/elsewhere?token=q-secret-7#f", code)
			}))
			defer srv.Close()

			h, err := NewHTTPSender(testConfig(srv.URL+"/ingest"), quietLog())
			if err != nil {
				t.Fatalf("NewHTTPSender: %v", err)
			}
			err = h.Send(context.Background(), onePayload())
			if err == nil {
				t.Fatal("Send returned nil for a redirect: the batch would be marked delivered")
			}
			if !errors.Is(err, ErrMisconfigured) {
				t.Errorf("got %v, want ErrMisconfigured", err)
			}
			if errors.Is(err, ErrRejected) {
				t.Errorf("a redirect was taken as a refusal of the data, which quarantines it: %v", err)
			}
			if n := followed.Load(); n != 0 {
				t.Errorf("the redirect was followed %d times", n)
			}
			if !strings.Contains(err.Error(), "/elsewhere") {
				t.Errorf("the error does not say where the server pointed: %v", err)
			}
			for _, secret := range []string{"pw-31337", "q-secret-7"} {
				if strings.Contains(err.Error(), secret) {
					t.Errorf("the error quotes %q from the redirect's address: %v", secret, err)
				}
			}
		})
	}
}

// Go copies the Authorization header to a redirect on the same host whatever
// the scheme, so an https endpoint that redirected to http sent the API key in
// plain text, past the config check that refuses an http endpoint. Not
// following redirects is what stops it, and this holds that in place.
func TestTheKeyIsNeverSentToARedirectTarget(t *testing.T) {
	var saw atomic.Value
	plain := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		saw.Store(r.Header.Get("Authorization"))
	}))
	defer plain.Close()
	secure := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, plain.URL+"/ingest", http.StatusTemporaryRedirect)
	}))
	defer secure.Close()

	h, err := NewHTTPSender(testConfig(secure.URL+"/ingest"), quietLog())
	if err != nil {
		t.Fatalf("NewHTTPSender: %v", err)
	}
	// Trust the test server's certificate and change nothing else: the client,
	// and its redirect policy, stay as NewHTTPSender built them.
	h.client.Transport = secure.Client().Transport

	h.Send(context.Background(), onePayload())
	if v, _ := saw.Load().(string); v != "" {
		t.Errorf("the plain-http server was sent %q", v)
	}
}

// The endpoint can carry a query string, and a URL can carry a user name and
// password. The HTTP client's error quotes the whole address, and that error
// becomes the status page's upload_error, which can be posted to another host,
// so it must not carry either. The endpoint is in the configuration anyway.
// What went wrong stays: the dial and its reason.
func TestANetworkErrorDoesNotQuoteTheURL(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	host := srv.Listener.Addr().String()
	srv.Close() // nothing is listening now

	h, err := NewHTTPSender(testConfig("http://agent:pw-31337@"+host+"/ingest?token=q-secret-77"), quietLog())
	if err != nil {
		t.Fatalf("NewHTTPSender: %v", err)
	}
	h.sleep = func(context.Context, time.Duration) error { return nil }

	err = h.Send(context.Background(), onePayload())
	if err == nil {
		t.Fatal("Send succeeded with nothing listening")
	}
	for _, secret := range []string{"q-secret-77", "pw-31337"} {
		if strings.Contains(err.Error(), secret) {
			t.Errorf("the error quotes %q from the endpoint: %v", secret, err)
		}
	}
	if !strings.Contains(err.Error(), "dial") {
		t.Errorf("the error no longer says what failed: %v", err)
	}
}

// Taking the address out of the client's error must leave what is inside it
// reachable. The drain tells a stop from a failure by finding the cancellation
// in the error, so a stop that arrives while a request is in flight must still
// carry context.Canceled, or it is logged as a failure again.
func TestAStopMidRequestIsStillAStop(t *testing.T) {
	// A server that has not answered yet. It reads the body first, because
	// Go's server notices a client going away only once the body has been
	// read: without that the handler waited for ever and Close waited on it.
	// Bounded too, so a mistake here costs a failure, not a hung run.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		select {
		case <-r.Context().Done():
		case <-time.After(settle):
		}
	}))
	defer srv.Close()

	// One attempt, so the request's own error is what Send returns. With more,
	// the pause after the cancelled request returns context.Canceled itself,
	// and the test passed with the request's error flattened to text.
	cfg := testConfig(srv.URL)
	cfg.Attempts = 1
	h, _ := NewHTTPSender(cfg, quietLog())
	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(50*time.Millisecond, cancel)

	err := h.Send(ctx, onePayload())
	if !errors.Is(err, context.Canceled) {
		t.Errorf("a stop mid-request returned %v, which does not carry context.Canceled", err)
	}
}
