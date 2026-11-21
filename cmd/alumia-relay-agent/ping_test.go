package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

// pinged records what the far end was told.
type pinged struct {
	mu    sync.Mutex
	views []statusView
	auth  []string
}

func (p *pinged) add(v statusView, auth string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.views = append(p.views, v)
	p.auth = append(p.auth, auth)
}

func (p *pinged) count() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.views)
}

func (p *pinged) last() (statusView, string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	n := len(p.views)
	if n == 0 {
		return statusView{}, ""
	}
	return p.views[n-1], p.auth[n-1]
}

func healthServer(t *testing.T, status int) (*httptest.Server, *pinged) {
	t.Helper()
	got := &pinged{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var v statusView
		json.NewDecoder(r.Body).Decode(&v)
		got.add(v, r.Header.Get("Authorization"))
		w.WriteHeader(status)
	}))
	t.Cleanup(srv.Close)
	return srv, got
}

func startPing(t *testing.T, cfg statusPingConfig, h *health) *pinger {
	t.Helper()
	p := newPinger(cfg, h, quietLog())
	if p == nil {
		t.Fatal("the pinger is switched off")
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go p.Run(ctx)
	return p
}

func waitCount(t *testing.T, got *pinged, n int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if got.count() >= n {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("only %d pings arrived, want %d", got.count(), n)
}

// The website has to say the same word the local page says, so the ping carries
// the same reading rather than a second one computed for the occasion.
func TestThePingSendsExactlyWhatThePageShows(t *testing.T) {
	srv, got := healthServer(t, http.StatusOK)

	h := newHealth()
	h.connected()
	h.stored(7)
	h.sendFailed(errors.New("500 Internal Server Error"))

	startPing(t, statusPingConfig{
		Endpoint: srv.URL, UploadEndpoint: srv.URL, APIKey: "sk-x",
		AgentID: "venue-42", Interval: time.Hour,
	}, h)
	waitCount(t, got, 1)

	sent, _ := got.last()
	page := h.view("venue-42", time.Now())

	if sent.State != page.State || sent.State != stateHolding {
		t.Errorf("the ping says %q and the page says %q", sent.State, page.State)
	}
	if sent.Detail != page.Detail {
		t.Errorf("the explanations differ:\n  ping %q\n  page %q", sent.Detail, page.Detail)
	}
	if sent.AgentID != "venue-42" || sent.Passings != 7 || sent.Connections != 1 {
		t.Errorf("the ping carries %+v", sent)
	}
	if sent.UploadError == "" {
		t.Errorf("the reason did not travel, so the website cannot show it")
	}
}

// The first one goes immediately. Before a race, the interval somebody cares
// about is the one they are waiting through to find out the agent came up.
func TestThePingDoesNotWaitAWholeIntervalToSayHello(t *testing.T) {
	srv, got := healthServer(t, http.StatusOK)
	startPing(t, statusPingConfig{
		Endpoint: srv.URL, UploadEndpoint: srv.URL,
		AgentID: "venue-42", Interval: time.Hour,
	}, newHealth())

	waitCount(t, got, 1)
}

func TestThePingRepeatsOnItsInterval(t *testing.T) {
	srv, got := healthServer(t, http.StatusOK)
	startPing(t, statusPingConfig{
		Endpoint: srv.URL, UploadEndpoint: srv.URL,
		AgentID: "venue-42", Interval: 50 * time.Millisecond,
	}, newHealth())

	waitCount(t, got, 3)
}

// The key belongs to the passings service. status.endpoint is a URL somebody
// types, and a configuration mistake should cost a failed ping rather than a
// credential.
func TestTheKeyTravelsOnlyToTheHostItBelongsTo(t *testing.T) {
	same, sameGot := healthServer(t, http.StatusOK)
	other, otherGot := healthServer(t, http.StatusOK)

	startPing(t, statusPingConfig{
		Endpoint: same.URL + "/health", UploadEndpoint: same.URL + "/v1/passings",
		APIKey: "sk-live-SECRET", AgentID: "v", Interval: time.Hour,
	}, newHealth())
	waitCount(t, sameGot, 1)
	if _, auth := sameGot.last(); auth != "Bearer sk-live-SECRET" {
		t.Errorf("same host got %q, want the bearer token", auth)
	}

	startPing(t, statusPingConfig{
		Endpoint: other.URL + "/health", UploadEndpoint: same.URL + "/v1/passings",
		APIKey: "sk-live-SECRET", AgentID: "v", Interval: time.Hour,
	}, newHealth())
	waitCount(t, otherGot, 1)
	if _, auth := otherGot.last(); auth != "" {
		t.Errorf("a different host received %q", auth)
	}
}

// A different port is a different service, and may well be somebody else's.
func TestSameHostMeansHostAndPort(t *testing.T) {
	cases := []struct {
		a, b string
		want bool
	}{
		{"https://api.example.com/health", "https://api.example.com/v1/passings", true},
		{"https://api.example.com:443/h", "https://api.example.com:443/p", true},
		{"https://api.example.com:9000/h", "https://api.example.com/p", false},
		{"https://health.example.com/h", "https://api.example.com/p", false},
		{"https://api.example.com/h", "not a url at all", false},
		{"", "https://api.example.com/p", false},

		// The port a scheme implies is a port. Compared as text, http://localhost
		// and https://localhost were one service, and the key went to port 80
		// in plain text. Found by the verifier, 20 Nov 2026.
		{"http://localhost/health", "https://localhost/v1/passings", false},
		{"http://127.0.0.1:8443/health", "https://127.0.0.1:8443/v1/passings", false},
		{"https://api.example.com:443/h", "https://api.example.com/p", true},
		{"http://localhost:80/h", "http://localhost/p", true},
		{"https://API.Example.com/h", "https://api.example.com/p", true},
		{"https://[::1]:8443/h", "https://[::1]:8443/p", true},
	}
	for _, c := range cases {
		if got := sameHost(c.a, c.b); got != c.want {
			t.Errorf("sameHost(%q, %q) = %v, want %v", c.a, c.b, got, c.want)
		}
	}
}

// A failed ping says nothing about the agent's health. The likeliest reason it
// failed is the network to the server, which is exactly what makes HOLDING
// true — an agent whose health got worse because its health report failed would
// be reporting on its own reporting.
func TestAFailedPingDoesNotChangeTheWord(t *testing.T) {
	srv, got := healthServer(t, http.StatusInternalServerError)

	h := newHealth()
	h.stored(3)
	h.sent(3)

	startPing(t, statusPingConfig{
		Endpoint: srv.URL, UploadEndpoint: srv.URL,
		AgentID: "venue-42", Interval: 30 * time.Millisecond,
	}, h)
	waitCount(t, got, 3)

	if v := h.view("venue-42", time.Now()); v.State != stateOK {
		t.Errorf("the word became %q because the health ping failed", v.State)
	}
	if v := h.view("venue-42", time.Now()); v.UploadError != "" {
		t.Errorf("a failed ping was recorded as an upload failure: %q", v.UploadError)
	}
}

// And an unreachable endpoint is the same claim, with no server at all.
func TestAnUnreachableEndpointIsSurvivable(t *testing.T) {
	h := newHealth()
	h.stored(1)
	h.sent(1)

	p := newPinger(statusPingConfig{
		Endpoint: "http://127.0.0.1:1/health", UploadEndpoint: "http://127.0.0.1:1/v1",
		AgentID: "v", Interval: 20 * time.Millisecond,
	}, h, quietLog())

	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()

	done := make(chan struct{})
	go func() { p.Run(ctx); close(done) }()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not return after its context ended")
	}
	if v := h.view("v", time.Now()); v.State != stateOK {
		t.Errorf("the word became %q with nothing listening on the health endpoint", v.State)
	}
}

// Off is the default and a nil pinger is not a special case at the call site.
func TestNoEndpointMeansNoPing(t *testing.T) {
	if p := newPinger(statusPingConfig{Interval: time.Second}, newHealth(), quietLog()); p != nil {
		t.Fatal("a pinger was built with no endpoint")
	}
	var p *pinger
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	p.Run(ctx) // must not panic
}

// A URL is logged at startup, and one somebody pasted may carry a token.
func TestTheLoggedURLDropsItsQuery(t *testing.T) {
	got := redactURL("https://example.com/api/health?token=sk-live-SECRET&x=1")
	if strings.Contains(got, "SECRET") || strings.Contains(got, "token=") {
		t.Errorf("redactURL kept the query: %q", got)
	}
	if !strings.Contains(got, "example.com/api/health") {
		t.Errorf("redactURL lost the part worth logging: %q", got)
	}
}

// Choosing not to send the key must be visible, or the first 401 from a health
// endpoint looks like a bug in the agent.
func TestTheCredentialDecisionIsLogged(t *testing.T) {
	logs := &syncBuf{}
	newPinger(statusPingConfig{
		Endpoint: "https://health.example.com/h", UploadEndpoint: "https://api.example.com/p",
		APIKey: "sk-x", AgentID: "v", Interval: time.Minute,
	}, newHealth(), slogTo(logs))

	if !strings.Contains(logs.String(), "not sent elsewhere") {
		t.Errorf("nothing says the key was withheld:\n%s", logs.String())
	}
	if strings.Contains(logs.String(), "sk-x") {
		t.Errorf("the key is in the log:\n%s", logs.String())
	}
}

// A fragment and userinfo are two more places a URL can carry something that
// should not be logged, and neither is a query string. redactURL names what it
// keeps rather than removing what it knows about, so both go without anyone
// having thought of them — this test is what says so.
func TestTheLoggedURLKeepsOnlyWhatItNames(t *testing.T) {
	cases := []struct{ in, want string }{
		{"https://example.com/api/health?token=sk-SECRET", "https://example.com/api/health"},
		{"https://user:pw-SECRET@example.com/h", "https://example.com/h"},
		{"https://example.com/h#frag-SECRET", "https://example.com/h"},
		{"https://example.com:8443/h?a=1#b", "https://example.com:8443/h"},
	}
	for _, c := range cases {
		got := redactURL(c.in)
		if got != c.want {
			t.Errorf("redactURL(%q) = %q, want %q", c.in, got, c.want)
		}
		if strings.Contains(got, "SECRET") {
			t.Errorf("redactURL(%q) leaked: %q", c.in, got)
		}
	}
	if got := redactURL("://nonsense"); !strings.Contains(got, "unparseable") {
		t.Errorf("redactURL on nonsense = %q", got)
	}
}

// The ping follows no redirect. Go copies the Authorization header to a
// redirect whenever the host name matches, whatever the port or the scheme, so
// an https health endpoint answering with a redirect to plain http on the same
// host sent the key in plain text. The uploader already refused redirects for
// that reason; the ping did not. Found by the verifier, 20 Nov 2026.
//
// The test server's transport is swapped in so that its certificate is
// trusted. What is under test, the redirect policy, is the pinger's own.
func TestThePingFollowsNoRedirect(t *testing.T) {
	reached := make(chan string, 1)
	plain := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reached <- r.Header.Get("Authorization")
	}))
	t.Cleanup(plain.Close)
	secure := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, plain.URL+"/health", http.StatusTemporaryRedirect)
	}))
	t.Cleanup(secure.Close)

	p := newPinger(statusPingConfig{
		Endpoint: secure.URL + "/health", UploadEndpoint: secure.URL + "/v1/passings",
		APIKey: "sk-live-SECRET", AgentID: "venue-42", Interval: time.Hour,
	}, newHealth(), quietLog())
	if p.key == "" {
		t.Fatal("the fixture is wrong: the key was not chosen for the same host")
	}
	p.client.Transport = secure.Client().Transport
	p.send(context.Background())

	select {
	case auth := <-reached:
		t.Errorf("the ping followed a redirect to plain http, carrying %q", auth)
	default:
	}
}

// A failed ping is logged without its URL. client.Do's error quotes the whole
// address, query string and all, and status.endpoint is a URL somebody pasted.
// Found by the verifier, 20 Nov 2026.
func TestAFailedPingKeepsItsURLOutOfTheLog(t *testing.T) {
	var logs strings.Builder
	endpoint := fmt.Sprintf("http://127.0.0.1:%d/health?token=PING-TOKEN-IN-QUERY", freePort(t))
	p := newPinger(statusPingConfig{
		Endpoint: endpoint, UploadEndpoint: "https://api.alumia.example/v1/passings",
		AgentID: "venue-42", Interval: time.Hour,
	}, newHealth(), slogTo(&logs))
	p.send(context.Background())

	if !strings.Contains(logs.String(), "health ping failed") {
		t.Fatalf("the fixture is wrong: nothing says the ping failed:\n%s", logs.String())
	}
	if strings.Contains(logs.String(), "PING-TOKEN-IN-QUERY") {
		t.Errorf("the query string of status.endpoint reached the log:\n%s", logs.String())
	}
}
