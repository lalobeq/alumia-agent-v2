package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lalobeq/alumia-agent-v2/internal/config"
	"github.com/lalobeq/alumia-agent-v2/internal/protocol"
	"github.com/lalobeq/alumia-agent-v2/internal/store"
)

// The premise, in one test: two counts agree and the sets do not.
//
// A row count says yes to this, and it is the failure worth building the whole
// command for, because nobody notices it until a runner asks where their time
// went.
func TestEqualCountsAreNotAgreement(t *testing.T) {
	mine := []string{"a", "b", "c"}
	theirs := []string{"a", "b", "d"}

	missing, extra := difference(mine, theirs)
	if len(mine) != len(theirs) {
		t.Fatal("the fixture does not have equal counts, so it tests nothing")
	}
	if len(missing) != 1 || missing[0] != "c" {
		t.Errorf("missing = %v, want [c]", missing)
	}
	if len(extra) != 1 || extra[0] != "d" {
		t.Errorf("extra = %v, want [d]", extra)
	}
}

func TestDifference(t *testing.T) {
	cases := []struct {
		name           string
		mine, theirs   []string
		missing, extra []string
	}{
		{"identical", []string{"a", "b"}, []string{"b", "a"}, nil, nil},
		{"server has none", []string{"a", "b"}, nil, []string{"a", "b"}, nil},
		{"agent has none", nil, []string{"a"}, nil, []string{"a"}},
		{"both empty", nil, nil, nil, nil},
		// Listed once, as missing is: a passing the server holds twice is one
		// passing, and heldTwice says the rest. Found by the verifier on 21 Nov
		// 2026, when it was counted and listed twice.
		{"an extra held twice", []string{"a"}, []string{"a", "x", "x"}, nil, []string{"x"}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			missing, extra := difference(c.mine, c.theirs)
			if strings.Join(missing, ",") != strings.Join(c.missing, ",") {
				t.Errorf("missing = %v, want %v", missing, c.missing)
			}
			if strings.Join(extra, ",") != strings.Join(c.extra, ",") {
				t.Errorf("extra = %v, want %v", extra, c.extra)
			}
		})
	}
}

// idsServer stands in for the far end, and records what it was asked.
type idsServer struct {
	*httptest.Server
	ids      []string
	gotAgent string
	gotSince string
	gotAuth  string
	status   int
}

func newIDsServer(t *testing.T, ids []string) *idsServer {
	t.Helper()
	s := &idsServer{ids: ids, status: http.StatusOK}
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.gotAgent = r.URL.Query().Get("agent_id")
		s.gotSince = r.URL.Query().Get("since")
		s.gotAuth = r.Header.Get("Authorization")
		if s.status != http.StatusOK {
			w.WriteHeader(s.status)
			return
		}
		json.NewEncoder(w).Encode(map[string]any{"ids": s.ids})
	}))
	t.Cleanup(s.Close)
	return s
}

// outboxWith stores n passings and returns their ids and a config pointing at
// them.
func outboxWith(t *testing.T, n int, endpoint string) (config.Config, []string) {
	t.Helper()
	cfg := testConfig(t, endpoint)

	st, err := store.Open(cfg.Store.Path)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer st.Close()

	ids := make([]string, n)
	for i := range n {
		rec := protocol.Record{"c": strings.Repeat("0", 6) + string(rune('1'+i)), "t": "13:11:30.904"}
		if _, err := st.Append(context.Background(), "10KM", protocol.FuncPassing, []protocol.Record{rec}, nil); err != nil {
			t.Fatalf("Append: %v", err)
		}
		ids[i] = store.EventID("10KM", protocol.FuncPassing, rec)
	}
	return cfg, ids
}

// It asks the server rather than reading its own delivered_at, and that is the
// point: "the agent believes it sent this" is the belief under test.
func TestReconcileAsksTheServerRatherThanItself(t *testing.T) {
	srv := newIDsServer(t, nil)
	cfg, ids := outboxWith(t, 3, srv.URL)

	// Mark everything delivered. The outbox now believes the server has all of
	// it; the server says otherwise, and the server wins.
	st, _ := store.Open(cfg.Store.Path)
	st.MarkDelivered(context.Background(), ids)
	st.Close()

	res, err := reconcile(context.Background(), cfg,
		reconcileOptions{Window: time.Hour, IDsURL: srv.URL, Timeout: 5 * time.Second})
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if len(res.Missing) != 3 {
		t.Errorf("missing %d, want 3 — the outbox's own opinion was believed", len(res.Missing))
	}
	if res.agreed() {
		t.Errorf("reported agreement while the server holds nothing")
	}
}

func TestReconcileAgreesWhenTheSetsMatch(t *testing.T) {
	var srv *idsServer
	srv = newIDsServer(t, nil)
	cfg, ids := outboxWith(t, 4, srv.URL)
	srv.ids = ids

	res, err := reconcile(context.Background(), cfg,
		reconcileOptions{Window: time.Hour, IDsURL: srv.URL, Timeout: 5 * time.Second})
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if !res.agreed() {
		t.Errorf("missing %v, extra %v", res.Missing, res.Extra)
	}
	if res.Mine != 4 || res.Theirs != 4 {
		t.Errorf("counted %d and %d, want 4 and 4", res.Mine, res.Theirs)
	}

	// It scoped the question, or the answer would be about every venue.
	if srv.gotAgent != cfg.AgentID {
		t.Errorf("asked for agent %q, want %q", srv.gotAgent, cfg.AgentID)
	}
	if _, err := time.Parse(time.RFC3339, srv.gotSince); err != nil {
		t.Errorf("since %q is not RFC 3339: %v", srv.gotSince, err)
	}
	if srv.gotAuth == "" {
		t.Errorf("the request carried no credential")
	}
}

// The repair. Requeueing is safe to repeat because identity absorbs a
// duplicate, and it destroys nothing.
func TestResendRequeuesOnlyWhatIsMissing(t *testing.T) {
	srv := newIDsServer(t, nil)
	cfg, ids := outboxWith(t, 8, srv.URL)

	st, _ := store.Open(cfg.Store.Path)
	st.MarkDelivered(context.Background(), ids)
	st.Close()

	// The server has all but one, which is under the ceiling.
	srv.ids = ids[:7]

	res, err := reconcile(context.Background(), cfg, reconcileOptions{
		Window: time.Hour, IDsURL: srv.URL, Timeout: 5 * time.Second, Resend: true,
	})
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if res.Requeued != 1 {
		t.Fatalf("requeued %d, want the 1 that was missing", res.Requeued)
	}

	st, _ = store.Open(cfg.Store.Path)
	defer st.Close()
	pending, err := st.Pending(context.Background())
	if err != nil {
		t.Fatalf("Pending: %v", err)
	}
	if pending != 1 {
		t.Errorf("%d queued, want the 1 requeued", pending)
	}
	if n, _ := st.Count(context.Background()); n != 8 {
		t.Errorf("%d events on disk; requeueing must not remove anything", n)
	}
}

// The guard that matters. A misconfigured URL, a wrong agent filter and an
// empty page all look identical to a lost race, and a tool that repaired on
// that would push a whole event back through an unhealthy server.
func TestResendRefusesWhenTheServerReportsNothing(t *testing.T) {
	srv := newIDsServer(t, nil)
	cfg, ids := outboxWith(t, 5, srv.URL)

	st, _ := store.Open(cfg.Store.Path)
	st.MarkDelivered(context.Background(), ids)
	st.Close()

	res, err := reconcile(context.Background(), cfg, reconcileOptions{
		Window: time.Hour, IDsURL: srv.URL, Timeout: 5 * time.Second, Resend: true,
	})
	if err == nil {
		t.Fatal("resent a whole outbox because the server answered with nothing")
	}
	if !strings.Contains(err.Error(), "-force") {
		t.Errorf("the refusal does not say how to override it: %v", err)
	}
	// The specific sentence, not just any refusal. The ceiling guard would
	// also stop this — an empty answer is always 100% missing — and it would
	// say the data is gone rather than that the question was probably wrong.
	// Asserting only that something refused cannot tell the two apart.
	if !strings.Contains(err.Error(), "nothing at all") {
		t.Errorf("the refusal blames the data rather than the answer: %v", err)
	}
	if !strings.Contains(err.Error(), "endpoint") {
		t.Errorf("the refusal does not suggest where to look: %v", err)
	}
	if res.Requeued != 0 {
		t.Errorf("requeued %d despite refusing", res.Requeued)
	}
	// And the numbers survive the refusal, because they are what somebody
	// needs in order to decide about -force.
	if res.Mine != 5 || len(res.Missing) != 5 {
		t.Errorf("the report was lost with the error: %+v", res)
	}
}

func TestResendRefusesAboveTheCeiling(t *testing.T) {
	srv := newIDsServer(t, nil)
	cfg, ids := outboxWith(t, 8, srv.URL)

	st, _ := store.Open(cfg.Store.Path)
	st.MarkDelivered(context.Background(), ids)
	st.Close()

	// Half missing: well over the quarter this will do unasked, and not zero,
	// so it is the share guard rather than the empty-answer one.
	srv.ids = ids[:4]

	_, err := reconcile(context.Background(), cfg, reconcileOptions{
		Window: time.Hour, IDsURL: srv.URL, Timeout: 5 * time.Second, Resend: true,
	})
	if err == nil {
		t.Fatal("resent half an outbox unasked")
	}
	if !strings.Contains(err.Error(), "%") {
		t.Errorf("the refusal does not say how much is missing: %v", err)
	}
}

// A server that genuinely lost a race is a real thing, and somebody has to be
// able to say so.
func TestForceOverridesTheGuards(t *testing.T) {
	srv := newIDsServer(t, nil)
	cfg, ids := outboxWith(t, 5, srv.URL)

	st, _ := store.Open(cfg.Store.Path)
	st.MarkDelivered(context.Background(), ids)
	st.Close()

	res, err := reconcile(context.Background(), cfg, reconcileOptions{
		Window: time.Hour, IDsURL: srv.URL, Timeout: 5 * time.Second,
		Resend: true, Force: true,
	})
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if res.Requeued != 5 {
		t.Errorf("requeued %d, want all 5", res.Requeued)
	}
}

// Read-only unless asked. A tool run at eight in the morning by somebody who is
// worried must not be able to make anything worse by being run.
func TestWithoutResendNothingChanges(t *testing.T) {
	srv := newIDsServer(t, nil)
	cfg, ids := outboxWith(t, 5, srv.URL)

	st, _ := store.Open(cfg.Store.Path)
	st.MarkDelivered(context.Background(), ids)
	st.Close()

	if _, err := reconcile(context.Background(), cfg,
		reconcileOptions{Window: time.Hour, IDsURL: srv.URL, Timeout: 5 * time.Second}); err != nil {
		t.Fatalf("reconcile: %v", err)
	}

	st, _ = store.Open(cfg.Store.Path)
	defer st.Close()
	if n, _ := st.Pending(context.Background()); n != 0 {
		t.Errorf("%d passings were requeued without -resend", n)
	}
}

func TestAServerThatWillNotAnswerIsAnError(t *testing.T) {
	srv := newIDsServer(t, nil)
	srv.status = http.StatusInternalServerError
	cfg, _ := outboxWith(t, 2, srv.URL)

	_, err := reconcile(context.Background(), cfg,
		reconcileOptions{Window: time.Hour, IDsURL: srv.URL, Timeout: 5 * time.Second})
	if err == nil {
		t.Fatal("a 500 was treated as an answer")
	}
	if !strings.Contains(err.Error(), "500") {
		t.Errorf("the error does not say what happened: %v", err)
	}
}

// Derived from upload.endpoint so a working configuration needs no second URL,
// and overridable because the real server's routing is not ours to decide.
func TestWhereItAsks(t *testing.T) {
	cfg := config.Defaults()
	cfg.Upload.Endpoint = "https://api.example.com/v1/passings"
	if got := idsURL(cfg, ""); got != "https://api.example.com/v1/passings/ids" {
		t.Errorf("idsURL = %q", got)
	}
	cfg.Upload.Endpoint = "https://api.example.com/v1/passings/"
	if got := idsURL(cfg, ""); got != "https://api.example.com/v1/passings/ids" {
		t.Errorf("a trailing slash produced %q", got)
	}
	if got := idsURL(cfg, "https://elsewhere/x"); got != "https://elsewhere/x" {
		t.Errorf("the override was ignored: %q", got)
	}
}

// A difference is the whole reason the command exists, so a script that runs it
// at the end of an event finds out without reading.
func TestTheExitCodeSaysWhetherTheyAgree(t *testing.T) {
	srv := newIDsServer(t, nil)
	cfg, ids := outboxWith(t, 3, srv.URL)

	dir := filepath.Dir(cfg.Store.Path)
	path := filepath.Join(dir, "alumia.toml")
	// The store path in single quotes, as windows-setup.html tells operators to
	// write it. In double quotes TOML reads a backslash as the start of an
	// escape, so the Windows temporary path C:\Users\... failed to load, on
	// "\U". A temporary path never contains a single quote.
	body := "agent_id = \"" + cfg.AgentID + "\"\n\n" +
		"[[source]]\nname = \"s\"\nlisten = \"127.0.0.1:5000\"\n\n" +
		"[store]\npath = '" + cfg.Store.Path + "'\n\n" +
		"[upload]\nendpoint = \"" + srv.URL + "\"\napi_key = \"sk-x\"\n"
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatalf("writing the config: %v", err)
	}

	var out, errs strings.Builder
	code := cmdReconcile(context.Background(),
		[]string{"-config", path, "-ids-url", srv.URL}, &out, &errs)
	if code == 0 {
		t.Errorf("exit 0 while the server holds none of %d passings", len(ids))
	}
	if !strings.Contains(out.String(), "the server does not have") {
		t.Errorf("the report does not say what is missing:\n%s", out.String())
	}

	srv.ids = ids
	out.Reset()
	code = cmdReconcile(context.Background(),
		[]string{"-config", path, "-ids-url", srv.URL}, &out, &errs)
	if code != 0 {
		t.Errorf("exit %d when the sets match (stderr: %s)", code, errs.String())
	}
	if !strings.Contains(out.String(), "Nothing is missing") {
		t.Errorf("the report does not say they agree:\n%s", out.String())
	}
}

// A repair does not make the two sides agree; it schedules agreement. So the
// run that repairs still reports a difference, and the report has to say so —
// somebody who has just fixed something successfully and is handed a non-zero
// exit deserves to know why.
func TestARepairSaysAgreementIsStillToCome(t *testing.T) {
	srv := newIDsServer(t, nil)
	cfg, ids := outboxWith(t, 4, srv.URL)

	st, _ := store.Open(cfg.Store.Path)
	st.MarkDelivered(context.Background(), ids)
	st.Close()

	res, err := reconcile(context.Background(), cfg, reconcileOptions{
		Window: time.Hour, IDsURL: srv.URL, Timeout: 5 * time.Second,
		Resend: true, Force: true,
	})
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if res.Requeued != 4 {
		t.Fatalf("requeued %d, want 4", res.Requeued)
	}
	if res.agreed() {
		t.Errorf("reported agreement immediately after requeueing")
	}

	var out strings.Builder
	report(&out, cfg.AgentID, res)
	if !strings.Contains(out.String(), "requeued 4") {
		t.Errorf("the report does not mention the repair:\n%s", out.String())
	}
	if !strings.Contains(out.String(), "will not agree") {
		t.Errorf("the report does not explain the non-zero exit:\n%s", out.String())
	}
}

// The tests below come from the verifier's run on this package, 20 Nov 2026.
// Each one failed against the code as it was.

// reconcile follows no redirect, for the uploader's reason: Go copies the
// Authorization header to a redirect on the same host name whatever the port
// or scheme, and the answer that decides "nothing is missing" would come from
// somewhere other than the server that was asked.
func TestReconcileFollowsNoRedirect(t *testing.T) {
	reached := make(chan string, 1)
	elsewhere := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reached <- r.Header.Get("Authorization")
		json.NewEncoder(w).Encode(map[string]any{"ids": []string{}})
	}))
	t.Cleanup(elsewhere.Close)
	first := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, elsewhere.URL+"/somebody-elses-service", http.StatusFound)
	}))
	t.Cleanup(first.Close)

	cfg, _ := outboxWith(t, 0, first.URL+"/v1/passings")
	_, err := reconcile(context.Background(), cfg,
		reconcileOptions{Window: time.Hour, Timeout: 5 * time.Second})
	if err == nil {
		t.Errorf("a redirect was followed and its answer believed")
	} else if !strings.Contains(err.Error(), "redirect") {
		t.Errorf("the error does not say it was a redirect: %v", err)
	}
	select {
	case auth := <-reached:
		t.Errorf("the redirect target, on another port, was asked, carrying %q", auth)
	default:
	}
}

// -ids-url is a URL somebody types, and the ping's rule applies to it: the
// upload key goes only to the host and port of upload.endpoint. Anything else
// is refused before anything is sent, and the refusal does not quote it.
func TestReconcileSendsTheKeyOnlyToTheUploadHost(t *testing.T) {
	reached := make(chan string, 1)
	other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reached <- r.Header.Get("Authorization")
		json.NewEncoder(w).Encode(map[string]any{"ids": []string{}})
	}))
	t.Cleanup(other.Close)

	cfg, _ := outboxWith(t, 0, "https://api.alumia.example/v1/passings")
	_, err := reconcile(context.Background(), cfg, reconcileOptions{
		Window: time.Hour, IDsURL: other.URL + "/ids?key=TOKEN-IN-IDS-URL", Timeout: 5 * time.Second})
	if err == nil || !strings.Contains(err.Error(), "-ids-url") {
		t.Errorf("reconcile = %v, want a refusal naming -ids-url", err)
	}
	if err != nil && strings.Contains(err.Error(), "TOKEN-IN-IDS-URL") {
		t.Errorf("the refusal quotes the query string: %v", err)
	}
	select {
	case auth := <-reached:
		t.Errorf("a server on another host was asked, carrying %q", auth)
	default:
	}
}

// fetchIDs said it kept the URL out of its error, and it did not: client.Do's
// error quotes the whole address, query string and all.
func TestReconcileKeepsTheURLOutOfItsErrors(t *testing.T) {
	base := fmt.Sprintf("https://127.0.0.1:%d", freePort(t))
	for _, tc := range []struct{ endpoint, idsURL, token string }{
		{base + "/v1/passings?token=TOKEN-IN-UPLOAD-QUERY", "", "TOKEN-IN-UPLOAD-QUERY"},
		{base + "/v1/passings", base + "/ids?key=TOKEN-IN-IDS-URL", "TOKEN-IN-IDS-URL"},
	} {
		cfg, _ := outboxWith(t, 0, tc.endpoint)
		_, err := reconcile(context.Background(), cfg,
			reconcileOptions{Window: time.Hour, IDsURL: tc.idsURL, Timeout: 2 * time.Second})
		if err == nil {
			t.Fatalf("%s: reconcile against a closed port succeeded", tc.token)
		}
		if strings.Contains(err.Error(), tc.token) {
			t.Errorf("the error quotes the query string: %v", err)
		}
	}
}

// The ids URL is upload.endpoint's path with /ids added. Added to the whole
// text, an endpoint with a query put /ids inside the query, and the server was
// asked at the upload path with venue = "5/ids".
func TestTheIDsURLKeepsTheEndpointsQuery(t *testing.T) {
	var gotPath, gotVenue string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath, gotVenue = r.URL.Path, r.URL.Query().Get("venue")
		json.NewEncoder(w).Encode(map[string]any{"ids": []string{}})
	}))
	t.Cleanup(srv.Close)

	cfg, _ := outboxWith(t, 0, srv.URL+"/v1/passings/?venue=5")
	if _, err := reconcile(context.Background(), cfg,
		reconcileOptions{Window: time.Hour, Timeout: 5 * time.Second}); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if gotPath != "/v1/passings/ids" || gotVenue != "5" {
		t.Errorf("the server was asked at %q with venue=%q, want /v1/passings/ids and 5", gotPath, gotVenue)
	}
}

// A passing the server holds twice is a double count at the server, and
// comparing sets threw the second copy away: the report said "the same 3
// passings" beside "at the server 4", and the exit code was 0.
func TestReconcileReportsWhatTheServerHoldsTwice(t *testing.T) {
	srv := newIDsServer(t, nil)
	cfg, ids := outboxWith(t, 3, srv.URL)
	srv.ids = append(append([]string{}, ids...), ids[1], ids[1]) // three copies of one

	res, err := reconcile(context.Background(), cfg,
		reconcileOptions{Window: time.Hour, IDsURL: srv.URL, Timeout: 5 * time.Second})
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if res.agreed() {
		t.Errorf("agreed() with %d at the server and %d here", res.Theirs, res.Mine)
	}
	var out strings.Builder
	report(&out, cfg.AgentID, res)
	if !strings.Contains(out.String(), "more than once") || !strings.Contains(out.String(), ids[1]) {
		t.Errorf("the report does not name the passing held twice:\n%s", out.String())
	}
	if len(res.Twice) != 1 {
		t.Errorf("Twice = %v, want the one passing, once", res.Twice)
	}
}

// Both ends are asked from the same moment. The server was sent the start of
// the window cut to whole seconds, which is all RFC 3339 in the contract's
// example carries, while the outbox was asked to the millisecond, so a passing
// in between was one "the server has and this agent does not".
func TestBothEndsAreAskedFromTheSameMoment(t *testing.T) {
	var heldID string
	var heldAt time.Time
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		since, err := time.Parse(time.RFC3339, r.URL.Query().Get("since"))
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		ids := []string{} // the contract: received at or after since
		if !heldAt.Before(since) {
			ids = append(ids, heldID)
		}
		json.NewEncoder(w).Encode(map[string]any{"ids": ids})
	}))
	t.Cleanup(srv.Close)

	cfg := testConfig(t, srv.URL)
	st, err := store.Open(cfg.Store.Path)
	if err != nil {
		t.Fatal(err)
	}
	// Early in a second, so that a few hundred milliseconds later is the same
	// second and the cut falls between the passing and the window's start.
	for time.Now().Nanosecond() > 200*int(time.Millisecond) {
		time.Sleep(time.Millisecond)
	}
	rec := protocol.Record{"c": "0000041", "t": "13:11:30.904"}
	if _, err := st.Append(context.Background(), "10KM", protocol.FuncPassing, []protocol.Record{rec}, nil); err != nil {
		t.Fatal(err)
	}
	evs, err := st.Claim(context.Background(), 1)
	if err != nil || len(evs) != 1 {
		t.Fatalf("Claim = %v, %v", evs, err)
	}
	st.Close()
	heldID, heldAt = evs[0].ID, evs[0].Received

	// A window that starts 100ms after the passing.
	time.Sleep(300 * time.Millisecond)
	window := time.Since(heldAt) - 100*time.Millisecond
	res, err := reconcile(context.Background(), cfg, reconcileOptions{Window: window, Timeout: 5 * time.Second})
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if !res.agreed() {
		var out strings.Builder
		report(&out, cfg.AgentID, res)
		t.Errorf("the two ends were asked about different windows:\n%s", out.String())
	}
}

// The agent goes on storing and sending while reconcile runs, and the run
// takes as long as the server takes to answer. The outbox was read first, so a
// passing stored and delivered while the server was being asked was held by
// both sides and reported as one the server has and this agent does not, and
// the command failed. Found by the verifier on 21 Nov 2026. The server is asked
// first now. The handler stands in for the running agent: while reconcile waits
// for the answer, a passing is stored in the same outbox, and the server holds
// it.
func TestAPassingStoredWhileTheServerIsAskedIsNotExtra(t *testing.T) {
	var path string
	var known []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		st, err := store.Open(path)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		defer st.Close()
		rec := protocol.Record{"c": "0000099", "t": "13:12:00.001"}
		if _, err := st.Append(context.Background(), "10KM", protocol.FuncPassing, []protocol.Record{rec}, nil); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		ids := append(append([]string{}, known...), store.EventID("10KM", protocol.FuncPassing, rec))
		json.NewEncoder(w).Encode(map[string]any{"ids": ids})
	}))
	t.Cleanup(srv.Close)

	cfg, ids := outboxWith(t, 3, srv.URL)
	path, known = cfg.Store.Path, ids

	res, err := reconcile(context.Background(), cfg,
		reconcileOptions{Window: time.Hour, IDsURL: srv.URL, Timeout: 5 * time.Second})
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if len(res.Extra) != 0 {
		var out strings.Builder
		report(&out, cfg.AgentID, res)
		t.Errorf("a passing both sides hold was reported as extra:\n%s", out.String())
	}
}

// A timeout of zero is no timeout at all to http.Client, so -timeout 0 waited
// for ever on a server that took the request and never answered. Found by the
// verifier on 21 Nov 2026; the uploader's sender already refused it.
func TestReconcileRefusesNoTimeout(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	}))
	t.Cleanup(srv.Close)
	defer srv.CloseClientConnections()
	cfg, _ := outboxWith(t, 1, srv.URL)

	for _, timeout := range []time.Duration{0, -time.Second} {
		done := make(chan error, 1)
		go func() {
			_, err := reconcile(context.Background(), cfg,
				reconcileOptions{Window: time.Hour, IDsURL: srv.URL, Timeout: timeout})
			done <- err
		}()
		select {
		case err := <-done:
			if err == nil || !strings.Contains(err.Error(), "-timeout") {
				t.Errorf("timeout %s: reconcile = %v, want a refusal naming -timeout", timeout, err)
			}
		case <-time.After(3 * time.Second):
			t.Errorf("timeout %s: reconcile was still waiting after 3s", timeout)
		}
	}
}

// reconcile reads an outbox; it does not make one. store.Open creates what is
// not there, so a store.path that pointed somewhere new compared an empty
// outbox with the server and said either "nothing is missing" or that the
// server held everything "this agent does not".
func TestReconcileRefusesAnOutboxThatIsNotThere(t *testing.T) {
	srv := newIDsServer(t, nil)
	cfg := testConfig(t, srv.URL)

	_, err := reconcile(context.Background(), cfg,
		reconcileOptions{Window: time.Hour, IDsURL: srv.URL, Timeout: 5 * time.Second})
	if err == nil || !strings.Contains(err.Error(), "store.path") {
		t.Errorf("reconcile = %v, want a refusal naming store.path", err)
	}
	if _, statErr := os.Stat(cfg.Store.Path); statErr == nil {
		t.Errorf("reconcile created %s", cfg.Store.Path)
	}
	if srv.gotAuth != "" {
		t.Errorf("the server was asked anyway")
	}
}

// Passings older than store.retention_days have been pruned here, so a window
// reaching further back reports every one the server still holds as extra.
func TestReconcileRefusesAWindowPastTheRetention(t *testing.T) {
	srv := newIDsServer(t, nil)
	cfg, _ := outboxWith(t, 0, srv.URL)

	_, err := reconcile(context.Background(), cfg, reconcileOptions{
		Window: time.Duration(cfg.Store.RetentionDays+1) * 24 * time.Hour, IDsURL: srv.URL, Timeout: 5 * time.Second})
	if err == nil || !strings.Contains(err.Error(), "retention_days") {
		t.Errorf("reconcile = %v, want a refusal naming retention_days", err)
	}
}

// A server that says how many it holds and lists fewer has paged its answer,
// which the contract asks it not to do; the rest would read as missing.
func TestReconcileNoticesAServerThatListsLessThanItCounts(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		json.NewEncoder(w).Encode(map[string]any{"count": 5, "ids": []string{"a", "b", "c"}})
	}))
	t.Cleanup(srv.Close)

	cfg, _ := outboxWith(t, 0, srv.URL)
	_, err := reconcile(context.Background(), cfg,
		reconcileOptions{Window: time.Hour, IDsURL: srv.URL, Timeout: 5 * time.Second})
	if err == nil || !strings.Contains(err.Error(), "5") || !strings.Contains(err.Error(), "3") {
		t.Errorf("reconcile = %v, want an error saying the server counted 5 and listed 3", err)
	}
}

// reconcile -h printed the top-level usage, which names none of its flags.
func TestReconcileHelpListsItsOwnFlags(t *testing.T) {
	code, out, _ := exec(t, "reconcile", "-h")
	if code != 0 {
		t.Errorf("reconcile -h exited %d", code)
	}
	for _, flag := range []string{"-config", "-since", "-ids-url", "-timeout", "-resend", "-force"} {
		if !strings.Contains(out, flag) {
			t.Errorf("reconcile -h does not mention %s:\n%s", flag, out)
		}
	}
}
