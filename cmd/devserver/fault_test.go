package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lalobeq/alumia-agent-v2/internal/protocol"
	"github.com/lalobeq/alumia-agent-v2/internal/store"
	"github.com/lalobeq/alumia-agent-v2/internal/upload"
)

func setFault(t *testing.T, srv *httptest.Server, body string) *http.Response {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, srv.URL+"/api/fault", strings.NewReader(body))
	if err != nil {
		t.Fatalf("building: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := srv.Client().Do(req)
	if err != nil {
		t.Fatalf("setting the fault: %v", err)
	}
	t.Cleanup(func() { resp.Body.Close() })
	return resp
}

func TestAFaultAppliesToTheRequestsItSaysAndThenStops(t *testing.T) {
	srv, mem := newServer(t)
	if got := setFault(t, srv, `{"mode":"500","remaining":2}`).StatusCode; got != http.StatusOK {
		t.Fatalf("setting the fault: %d", got)
	}

	p := payload{AgentID: "venue-42", Events: []event{goodEvent()}}
	want := []int{http.StatusInternalServerError, http.StatusInternalServerError, http.StatusOK}
	for i, w := range want {
		if got := postPayload(t, srv, testKey, p).StatusCode; got != w {
			t.Errorf("request %d answered %d, want %d", i+1, got, w)
		}
	}

	got := mem.snapshot()
	if got.Faulted != 2 {
		t.Errorf("faulted %d, want 2", got.Faulted)
	}
	if got.Stored != 1 {
		t.Errorf("stored %d, want the 1 that got through after the fault expired", got.Stored)
	}
}

// A counted fault recovers on its own. An uncounted one does not, and both are
// wanted: "fail three times" is a drill you can walk away from, and "be down
// until I say" is a drill you steer.
func TestAnUncountedFaultLastsUntilCleared(t *testing.T) {
	srv, _ := newServer(t)
	setFault(t, srv, `{"mode":"401"}`)

	p := payload{AgentID: "venue-42", Events: []event{goodEvent()}}
	for range 4 {
		if got := postPayload(t, srv, testKey, p).StatusCode; got != http.StatusUnauthorized {
			t.Fatalf("answered %d, want 401 while the fault stands", got)
		}
	}

	setFault(t, srv, `{"mode":""}`)
	if got := postPayload(t, srv, testKey, p).StatusCode; got != http.StatusOK {
		t.Errorf("answered %d after clearing, want 200", got)
	}
}

// The fault stands in for a server that never got as far as looking at the
// request, so it is consulted before the credential. A 500 that only happened
// to well-formed authorised requests would be a strange sort of outage.
func TestAFaultAppliesEvenToARequestThatWouldHaveFailedAnyway(t *testing.T) {
	srv, _ := newServer(t)
	setFault(t, srv, `{"mode":"500","remaining":1}`)

	got := post(t, srv, "sk-wrong", "application/json", `{"agent_id":"v","events":[]}`)
	if got.StatusCode != http.StatusInternalServerError {
		t.Errorf("answered %d, want the injected 500 rather than the real 401", got.StatusCode)
	}
}

// The one that matters most. Breaking the ingest endpoint must not break the
// thing you are watching it with, or the recovery is invisible — and watching
// the recovery is the whole point of the exercise.
func TestAFaultDoesNotTouchTheBoard(t *testing.T) {
	srv, _ := newServer(t)
	setFault(t, srv, `{"mode":"hang","delay_ms":200}`)

	// A stream still opens, and still carries the state.
	r := openStream(t, srv.URL)
	got := readSnapshot(t, r)
	if got.Fault.Mode != faultHang {
		t.Errorf("the board does not show the fault: %+v", got.Fault)
	}

	// And so do the page and the state endpoint, while ingest is a black hole.
	for _, path := range []string{"/", "/api/state"} {
		resp, err := streamClient.Get(srv.URL + path)
		if err != nil {
			t.Fatalf("GET %s while ingest hangs: %v", path, err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Errorf("GET %s answered %s", path, resp.Status)
		}
	}
}

// A fault nobody can see on screen is a demo that looks like a bug.
func TestSettingAFaultReachesAnOpenBoardAtOnce(t *testing.T) {
	srv, _ := newServer(t)
	r := openStream(t, srv.URL)
	readSnapshot(t, r) // the opening frame

	setFault(t, srv, `{"mode":"400","remaining":5}`)

	got := readSnapshot(t, r)
	if got.Fault.Mode != fault400 || got.Fault.Remaining != 5 {
		t.Errorf("the board shows %+v, want 400 with 5 remaining", got.Fault)
	}
}

// "Hang once" must hang once. Spending the count before the request finishes is
// what makes that true — a hung request never reaches an after-the-fact
// decrement, so the drill would never end.
func TestHangSpendsItsCountEvenThoughItNeverAnswers(t *testing.T) {
	srv, _ := newServer(t)
	setFault(t, srv, `{"mode":"hang","remaining":1,"delay_ms":500}`)

	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, srv.URL+ingestPath,
		strings.NewReader(`{"agent_id":"v","events":[]}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+testKey)
	if _, err := srv.Client().Do(req); err == nil {
		t.Fatal("the hang fault answered")
	}

	// The next request is served normally.
	if got := postPayload(t, srv, testKey,
		payload{AgentID: "venue-42", Events: []event{goodEvent()}}).StatusCode; got != http.StatusOK {
		t.Errorf("the request after a spent hang answered %d, want 200", got)
	}
}

// The assertion this whole fault turns on. When the ceiling ends a hang, the
// handler must drop the connection rather than return — returning writes an
// empty 200, the agent reads 200 as "the server has these passings" and marks
// them delivered, and a harness meant to simulate a request going nowhere would
// instead make the agent discard a batch the server never stored. The drill
// would then produce a confident, wrong conclusion about the agent.
func TestAHangIsNeverMistakenForASuccess(t *testing.T) {
	srv, mem := newServer(t)
	setFault(t, srv, `{"mode":"hang","remaining":1,"delay_ms":150}`)

	// A client that waits it out, rather than one that gives up first.
	resp, err := srv.Client().Do(mustRequest(t, srv,
		`{"agent_id":"venue-42","events":[]}`))
	if err == nil {
		defer resp.Body.Close()
		t.Fatalf("the hang answered %s; a dropped request must not look delivered", resp.Status)
	}

	if got := mem.snapshot(); got.Stored != 0 {
		t.Errorf("stored %d events from a request that was never handled", got.Stored)
	}
}

func mustRequest(t *testing.T, srv *httptest.Server, body string) *http.Request {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, srv.URL+ingestPath, strings.NewReader(body))
	if err != nil {
		t.Fatalf("building: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+testKey)
	return req
}

func TestTheFaultEndpointRefusesNonsense(t *testing.T) {
	srv, _ := newServer(t)
	cases := []struct {
		name, body string
		want       int
	}{
		{"unknown mode", `{"mode":"explode"}`, http.StatusBadRequest},
		{"slow with no delay", `{"mode":"slow"}`, http.StatusBadRequest},
		{"negative remaining", `{"mode":"500","remaining":-9}`, http.StatusBadRequest},
		{"unknown field", `{"mode":"500","forever":true}`, http.StatusBadRequest},
		{"not json", `{`, http.StatusBadRequest},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := setFault(t, srv, c.body).StatusCode; got != c.want {
				t.Errorf("answered %d, want %d", got, c.want)
			}
		})
	}
}

// A page on any other site can make a browser POST to 127.0.0.1 without asking
// permission. What it cannot do without a preflight this server never answers
// is set the content type to application/json — so requiring it is what stops
// an open tab stopping a race.
func TestTheFaultEndpointNeedsAJSONContentType(t *testing.T) {
	srv, _ := newServer(t)
	req, _ := http.NewRequest(http.MethodPost, srv.URL+"/api/fault",
		strings.NewReader(`{"mode":"401"}`))
	req.Header.Set("Content-Type", "text/plain")
	got, err := srv.Client().Do(req)
	if err != nil {
		t.Fatalf("posting: %v", err)
	}
	defer got.Body.Close()
	if got.StatusCode != http.StatusUnsupportedMediaType {
		t.Errorf("answered %s, want 415", got.Status)
	}
}

// Zero is what an omitted field looks like, and a fault applying to nothing is
// never what anybody meant.
func TestAnOmittedCountMeansUntilCleared(t *testing.T) {
	srv, _ := newServer(t)
	resp := setFault(t, srv, `{"mode":"500"}`)
	var f fault
	json.NewDecoder(resp.Body).Decode(&f)
	if f.Remaining != forever {
		t.Errorf("remaining %d, want %d (until cleared)", f.Remaining, forever)
	}
}

func TestFaultsAreSafeUnderConcurrentRequests(t *testing.T) {
	fs := &faults{}
	fs.set(fault{Mode: fault500, Remaining: 50})

	var wg sync.WaitGroup
	var mu sync.Mutex
	taken := 0
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 50 {
				if fs.take().active() {
					mu.Lock()
					taken++
					mu.Unlock()
				}
			}
		}()
	}
	wg.Wait()
	if taken != 50 {
		t.Errorf("the fault applied to %d requests, want exactly 50", taken)
	}
}

// The whole reason the slow fault exists. The server stores the batch and the
// agent never hears so, so it sends it again — and the duplicate that produces
// is not a bug in either of them. It is at-least-once delivery happening for
// real, and the thing content-derived identity was built for.
func TestASlowServerProducesARealDuplicateThatTheServerAbsorbs(t *testing.T) {
	srv, mem := newServer(t)

	st, err := store.Open(t.TempDir() + "/outbox.db")
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer st.Close()
	rec := protocol.Record{"c": "0000041", "t": "13:11:30.904"}
	if _, err := st.Append(context.Background(), "10KM", protocol.FuncPassing, []protocol.Record{rec}, nil); err != nil {
		t.Fatalf("Append: %v", err)
	}

	// Answer 300ms late, once, against an agent that gives up after 100ms.
	setFault(t, srv, `{"mode":"slow","remaining":1,"delay_ms":300}`)

	send, err := upload.NewHTTPSender(upload.HTTPConfig{
		Endpoint: srv.URL + ingestPath,
		APIKey:   testKey,
		Timeout:  100 * time.Millisecond,
		Attempts: 3,
		RetryMin: 5 * time.Millisecond,
		RetryMax: 20 * time.Millisecond,
	}, quietLog())
	if err != nil {
		t.Fatalf("NewHTTPSender: %v", err)
	}

	u := mustUploader(t, st, send, "venue-42", 10, 20*time.Millisecond, time.Millisecond, 10*time.Millisecond, quietLog())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go u.Run(ctx, upload.NewWake())

	deadline := time.Now().Add(settle)
	for time.Now().Before(deadline) {
		if s := mem.snapshot(); s.Stored == 1 && s.Duplicates >= 1 {
			// Stored once despite arriving twice, and nothing was lost.
			n, err := st.Pending(context.Background())
			if err != nil {
				t.Fatalf("Pending: %v", err)
			}
			if n != 0 {
				t.Errorf("%d events still queued", n)
			}
			if q, _ := st.Quarantined(context.Background()); q != 0 {
				t.Errorf("quarantined %d over a slow server", q)
			}
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("no duplicate appeared: %+v", mem.snapshot())
}
