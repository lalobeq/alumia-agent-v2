package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"
)

// readSnapshot reads one "data:" frame off an event stream and decodes it.
func readSnapshot(t *testing.T, r *bufio.Reader) snapshot {
	t.Helper()
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			t.Fatalf("reading the stream: %v", err)
		}
		if !strings.HasPrefix(line, "data: ") {
			continue // a comment, or the blank line between frames
		}
		var s snapshot
		if err := json.Unmarshal([]byte(strings.TrimPrefix(line, "data: ")), &s); err != nil {
			t.Fatalf("decoding a frame: %v", err)
		}
		return s
	}
}

// streamClient has a timeout because a stream that never flushes is
// indistinguishable from a stream with nothing to say. Without one, forgetting
// to flush fails these tests by hanging until the package timeout — ninety
// seconds to be told about a one-line bug.
var streamClient = &http.Client{Timeout: 5 * time.Second}

// openStream connects to /events and returns a reader positioned at the start.
func openStream(t *testing.T, url string) *bufio.Reader {
	t.Helper()
	resp, err := streamClient.Get(url + "/events")
	if err != nil {
		t.Fatalf("opening the stream: %v", err)
	}
	t.Cleanup(func() { resp.Body.Close() })

	if ct := resp.Header.Get("Content-Type"); ct != "text/event-stream" {
		t.Fatalf("content type %q, want text/event-stream", ct)
	}
	return bufio.NewReader(resp.Body)
}

// A page opened during a quiet moment must not sit blank until the next runner
// crosses. It would look broken, and at a race that is indistinguishable from
// being broken.
func TestTheStreamOpensWithTheStateAsItIs(t *testing.T) {
	srv, _ := newServer(t)
	postPayload(t, srv, testKey, payload{AgentID: "venue-42", Events: []event{goodEvent()}})

	got := readSnapshot(t, openStream(t, srv.URL))
	if got.Stats.Stored != 1 {
		t.Errorf("first frame says %d stored, want the 1 already here", got.Stats.Stored)
	}
	if len(got.Events) != 1 {
		t.Errorf("first frame carries %d events, want 1", len(got.Events))
	}
}

// The stream has to be a stream. Without a flush after every frame Go buffers,
// the browser waits, and nothing anywhere reports a problem.
func TestAPassingReachesAnOpenStream(t *testing.T) {
	srv, _ := newServer(t)
	r := openStream(t, srv.URL)
	readSnapshot(t, r) // the opening frame

	postPayload(t, srv, testKey, payload{AgentID: "venue-42", Events: []event{goodEvent()}})

	got := readSnapshot(t, r)
	if got.Stats.Stored != 1 || len(got.Events) != 1 {
		t.Fatalf("the passing did not arrive on the stream: %+v", got.Stats)
	}
	if got.Events[0].Record["c"] != "0000041" {
		t.Errorf("arrived as %+v", got.Events[0])
	}
}

// A refusal is a thing to watch happening, not just a number. The sentence on
// the board is the same one the agent stores as the quarantine reason.
func TestARefusalReachesTheStreamWithItsReason(t *testing.T) {
	srv, _ := newServer(t)
	r := openStream(t, srv.URL)
	readSnapshot(t, r)

	e := goodEvent()
	e.Record = map[string]string{"t": "13:11:30.904"}
	postPayload(t, srv, testKey, payload{AgentID: "venue-42", Events: []event{e}})

	got := readSnapshot(t, r)
	if got.Stats.Rejected != 1 {
		t.Fatalf("rejected %d, want 1", got.Stats.Rejected)
	}
	if !strings.Contains(got.Stats.LastRejection, "chip code") {
		t.Errorf("the board does not say why: %q", got.Stats.LastRejection)
	}
}

// The one that matters. A browser that has stopped reading — a laptop closed
// mid-race — must not be able to slow the agent down, because the goroutine
// that would block is the one receiving passings.
func TestASubscriberThatNeverReadsCannotStallIngestion(t *testing.T) {
	mem := newMemory()
	b := newBoard(mem, &faults{})

	// A subscriber that will never read from its channel.
	stuck := b.subscribe()
	defer b.unsubscribe(stuck)

	done := make(chan struct{})
	go func() {
		defer close(done)
		for range 500 {
			b.publish()
		}
	}()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("publish blocked on a subscriber that stopped reading")
	}

	// And the newest state is what is waiting, not the oldest: snapshots are
	// whole, so the latest one is the only one worth keeping.
	if len(stuck) != 1 {
		t.Fatalf("the stuck subscriber holds %d messages, want 1", len(stuck))
	}
}

// Snapshots rather than deltas is what makes dropping safe. If a subscriber
// misses updates, the next message it reads still describes the whole world.
func TestADroppedUpdateLosesNothing(t *testing.T) {
	mem := newMemory()
	b := newBoard(mem, &faults{})
	ch := b.subscribe()
	defer b.unsubscribe(ch)

	for i := range 5 {
		e := goodEvent()
		e.ID = strings.Repeat(string(rune('a'+i)), idLen)
		mem.add(e)
		b.publish() // four of these are dropped: the channel holds one
	}

	var got snapshot
	if err := json.Unmarshal(<-ch, &got); err != nil {
		t.Fatalf("decoding: %v", err)
	}
	if got.Stats.Stored != 5 || len(got.Events) != 5 {
		t.Errorf("the surviving message describes %d stored / %d events, want 5 and 5",
			got.Stats.Stored, len(got.Events))
	}
}

// A closed tab must not leave a channel that publish writes to for the life of
// the process.
func TestAClosedPageIsForgotten(t *testing.T) {
	srv, _, b := newServerWithBoard(t)

	resp, err := streamClient.Get(srv.URL + "/events")
	if err != nil {
		t.Fatalf("opening the stream: %v", err)
	}
	readSnapshot(t, bufio.NewReader(resp.Body))

	if n := b.subscribers(); n != 1 {
		t.Fatalf("%d subscribers while one page is open, want 1", n)
	}

	resp.Body.Close()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if b.subscribers() == 0 {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("%d subscribers after the page closed, want 0", b.subscribers())
}

// Concurrent pages opening and closing while passings arrive. The race detector
// is the assertion.
func TestTheBoardUnderConcurrentPagesAndPassings(t *testing.T) {
	mem := newMemory()
	b := newBoard(mem, &faults{})

	var wg sync.WaitGroup
	for i := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 50 {
				ch := b.subscribe()
				select {
				case <-ch:
				default:
				}
				b.unsubscribe(ch)
			}
		}()
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := range 50 {
				e := goodEvent()
				e.ID = strings.Repeat("0", idLen-4) + string(rune('a'+i)) + string(rune('a'+j%26)) + "00"
				mem.add(e)
				b.publish()
			}
		}()
	}
	wg.Wait()
}

func TestTheStateEndpointMatchesTheStream(t *testing.T) {
	srv, _ := newServer(t)
	postPayload(t, srv, testKey, payload{AgentID: "venue-42", Events: []event{goodEvent()}})

	resp, err := http.Get(srv.URL + "/api/state")
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	defer resp.Body.Close()

	var viaHTTP snapshot
	if err := json.NewDecoder(resp.Body).Decode(&viaHTTP); err != nil {
		t.Fatalf("decoding: %v", err)
	}
	viaStream := readSnapshot(t, openStream(t, srv.URL))

	a, _ := json.Marshal(viaHTTP)
	bb, _ := json.Marshal(viaStream)
	if string(a) != string(bb) {
		t.Errorf("the two views disagree:\n  /api/state %s\n  /events    %s", a, bb)
	}
}

func TestThePageIsServedAtTheRoot(t *testing.T) {
	srv, _ := newServer(t)
	resp, err := http.Get(srv.URL + "/")
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	defer resp.Body.Close()

	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status %s", resp.Status)
	}
	if !strings.Contains(string(body), "EventSource") {
		t.Errorf("the page does not open a stream")
	}
	// The board must not need a credential. Loopback is the boundary, and a
	// second one to paste ends with somebody turning the first one off.
	if strings.Contains(string(body), testKey) {
		t.Errorf("the page carries the API key")
	}
}

// Reconciliation is a set difference, so the server has to be able to say what
// it holds — all of it, not the fifty the board shows.
func TestEveryIdCanBeListed(t *testing.T) {
	srv, mem := newServer(t)

	want := map[string]bool{}
	for i := range boardEvents + 10 {
		e := goodEvent()
		e.ID = fmt.Sprintf("%064x", i)
		e.Record = map[string]string{"c": fmt.Sprint(i)}
		mem.add(e)
		want[e.ID] = true
	}

	resp, err := http.Get(srv.URL + "/api/ids")
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	defer resp.Body.Close()

	var got struct {
		Count int      `json:"count"`
		IDs   []string `json:"ids"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&got); err != nil {
		t.Fatalf("decoding: %v", err)
	}

	if got.Count != len(want) || len(got.IDs) != len(want) {
		t.Fatalf("listed %d ids, want all %d — the board's window is not the whole set",
			got.Count, len(want))
	}
	for _, id := range got.IDs {
		if !want[id] {
			t.Errorf("unknown id %q", id)
		}
		delete(want, id)
	}
	if len(want) != 0 {
		t.Errorf("%d ids were never listed", len(want))
	}
}
