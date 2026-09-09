package main

import (
	_ "embed"
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"time"
)

// The page is a file rather than a string constant so it is editable as HTML,
// and embedded rather than read from disk so the binary runs from anywhere.
//
//go:embed board.html
var boardHTML []byte

// snapshot is the whole of what the board shows, and sending the whole of it
// every time is the design rather than laziness. See publish.
type snapshot struct {
	Stats  stats   `json:"stats"`
	Events []event `json:"events"`
	Fault  fault   `json:"fault"`
}

// boardEvents is how many passings the board keeps on screen. A race is
// thousands; a page showing thousands is a page nobody reads.
const boardEvents = 50

// heartbeat keeps an idle stream alive.
//
// A race has quiet minutes, and to anything between the browser and this
// process a silent connection is indistinguishable from a dead one — so it gets
// closed, and the board stops updating with nothing on screen to say so. The
// heartbeat carries a snapshot rather than a comment, so it doubles as the
// repair for a client that fell behind and had an update dropped.
const heartbeat = 10 * time.Second

// board serves the page and streams changes to it.
type board struct {
	mem    *memory
	faults *faults

	mu   sync.Mutex
	subs map[chan []byte]struct{}
}

func newBoard(mem *memory, fs *faults) *board {
	return &board{mem: mem, faults: fs, subs: make(map[chan []byte]struct{})}
}

// publish sends the current state to every open page.
//
// It never blocks, and that is the whole point. The caller is the goroutine
// handling an upload from the agent, and a browser tab that has stopped reading
// — a laptop closed halfway through a race — would otherwise stall the write,
// stall the request, and slow down the ingestion this program exists to
// receive. A watcher must not be able to apply backpressure to the thing it is
// watching.
//
// Which makes dropping a correctness question rather than a performance one. If
// the stream carried deltas, a dropped message would leave the board quietly
// and permanently wrong — showing a plausible number that is not the truth for
// the rest of the race. It carries whole snapshots, so a drop costs nothing:
// the next message carries everything. That is also why the buffer is one and
// the newest wins, rather than a queue that delivers stale states in order.
//
// The mechanism that guarantees this never blocks is the discard, not the
// default on the send. Only publish sends, and it holds the mutex while it
// does, so after discarding there is always room and the send completes at
// once. The default is there for the day a second publisher appears — at which
// point it is the only thing between a closed laptop and a stalled race — and
// until then it is unreachable. Said plainly because a comment claiming the
// wrong mechanism is how the right one gets deleted as redundant.
func (b *board) publish() {
	msg, err := json.Marshal(b.snapshot())
	if err != nil {
		return
	}

	b.mu.Lock()
	defer b.mu.Unlock()
	for ch := range b.subs {
		// Discard whatever is waiting; it is older than this, and a snapshot
		// carries the whole world so nothing is lost by skipping it. This is
		// also what makes the send below unable to block.
		select {
		case <-ch:
		default:
		}
		select {
		case ch <- msg:
		default:
		}
	}
}

func (b *board) snapshot() snapshot {
	return snapshot{
		Stats:  b.mem.snapshot(),
		Events: b.mem.latest(boardEvents),
		Fault:  b.faults.get(),
	}
}

func (b *board) subscribe() chan []byte {
	ch := make(chan []byte, 1)
	b.mu.Lock()
	defer b.mu.Unlock()
	b.subs[ch] = struct{}{}
	return ch
}

// unsubscribe must run on every exit from stream, or a closed tab leaves a
// channel that publish writes to for the life of the process.
func (b *board) unsubscribe(ch chan []byte) {
	b.mu.Lock()
	defer b.mu.Unlock()
	delete(b.subs, ch)
}

func (b *board) subscribers() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.subs)
}

func (b *board) page(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Write(boardHTML)
}

// ids answers with every identity this server holds, for reconciliation.
//
// Two counts can agree while both sides hold different events, which is the
// whole reason this endpoint exists rather than a number.
func (b *board) ids(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")

	var since time.Time
	if raw := r.URL.Query().Get("since"); raw != "" {
		t, err := time.Parse(time.RFC3339, raw)
		if err != nil {
			// Refused rather than ignored. A window the server silently
			// widened would have the agent comparing against more than it
			// asked about and reporting discrepancies that are not there.
			http.Error(w, fmt.Sprintf("since %q is not RFC 3339", raw), http.StatusBadRequest)
			return
		}
		since = t
	}

	ids := b.mem.idsFor(r.URL.Query().Get("agent_id"), since)
	json.NewEncoder(w).Encode(map[string]any{"count": len(ids), "ids": ids})
}

// state is the same snapshot the stream sends, for curl and for a test that
// would rather not parse an event stream.
func (b *board) state(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(b.snapshot())
}

// stream is server-sent events: one-directional, plain HTTP, and reconnected by
// the browser on its own when this process goes away. That last part is not a
// detail — parts 6 and 7 are about killing things and watching them come back,
// and a board that reconnects by itself is the instrument for it.
func (b *board) stream(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Connection", "keep-alive")
	// Without this, anything doing content negotiation in front may buffer the
	// stream, and the board goes blank while the server is working perfectly.
	w.Header().Set("X-Accel-Buffering", "no")

	ch := b.subscribe()
	defer b.unsubscribe(ch)

	// The first snapshot goes immediately, or a page opened during a quiet
	// moment shows nothing until the next passing and looks broken.
	if !send(w, flusher, b.mustMarshal()) {
		return
	}

	tick := time.NewTicker(heartbeat)
	defer tick.Stop()

	for {
		select {
		case <-r.Context().Done():
			// The tab was closed, or the client went away. Nothing to clean up
			// but the subscription, which the defer handles.
			return
		case msg := <-ch:
			if !send(w, flusher, msg) {
				return
			}
		case <-tick.C:
			if !send(w, flusher, b.mustMarshal()) {
				return
			}
		}
	}
}

func (b *board) mustMarshal() []byte {
	msg, err := json.Marshal(b.snapshot())
	if err != nil {
		return []byte(`{"stats":{},"events":[]}`)
	}
	return msg
}

// send writes one event and reports whether the connection is still usable.
//
// Flushing after every message is what makes this a stream rather than a file
// that arrives when the race ends. Without it Go buffers, the browser waits,
// and nothing on either side reports a problem.
func send(w http.ResponseWriter, f http.Flusher, msg []byte) bool {
	if _, err := fmt.Fprintf(w, "data: %s\n\n", msg); err != nil {
		return false
	}
	f.Flush()
	return true
}
