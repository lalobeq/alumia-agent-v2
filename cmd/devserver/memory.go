package main

import (
	"maps"
	"sync"
)

// stats are what the board shows, and the duplicate count is the one that
// matters most.
//
// Delivery is at-least-once by design: the agent re-sends after a crash between
// sending and marking, and after any acknowledgement that failed to arrive. If
// the board only listed passings, a duplicate would look like nothing at all —
// the second copy simply would not appear — and the content-derived identity
// that the whole design rests on would go unproven end to end. Counting them is
// what turns "it seems to work" into evidence.
type stats struct {
	Received   int `json:"received"`
	Stored     int `json:"stored"`
	Duplicates int `json:"duplicates"`
	Conflicts  int `json:"conflicts"`
	Rejected   int `json:"rejected"`

	// Faulted counts requests this server was told to ruin on purpose. It is
	// on the board so that a drill cannot be mistaken for a bug, and a bug
	// during a drill cannot be mistaken for the drill.
	Faulted int `json:"faulted"`

	// Not a count, and on the board for the same reason the count is: during a
	// fault drill the question is never "how many were refused" but "refused
	// for what". This is the sentence the agent will also be storing as the
	// quarantine reason, so the board and the outbox agree about why.
	LastRejection string `json:"last_rejection"`
}

// memory is the whole store: a map for identity and a slice for order.
//
// It is deliberately not durable. This is a double, and a durable one would
// invite being trusted. It also keeps the fault drills honest: restarting it is
// not one of the faults the agent is meant to survive, because the agent is not
// a backup — everything it holds has already been marked delivered.
type memory struct {
	mu    sync.Mutex
	byID  map[string]event
	order []string // arrival order, for the board
	stats stats
}

func newMemory() *memory {
	return &memory{byID: make(map[string]event)}
}

// add stores one event and says what it was.
//
// A conflict is the same id carrying different content. Under content-derived
// identity that cannot happen honestly — the id is a digest of the content —
// so it means a hash collision or a bug on the way in, and either is worth
// shouting about. The first copy is kept: it is the one that was believed for
// however long it has been here, and quietly replacing it would make the board
// disagree with itself between refreshes.
func (m *memory) add(e event) (stored, conflict bool) {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.stats.Received++
	if was, seen := m.byID[e.ID]; seen {
		m.stats.Duplicates++
		if !sameEvent(was, e) {
			m.stats.Conflicts++
			return false, true
		}
		return false, false
	}

	m.byID[e.ID] = e
	m.order = append(m.order, e.ID)
	m.stats.Stored++
	return true, false
}

func (m *memory) rejected(n int, reason string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.stats.Rejected += n
	m.stats.LastRejection = reason
}

func (m *memory) faulted() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.stats.Faulted++
}

func (m *memory) snapshot() stats {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.stats
}

// latest returns the last n events, newest first, for the board.
func (m *memory) latest(n int) []event {
	m.mu.Lock()
	defer m.mu.Unlock()

	if n > len(m.order) {
		n = len(m.order)
	}
	out := make([]event, 0, n)
	for i := len(m.order) - 1; i >= len(m.order)-n; i-- {
		out = append(out, m.byID[m.order[i]])
	}
	return out
}

// ids is every identity this server holds, in arrival order.
//
// Not a page of them, and not the last fifty the board shows: reconciliation is
// a set difference, and a set difference over a sample is an opinion. A race is
// a few thousand ids of sixty-four characters — a couple of hundred kilobytes,
// which is nothing to a development tool and everything to being able to say
// "these two sides hold exactly the same events" rather than "the counts
// agree".
func (m *memory) ids() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]string(nil), m.order...)
}

func sameEvent(a, b event) bool {
	return a.Location == b.Location && a.Type == b.Type &&
		a.Received.Equal(b.Received) && maps.Equal(a.Record, b.Record)
}
