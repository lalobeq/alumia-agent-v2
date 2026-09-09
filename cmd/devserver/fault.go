package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"
)

// The ways this server can be told to misbehave.
//
// Each one exists because the agent claims to survive it, and a claim nobody
// has made the machine keep is not evidence. They are named for what the server
// does, not for what the agent should do about it — the whole point is to watch
// which of the two the agent actually picks.
const (
	faultNone = ""
	fault500  = "500"  // the server is having a moment: retried, then requeued
	fault429  = "429"  // rate limited: retried, same as a 5xx
	fault401  = "401"  // a wrong key: nothing quarantined, nothing sent, loud
	fault400  = "400"  // everything refused as bad data: one quarantine per pass
	faultSlow = "slow" // answers, eventually — see below, this is the good one
	faultHang = "hang" // never answers at all
)

// forever is what Remaining holds when a fault has no count.
const forever = -1

// hangCeiling bounds faultHang when no delay_ms is given.
//
// A hang that waits only for the client to give up is a hang that never ends if
// the client does not: the handler blocks, the connection stays open, and both
// leak for the life of the process. Worse, a drill you cannot end from the
// board is one you end by restarting the server — which is the one thing parts
// 6 and 7 must not have to do, because restarting it clears everything it was
// meant to be showing.
const hangCeiling = 30 * time.Second

// fault is the current instruction, and it is in the snapshot so the board can
// show it. A fault nobody can see on screen is a demo that looks like a bug.
type fault struct {
	Mode string `json:"mode"`

	// Remaining requests this applies to, or forever. A counted fault is what
	// makes a drill worth running unattended: "fail the next three" recovers on
	// its own, and nobody has to remember to switch it off before deciding the
	// agent is broken.
	Remaining int `json:"remaining"`

	// Delay for faultSlow.
	Delay int `json:"delay_ms"`
}

func (f fault) active() bool { return f.Mode != faultNone }

type faults struct {
	mu sync.Mutex
	f  fault
}

func (fs *faults) set(f fault) {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	fs.f = f
}

func (fs *faults) get() fault {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	return fs.f
}

// take returns the fault to apply to this request and spends one of its
// remaining uses.
//
// Spending happens here rather than after the response, so a hung request —
// which by definition never finishes — still counts. Otherwise "hang once"
// would hang everything for ever, and the drill could not end.
func (fs *faults) take() fault {
	fs.mu.Lock()
	defer fs.mu.Unlock()

	f := fs.f
	if !f.active() || f.Remaining == forever {
		return f
	}
	if f.Remaining <= 1 {
		fs.f = fault{}
	} else {
		fs.f.Remaining--
	}
	return f
}

// apply carries out the fault, and reports whether the request is finished.
//
// faultHang and a cancelled faultSlow end by dropping the connection rather
// than by returning, for the reason in abort.
//
// faultSlow returns false: the delay happens and then the request is handled
// normally, which is deliberately the most interesting fault here. If the delay
// is longer than the agent's per-attempt timeout, the agent gives up and
// retries something the server has already stored — and the duplicate that
// produces is not a bug in either of them. It is at-least-once delivery
// happening for real, and the reason every event carries a content-derived
// identity. It is the one fault that makes the duplicate counter move.
func (fs *faults) apply(w http.ResponseWriter, r *http.Request, f fault) (done bool) {
	switch f.Mode {
	case fault500:
		http.Error(w, "the server is having a moment", http.StatusInternalServerError)
	case fault429:
		http.Error(w, "slow down", http.StatusTooManyRequests)
	case fault401:
		http.Error(w, "injected: bad or missing bearer token", http.StatusUnauthorized)
	case fault400:
		http.Error(w, "injected: the server refuses this batch", http.StatusBadRequest)
	case faultHang:
		ceiling := time.Duration(f.Delay) * time.Millisecond
		if ceiling <= 0 {
			ceiling = hangCeiling
		}
		t := time.NewTimer(ceiling)
		defer t.Stop()
		select {
		case <-r.Context().Done():
		case <-t.C:
		}
		abort()
	case faultSlow:
		select {
		case <-time.After(time.Duration(f.Delay) * time.Millisecond):
			return false
		case <-r.Context().Done():
			abort()
		}
	default:
		return false
	}
	return true
}

// abort drops the connection without answering.
//
// Returning from the handler instead would be the worst bug this file could
// have. Nothing has been written, so Go would send 200 with an empty body — and
// the agent reads 200 as "the server has these passings" and marks them
// delivered. A fault meant to simulate a request going nowhere would instead
// make the agent throw away a batch the server never stored, and the drill
// would produce a confident, wrong conclusion about the agent rather than about
// the harness.
//
// ErrAbortHandler is the sanctioned way to say so: the connection is closed,
// nothing is written, and no stack trace is logged.
func abort() { panic(http.ErrAbortHandler) }

// faultHandler sets or clears the fault.
//
// It has no credential, like the board, and unlike the board it changes what
// the server does. Loopback is the whole of the boundary, which is what turns
// the guard in main from prudence into the only control there is: this is an
// endpoint for causing an outage on demand, and the day it answers on a real
// interface is the day it becomes a remote-controlled one.
//
// The JSON content type is required rather than assumed, and that is the second
// half of the boundary. A page on any website can make the browser POST to
// 127.0.0.1 without asking; what it cannot do without a preflight this server
// never answers is set Content-Type to application/json. A handler that
// accepted a form post would let any open tab stop a race.
func faultHandler(fs *faults, b *board) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if ct := r.Header.Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
			http.Error(w, "want application/json", http.StatusUnsupportedMediaType)
			return
		}

		var f fault
		dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4<<10))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&f); err != nil {
			http.Error(w, fmt.Sprintf("malformed: %v", err), http.StatusBadRequest)
			return
		}
		if err := f.validate(); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}

		fs.set(f)
		b.publish() // so the banner appears the moment the button is pressed
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(fs.get())
	}
}

// validate refuses a fault that could not be turned off again.
func (f *fault) validate() error {
	switch f.Mode {
	case faultNone:
		*f = fault{}
		return nil
	case fault500, fault429, fault401, fault400, faultHang:
	case faultSlow:
		if f.Delay <= 0 {
			return fmt.Errorf("slow needs a delay_ms")
		}
	default:
		return fmt.Errorf("unknown mode %q", f.Mode)
	}
	if f.Remaining == 0 {
		// Zero is what an omitted field looks like, and a fault that applies to
		// nothing is never what anybody meant. It means "until cleared".
		f.Remaining = forever
	}
	if f.Remaining < forever {
		return fmt.Errorf("remaining %d", f.Remaining)
	}
	return nil
}
