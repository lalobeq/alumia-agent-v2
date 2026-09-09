package main

import (
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
)

// defaultMaxBody caps what one request may be. The agent's batch is
// configurable and a Passing carries up to a hundred records, so this is
// generous — but a server that reads an unbounded body is one malformed request
// away from being killed by the OS, and the agent would read that as a
// transient failure and retry it for ever.
const defaultMaxBody = 8 << 20

type ingester struct {
	mem    *memory
	board  *board
	faults *faults
	key    string
	log    *slog.Logger

	// maxBody is a field rather than a constant so a test can make it small
	// enough to reach, and so the fault drills can shrink it on purpose.
	maxBody int64
}

// ServeHTTP is the whole contract with the agent, and every refusal in it is
// chosen for how the agent will read it.
//
// The agent sorts refusals into two kinds: about the data, in which case it
// bisects the batch and quarantines the one event that caused it, and about the
// agent, in which case it quarantines nothing and stops. So a status here is not
// a description, it is an instruction. 400 says "one of these events is bad,
// go and find it"; 401 and 415 say "you are misconfigured, do not throw
// anything away".
//
// Getting that backwards is not a cosmetic mistake. A server that answered 400
// to a bad credential would tell the agent to quarantine a race one perfectly
// good passing at a time.
// The method is not checked here: the route is registered as "POST
// /v1/passings", so the mux answers 405 to anything else before this runs. A
// check here would be unreachable, and unreachable code that looks live is
// worse than none.
func (in *ingester) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	// The fault is consulted before anything else, including the credential,
	// because it is standing in for a server that never got as far as looking
	// at the request. A 500 that only happened to well-formed authorised
	// requests would be a strange sort of outage.
	//
	// Nothing else in this program consults it. The board, the state endpoint
	// and the stream are all untouched by a fault, and that is the point: a
	// fault that also broke the thing you are watching with would make the
	// recovery invisible, and watching the recovery is the whole gate.
	if f := in.faults.take(); f.active() {
		in.mem.faulted()
		in.board.publish()
		if in.faults.apply(w, r, f) {
			in.log.Warn("injected a fault", "mode", f.Mode)
			return
		}
		in.log.Warn("injected a delay, now handling the request", "mode", f.Mode, "ms", f.Delay)
	}

	if !in.authorised(r) {
		// 401, never 400. The agent must not read a wrong key as bad data.
		http.Error(w, "bad or missing bearer token", http.StatusUnauthorized)
		return
	}
	if ct := r.Header.Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
		http.Error(w, "want application/json", http.StatusUnsupportedMediaType)
		return
	}

	r.Body = http.MaxBytesReader(w, r.Body, in.maxBody)
	dec := json.NewDecoder(r.Body)

	// The strictness that makes this a test rather than a rubber stamp. Without
	// it, renaming a field on the agent produces a payload this server accepts
	// and silently reads as empty — green here, and a real server that breaks.
	dec.DisallowUnknownFields()

	var p payload
	if err := dec.Decode(&p); err != nil {
		var tooBig *http.MaxBytesError
		if errors.As(err, &tooBig) {
			// About the request's size, not its contents — and the agent's
			// answer to it is to halve the batch, which is the right one.
			http.Error(w, "payload too large", http.StatusRequestEntityTooLarge)
			return
		}
		in.reject(w, len(p.Events), fmt.Errorf("malformed JSON: %w", err))
		return
	}
	if err := p.validate(); err != nil {
		in.reject(w, len(p.Events), err)
		return
	}

	var stored, duplicates int
	for _, e := range p.Events {
		e.agent = p.AgentID
		ok, conflict := in.mem.add(e)
		switch {
		case ok:
			stored++
		case conflict:
			duplicates++
			// Loud, because under content-derived identity this cannot happen
			// honestly and means something is badly wrong upstream.
			in.log.Error("same id, different content", "id", e.ID, "location", e.Location)
		default:
			duplicates++
		}
	}

	in.log.Info("accepted a batch", "agent", p.AgentID,
		"events", len(p.Events), "stored", stored, "duplicates", duplicates)
	in.board.publish()

	// A duplicate is a success, and answering anything else here would be the
	// most damaging thing this server could do. The agent re-sends on purpose:
	// at-least-once delivery, plus a crash between sending and marking that no
	// design closes. A unique-key violation surfaced as an error — which is
	// what most frameworks do by default — would come back as a refusal and be
	// treated as poison.
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]int{"stored": stored, "duplicates": duplicates})
}

// reject answers 400: about the events, so the agent will go and find which one.
func (in *ingester) reject(w http.ResponseWriter, n int, err error) {
	in.mem.rejected(n, err.Error())
	in.log.Warn("refused a batch", "events", n, "err", err)
	in.board.publish()
	// The agent quotes a bounded excerpt of this into the quarantine reason, so
	// it is the only explanation whoever finds that row will ever get.
	http.Error(w, err.Error(), http.StatusBadRequest)
}

func (in *ingester) authorised(r *http.Request) bool {
	const prefix = "Bearer "
	h := r.Header.Get("Authorization")
	if !strings.HasPrefix(h, prefix) {
		return false
	}
	// Constant time is theatre on a loopback double and is here anyway, because
	// this file is the shape the real server gets written from.
	return subtle.ConstantTimeCompare([]byte(h[len(prefix):]), []byte(in.key)) == 1
}
