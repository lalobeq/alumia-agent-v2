package main

import (
	"crypto/subtle"
	"encoding/json"
	"log/slog"
	"net/http"
	"strings"
	"time"
)

const maxBody = 8 << 20

// ingester accepts what the agent sends.
//
// The contract is devserver's, because it is the agent's: POST a payload,
// answer 2xx if it is safely held. What is deliberately different is how
// forgiving it is, and that difference is the point of this file.
type ingester struct {
	race   *race
	board  *board
	outage *outage
	key    string
	log    *slog.Logger
}

func (in *ingester) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	// The presenter's control, checked before anything else. A server that is
	// "off" must not answer at all — see outage.go for why refusing politely
	// would demonstrate the wrong thing.
	if in.outage.hijack(w) {
		return
	}

	if !in.authorised(r) {
		// 401 and never 400. A wrong credential is about the agent, not about
		// the data: answering 400 would tell the agent its passings are
		// malformed and set it bisecting a batch it should simply retry.
		http.Error(w, "bad or missing bearer token", http.StatusUnauthorized)
		return
	}

	var p payload
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBody))
	if err := dec.Decode(&p); err != nil {
		// The one content rejection this server ever makes, and only because a
		// body that is not JSON cannot be anything else. Everything past this
		// point is accepted.
		http.Error(w, "want a JSON payload: "+err.Error(), http.StatusBadRequest)
		return
	}

	// One reading of the clock for the whole batch. Taking it per event would
	// make two passings that arrived in the same request report different
	// lags, which would be a measurement of this loop rather than of the
	// delivery.
	arrived := time.Now()

	added, skipped := 0, 0
	for _, e := range p.Events {
		c, why := toCrossing(e)
		if why != "" {
			// Skipped, counted, and answered 200 anyway. This is the decision
			// this whole file exists to make.
			//
			// The agent treats 400 as "the data is wrong": it bisects the
			// batch to find the offending event and quarantines it. That is
			// correct behaviour against a real server, and a catastrophe in a
			// demonstration — one field this program did not expect and a
			// runner disappears from the race in front of the client, with the
			// agent doing exactly what it was designed to do.
			//
			// A double should be strict, because being strict is how a double
			// finds bugs. This is not a double. It is a stand-in whose job is
			// to make the agent's behaviour visible, so it accepts everything
			// it is given and shows what it could not use.
			skipped++
			in.log.Debug("skipped an event", "id", e.ID, "why", why)
			continue
		}
		// How long it spent between the agent having it safe and this server
		// being handed it. Both ends are real instants, so this needs no
		// timezone — unlike anything involving the crossing time, which the
		// wire gives without one.
		c.Lag = arrived.Sub(e.Received)

		if name := wireName(e, c.Bib); name != "" {
			in.race.nameFromWire(c.Bib, name)
		}
		if in.race.add(c) {
			added++
		}
	}

	if added > 0 {
		in.board.wake()
	}
	in.log.Info("received", "agent", p.AgentID, "events", len(p.Events),
		"new", added, "skipped", skipped)

	w.WriteHeader(http.StatusOK)
}

func (in *ingester) authorised(r *http.Request) bool {
	const prefix = "Bearer "
	h := r.Header.Get("Authorization")
	if !strings.HasPrefix(h, prefix) {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(h[len(prefix):]), []byte(in.key)) == 1
}

// ids answers the reconciliation question: what does the server hold for this
// agent? Present because the agent can ask it, and a demo in which reconcile
// returns a 404 would be showing a broken tool rather than a working one.
func (in *ingester) ids(w http.ResponseWriter, r *http.Request) {
	if in.outage.hijack(w) {
		return
	}
	if !in.authorised(r) {
		http.Error(w, "bad or missing bearer token", http.StatusUnauthorized)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"ids": in.race.ids()})
}
