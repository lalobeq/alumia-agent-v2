package main

import (
	"fmt"
	"strings"
	"time"
)

// The request types are written out here rather than imported from
// internal/upload, and that is the whole point of this program.
//
// Nothing stops the import — it is the same module. But a double that shares
// the sender's struct agrees with it by construction: rename a field on both
// sides at once and every test still passes, while the real server, which does
// not share the struct, breaks. The JSON contract is currently pinned by one
// hand-written expected value in the agent's own tests, and this is its first
// independent reader. It is only a reader if it was written from the contract.
//
// The tests may import internal/upload — driving the real sender against this
// server is the only place the two halves meet. The server itself may not.
type payload struct {
	AgentID string  `json:"agent_id"`
	Events  []event `json:"events"`
}

type event struct {
	ID string `json:"id"`

	// agent is not on the wire: it comes from the payload that carried this
	// event, and is kept so the server can answer "what do you hold for this
	// venue" without a second lookup. Reconciliation needs it — an endpoint
	// that answered with every agent's events would tell one venue that it is
	// missing another's.
	agent    string
	Location string            `json:"location"`
	Type     string            `json:"type"`
	Record   map[string]string `json:"record"`
	Received time.Time         `json:"received_at"`
}

// The two functions the agent forwards. Anything else is a bug on the way in,
// not something to store and puzzle over later.
const (
	typePassing = "Passing"
	typeMarker  = "Marker"
)

// idLen is the width of a lowercase hex SHA-256, which is what the agent's
// EventID produces.
//
// Checking it looks like pedantry and is not. The identity algorithm is a
// compatibility contract, not an implementation detail: change it and every
// row already stored carries an identity the new code will never produce. A
// server that accepts any string as an id would take a silent switch to a
// different hash without a word, and the first symptom would be every passing
// in the race arriving twice.
const idLen = 64

// validate is deliberately stricter than the real server will be.
//
// A double that says 200 to everything is a green light that means nothing: the
// bearer token goes unchecked so an auth bug ships, dedupe is never exercised
// so content-derived identity is never proven end to end, and a renamed field
// is swallowed in silence. Everything this rejects is something the agent
// should never send, so rejecting it is how the agent finds out it did.
func (p payload) validate() error {
	if p.AgentID == "" {
		return fmt.Errorf("no agent_id")
	}
	if len(p.Events) == 0 {
		return fmt.Errorf("no events")
	}
	for i, e := range p.Events {
		if err := e.validate(); err != nil {
			return fmt.Errorf("events[%d]: %w", i, err)
		}
	}
	return nil
}

func (e event) validate() error {
	if len(e.ID) != idLen || !isLowerHex(e.ID) {
		return fmt.Errorf("id %q is not a %d-character lowercase hex digest", e.ID, idLen)
	}
	if e.Location == "" {
		return fmt.Errorf("no location")
	}
	if e.Type != typePassing && e.Type != typeMarker {
		return fmt.Errorf("type %q is neither %s nor %s", e.Type, typePassing, typeMarker)
	}
	if len(e.Record) == 0 {
		return fmt.Errorf("empty record")
	}
	if e.Received.IsZero() {
		return fmt.Errorf("no received_at")
	}
	// A passing is a chip crossing a mat. Without the chip code there is
	// nothing to attribute it to, and this is the one content rule here that
	// is about the sport rather than the wire — which makes it the natural
	// source of a genuinely poisoned event for the fault drills, no toggle
	// required.
	if e.Type == typePassing && e.Record["c"] == "" {
		return fmt.Errorf("a Passing with no chip code (c)")
	}
	return nil
}

func isLowerHex(s string) bool {
	return strings.IndexFunc(s, func(r rune) bool {
		return !(r >= '0' && r <= '9' || r >= 'a' && r <= 'f')
	}) < 0
}
