// Package upload sends stored passings to the web server. Everything it sends
// comes from the outbox and nowhere else.
package upload

import (
	"encoding/json"
	"time"

	"github.com/lalobeq/alumia-agent-v2/internal/protocol"
	"github.com/lalobeq/alumia-agent-v2/internal/store"
)

// Payload is one batch on its way to the server.
//
// There is no race identity in here, deliberately. The server knows which event
// is live; the relay is a dumb pipe. The alternative — a race_id in the config —
// fails silently and unrecoverably: Sunday's passings land in Saturday's results
// and nothing says so, because a passing tagged with the wrong race looks
// exactly like a passing tagged with the right one. A server that has no live
// event set still receives everything, timestamped, and can attribute it
// afterwards.
type Payload struct {
	AgentID string  `json:"agent_id"`
	Events  []Event `json:"events"`
}

// Event is one passing or marker.
type Event struct {
	// ID is the content-derived identity from the outbox, and it is what makes
	// at-least-once delivery safe on the far end. The server will see the same
	// event twice — a retry, a reconnect, an acknowledgement that failed to
	// send — and without this it could not tell one runner crossing twice from
	// one crossing sent twice. Nothing else in the payload distinguishes them.
	ID string `json:"id"`

	// Location as it came off the wire, which is where the mat was.
	Location string `json:"location"`

	// Passing or Marker.
	Type string `json:"type"`

	// The record's own key/value pairs, with the vendor's key names left as
	// they are. Expanding them would mean deciding here what each one means,
	// and at least one cannot be decided: "an" is an antenna number on
	// Championship hardware and an antenna mask on BibTag. Renaming it would
	// be wrong for one of them. The keys are documented on the V2 reference
	// page; the server reads that.
	//
	// The passing's own time arrives here as the vendor sends it: "t" is a
	// time of day with no date and no zone, and "d" is a date with a two-digit
	// year. Combining them into a real instant needs a timezone this agent does
	// not know and a century it cannot guess, so it does not try.
	Record map[string]string `json:"record"`

	// When the agent took responsibility for it. Not when it happened. On the
	// wire as receivedAtLayout; see MarshalJSON.
	Received time.Time `json:"received_at"`
}

// receivedAtLayout is RFC 3339 in UTC with exactly three digits of fraction,
// which is what the server contract promises and shows: 2026-09-25T19:42:52.378Z.
//
// time.Time's own JSON encoding drops trailing zeros, so a time on a whole
// second went out as …52Z and one on a tenth as …52.3Z. About one passing in a
// thousand had no fraction at all, and a server that parses the documented
// shape strictly answers 400, after which the agent quarantines a perfectly
// good passing. The outbox holds milliseconds, so three digits lose nothing.
const receivedAtLayout = "2006-01-02T15:04:05.000Z07:00"

// MarshalJSON writes the event with received_at in receivedAtLayout and the
// other fields as their tags say.
//
// plain is Event without this method, so encoding it does not come back here;
// the outer received_at is shallower than plain's, and encoding/json lets the
// shallower one win, so it replaces the field rather than repeating it.
func (e Event) MarshalJSON() ([]byte, error) {
	type plain Event
	return json.Marshal(struct {
		plain
		Received string `json:"received_at"`
	}{plain(e), e.Received.UTC().Format(receivedAtLayout)})
}

// Bad is a stored event that cannot be turned into anything sendable, and why.
type Bad struct {
	ID     string
	Reason string
}

// NewPayload turns stored events into one batch, and separates out the ones it
// cannot.
//
// It returns no error, which is the point. A record that will not parse is not
// an exceptional condition to be propagated upward — it is a fact about one row
// that the caller has to act on, and every other row in the batch is fine. The
// previous shape returned an error for the whole batch, which meant one corrupt
// row stopped every passing behind it for ever: the next drain claimed the same
// rows in the same order and failed identically, and nothing ever left the
// machine again.
//
// What it does not do is drop them. Deciding is the caller's, because the only
// safe thing to do with a bad event is quarantine it, and this function has no
// store to quarantine it in.
func NewPayload(agentID string, events []store.Event) (Payload, []Bad) {
	p := Payload{AgentID: agentID, Events: make([]Event, 0, len(events))}
	var bad []Bad

	for _, e := range events {
		r, err := protocol.ParseRecord(e.Record)
		if err != nil {
			bad = append(bad, Bad{ID: e.ID, Reason: err.Error()})
			continue
		}
		p.Events = append(p.Events, Event{
			ID:       e.ID,
			Location: e.Location,
			Type:     e.Function,
			Record:   r,
			Received: e.Received.UTC(),
		})
	}
	return p, bad
}

// IDs are the identities in this payload, in order, for marking them delivered
// once the server has them.
func (p Payload) IDs() []string {
	ids := make([]string, len(p.Events))
	for i, e := range p.Events {
		ids[i] = e.ID
	}
	return ids
}
