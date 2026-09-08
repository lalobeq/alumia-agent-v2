package upload

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/lalobeq/alumia-agent-v2/internal/protocol"
	"github.com/lalobeq/alumia-agent-v2/internal/store"
)

func storedEvent() store.Event {
	return store.Event{
		ID:       "1160247485337afec14c82ca4097d7282e291e00875a8f825f2b47b09800e46c",
		Location: "10KM",
		Function: protocol.FuncPassing,
		Record:   "an=00001111|b=41|c=0000041|ct=UH|d=120606|dv=4|g=0|l=13|n=41|re=0|t=13:11:30.904",
		Received: time.Date(2026, 9, 8, 13, 11, 31, 0, time.UTC),
	}
}

// The JSON here is written out by hand, not captured from the encoder. It is a
// wire contract with a server that does not exist yet, so a value taken from
// the code would only ever agree with the code — and the first person to read
// it would be reading our mistake back to us.
func TestPayloadJSONShape(t *testing.T) {
	p, err := NewPayload("venue-42", []store.Event{storedEvent()})
	if err != nil {
		t.Fatalf("NewPayload: %v", err)
	}

	got, err := json.Marshal(p)
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}

	const want = `{"agent_id":"venue-42","events":[{` +
		`"id":"1160247485337afec14c82ca4097d7282e291e00875a8f825f2b47b09800e46c",` +
		`"location":"10KM",` +
		`"type":"Passing",` +
		`"record":{"an":"00001111","b":"41","c":"0000041","ct":"UH","d":"120606",` +
		`"dv":"4","g":"0","l":"13","n":"41","re":"0","t":"13:11:30.904"},` +
		`"received_at":"2026-09-08T13:11:31Z"}]}`

	if string(got) != want {
		t.Errorf("payload JSON changed:\n got %s\nwant %s", got, want)
	}
}

// The keys the vendor uses go out as the vendor's keys. Renaming "an" would
// mean choosing between "antenna number" and "antenna mask", which depends on
// hardware this agent cannot see, so it would be wrong for somebody.
func TestVendorKeysAreNotRenamed(t *testing.T) {
	p, err := NewPayload("venue-42", []store.Event{storedEvent()})
	if err != nil {
		t.Fatalf("NewPayload: %v", err)
	}

	rec := p.Events[0].Record
	for _, k := range []string{"c", "ct", "t", "d", "l", "dv", "re", "an", "g", "b", "n"} {
		if _, ok := rec[k]; !ok {
			t.Errorf("key %q is missing from the payload", k)
		}
	}
	if len(rec) != 11 {
		t.Errorf("the record has %d keys, want 11 — nothing added, nothing dropped", len(rec))
	}
	if rec["an"] != "00001111" {
		t.Errorf("an = %q, want the mask exactly as it arrived", rec["an"])
	}
}

// The identity is what lets the server tell one runner crossing twice from one
// crossing sent twice. Delivery is at-least-once, so it will have to.
func TestEveryEventCarriesItsIdentity(t *testing.T) {
	events := []store.Event{storedEvent(), storedEvent()}
	events[1].ID = "second"
	events[1].Record = "c=0000042"

	p, err := NewPayload("venue-42", events)
	if err != nil {
		t.Fatalf("NewPayload: %v", err)
	}

	ids := p.IDs()
	if len(ids) != 2 {
		t.Fatalf("IDs returned %d, want 2", len(ids))
	}
	if ids[0] != events[0].ID || ids[1] != "second" {
		t.Errorf("IDs = %v, want them in order and unchanged", ids)
	}
	for i, e := range p.Events {
		if e.ID == "" {
			t.Errorf("event %d went out with no identity", i)
		}
	}
}

func TestReceivedIsUTC(t *testing.T) {
	e := storedEvent()
	e.Received = time.Date(2026, 9, 8, 13, 11, 31, 0,
		time.FixedZone("somewhere", 5*60*60))

	p, err := NewPayload("venue-42", []store.Event{e})
	if err != nil {
		t.Fatalf("NewPayload: %v", err)
	}
	got, err := json.Marshal(p.Events[0].Received)
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	if want := `"2026-09-08T08:11:31Z"`; string(got) != want {
		t.Errorf("received_at = %s, want %s — a zone the server has to guess at is worse "+
			"than one it does not", got, want)
	}
}

// A stored record that will not parse means the outbox is damaged. Sending a
// passing with its fields missing would be worse than sending nothing, and
// quarantining the one item so the rest can go is part 4.
func TestAnUnparseableRecordIsAnError(t *testing.T) {
	e := storedEvent()
	e.Record = "c=1|garbage"

	if _, err := NewPayload("venue-42", []store.Event{e}); err == nil {
		t.Fatal("NewPayload accepted a record that does not parse")
	} else if !strings.Contains(err.Error(), e.ID) {
		t.Errorf("the error does not name the event: %v", err)
	}
}

func TestEmptyPayload(t *testing.T) {
	p, err := NewPayload("venue-42", nil)
	if err != nil {
		t.Fatalf("NewPayload: %v", err)
	}
	if len(p.Events) != 0 || len(p.IDs()) != 0 {
		t.Errorf("an empty payload is not empty: %+v", p)
	}

	got, err := json.Marshal(p)
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	if want := `{"agent_id":"venue-42","events":[]}`; string(got) != want {
		t.Errorf("empty payload = %s, want %s — null would make the server check for it", got, want)
	}
}
