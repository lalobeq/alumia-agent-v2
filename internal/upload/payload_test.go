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
	p, bad := NewPayload("venue-42", []store.Event{storedEvent()})
	if len(bad) != 0 {
		t.Fatalf("NewPayload rejected %d good events: %+v", len(bad), bad)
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
		`"received_at":"2026-09-08T13:11:31.000Z"}]}`

	if string(got) != want {
		t.Errorf("payload JSON changed:\n got %s\nwant %s", got, want)
	}
}

// The keys the vendor uses go out as the vendor's keys. Renaming "an" would
// mean choosing between "antenna number" and "antenna mask", which depends on
// hardware this agent cannot see, so it would be wrong for somebody.
func TestVendorKeysAreNotRenamed(t *testing.T) {
	p, bad := NewPayload("venue-42", []store.Event{storedEvent()})
	if len(bad) != 0 {
		t.Fatalf("NewPayload rejected %d good events: %+v", len(bad), bad)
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

	p, bad := NewPayload("venue-42", events)
	if len(bad) != 0 {
		t.Fatalf("NewPayload rejected %d good events: %+v", len(bad), bad)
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

	p, bad := NewPayload("venue-42", []store.Event{e})
	if len(bad) != 0 {
		t.Fatalf("NewPayload rejected %d good events: %+v", len(bad), bad)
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
// passing with its fields missing would be worse than sending nothing, so it
// comes back as bad — and, crucially, on its own. Everything either side of it
// is still in the payload.
func TestAnUnparseableRecordIsSeparatedOut(t *testing.T) {
	good1, poison, good2 := storedEvent(), storedEvent(), storedEvent()
	good1.ID, poison.ID, good2.ID = "id-1", "id-2", "id-3"
	poison.Record = "c=1|garbage"

	p, bad := NewPayload("venue-42", []store.Event{good1, poison, good2})

	if len(bad) != 1 {
		t.Fatalf("separated out %d events, want 1: %+v", len(bad), bad)
	}
	if bad[0].ID != poison.ID {
		t.Errorf("separated out %q, want the poison event %q", bad[0].ID, poison.ID)
	}
	if bad[0].Reason == "" {
		t.Errorf("no reason recorded for %s", bad[0].ID)
	}

	// The whole point: one bad record does not take the batch with it.
	if got := p.IDs(); len(got) != 2 || got[0] != good1.ID || got[1] != good2.ID {
		t.Errorf("payload carries %v, want both good events and neither of them dropped", got)
	}
}

func TestEmptyPayload(t *testing.T) {
	p, bad := NewPayload("venue-42", nil)
	if len(bad) != 0 {
		t.Fatalf("NewPayload rejected %d good events: %+v", len(bad), bad)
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

// The contract says received_at is in UTC with milliseconds, and its example
// ends .378Z. Go's own encoding drops trailing zeros, so a time on a whole
// second went out as …52Z and one on a tenth as …52.3Z: about one passing in a
// thousand had no fraction at all, and a server parsing the documented shape
// strictly would refuse it, after which the agent quarantines it. So three
// digits, always, and UTC whatever zone the time was held in.
func TestReceivedAtAlwaysHasThreeDigitsOfMilliseconds(t *testing.T) {
	east := time.FixedZone("UTC+2", 2*60*60)
	for _, tc := range []struct {
		at   time.Time
		want string
	}{
		{time.Date(2026, 9, 25, 19, 42, 52, 0, time.UTC), "2026-09-25T19:42:52.000Z"},
		{time.Date(2026, 9, 25, 19, 42, 52, 300e6, time.UTC), "2026-09-25T19:42:52.300Z"},
		{time.Date(2026, 9, 25, 19, 42, 52, 320e6, time.UTC), "2026-09-25T19:42:52.320Z"},
		{time.Date(2026, 9, 25, 19, 42, 52, 378e6, time.UTC), "2026-09-25T19:42:52.378Z"},
		{time.Date(2026, 9, 25, 21, 42, 52, 378e6, east), "2026-09-25T19:42:52.378Z"},
	} {
		e := storedEvent()
		e.Received = tc.at
		p, _ := NewPayload("venue-42", []store.Event{e})
		got, err := json.Marshal(p)
		if err != nil {
			t.Fatalf("Marshal: %v", err)
		}
		if want := `"received_at":"` + tc.want + `"`; !strings.Contains(string(got), want) {
			t.Errorf("%v went out as %s, want %s", tc.at, got[strings.Index(string(got), `"received_at"`):], want)
		}
	}

	// An Event built directly, not through NewPayload, which converts to UTC
	// on its way: the encoding must not depend on that.
	got, err := json.Marshal(Event{Received: time.Date(2026, 9, 25, 21, 42, 52, 0, east)})
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	if !strings.Contains(string(got), `"received_at":"2026-09-25T19:42:52.000Z"`) {
		t.Errorf("an event held in UTC+2 went out as %s", got)
	}
}
