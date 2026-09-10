package main

import (
	"strings"
	"time"
)

// The request types, written out here rather than imported from
// internal/upload — the same reasoning devserver's page gives, and it still
// holds: a reader that shares the sender's struct agrees with it by
// construction and would not notice a rename on both sides at once.
type payload struct {
	AgentID string  `json:"agent_id"`
	Events  []event `json:"events"`
}

type event struct {
	ID       string            `json:"id"`
	Location string            `json:"location"`
	Type     string            `json:"type"`
	Record   map[string]string `json:"record"`
	Received time.Time         `json:"received_at"`
}

// The vendor's key names, as they arrive. Left unrenamed by the agent on
// purpose — expanding them would mean deciding here what each one means, and
// "an" cannot be decided: an antenna number on one generation of hardware and
// an antenna mask on another.
const (
	keyTime = "t" // time of day, no date and no zone
	keyChip = "c" // the transponder
	keyBib  = "b" // the bib number, when the exporter is configured to send it
	keyName = "n" // whatever T&S was told the name is; often the bib again
)

const typePassing = "Passing"

// toCrossing turns one event into something the model can use, or says why not.
//
// The reason is returned rather than an error, and the difference is the whole
// design of this program's ingestion. See ingest.go: nothing here may ever
// become a rejection on the wire.
func toCrossing(e event) (crossing, string) {
	if e.Type != typePassing {
		// Markers are course events, not runners. Acknowledged and ignored.
		return crossing{}, "not a passing"
	}
	at, err := parseTimeOfDay(e.Record[keyTime])
	if err != nil {
		return crossing{}, "unreadable time: " + err.Error()
	}

	// Bib first, chip as the fallback. A results site keys on bibs because that
	// is what a person can read off a vest, but an exporter can be configured
	// not to send one — and a runner who appears as their transponder is much
	// better than a runner who does not appear.
	bib := strings.TrimSpace(e.Record[keyBib])
	if bib == "" {
		bib = strings.TrimSpace(e.Record[keyChip])
	}
	if bib == "" {
		return crossing{}, "no bib and no chip"
	}

	return crossing{
		ID:        e.ID,
		Bib:       bib,
		Chip:      e.Record[keyChip],
		Location:  e.Location,
		TimeOfDay: at,
		Received:  e.Received,
	}, ""
}

// wireName is the name the exporter sent, when it sent one worth using.
//
// Timing & Scoring commonly fills "n" with the bib number, which on a results
// page reads as "52 — 52". A name that is just the bib again is no name.
func wireName(e event, bib string) string {
	n := strings.TrimSpace(e.Record[keyName])
	if n == "" || n == bib {
		return ""
	}
	return n
}
