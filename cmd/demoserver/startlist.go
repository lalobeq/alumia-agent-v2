package main

import (
	"encoding/csv"
	"fmt"
	"hash/fnv"
	"io"
	"os"
	"strings"
)

// The start list is the results site's own data, and this file is where that
// claim is made concrete: none of it comes off the wire. The timing system
// reports that transponder 0001011 crossed a mat; that this is bib 52 and bib
// 52 is a person who signed up in March is something only the entry system
// knows.
//
// What is generated here is invented, and says so. It exists so a demonstration
// looks like a race rather than a list of numbers. Give -startlist a CSV of the
// real event and none of it is used.

var firstNames = []string{
	"Anna", "Mikkel", "Sofia", "Johan", "Lena", "Tomás", "Ingrid", "Rafael",
	"Elena", "Kasper", "Nadia", "Oscar", "Maja", "Henrik", "Clara", "Yusuf",
	"Amara", "Lucas", "Freya", "Diego", "Nora", "Patryk", "Zara", "Emil",
	"Camila", "Anders", "Leila", "Viktor", "Hana", "Mateo",
}

var lastNames = []string{
	"Nordli", "Berg", "Solberg", "Haugen", "Lindqvist", "Moreno", "Kowalski",
	"Okafor", "Ferreira", "Dahl", "Rossi", "Novak", "Andersen", "Silva",
	"Bakker", "Ivanova", "Costa", "Werner", "Lund", "Marchetti", "Halloran",
	"Petrov", "Sandberg", "Dubois", "Reyes", "Olsen", "Vargas", "Krause",
}

var categories = []string{"M20", "M35", "M45", "M55", "F20", "F35", "F45", "F55"}

// generated invents an entrant for a bib, the same way every time.
//
// Deterministic on purpose: a rehearsal and the performance must show the same
// names, or the presenter is reading a page they have never seen. Hashing the
// bib rather than using a counter means it works for any bib that turns up,
// including ones no start list anticipated.
func generated(bib string) entrant {
	h := fnv.New64a()
	_, _ = h.Write([]byte(bib))
	n := h.Sum64()

	first := firstNames[n%uint64(len(firstNames))]
	last := lastNames[(n/31)%uint64(len(lastNames))]
	cat := categories[(n/997)%uint64(len(categories))]

	return entrant{
		Bib:      bib,
		Name:     fmt.Sprintf("%c. %s", []rune(first)[0], last),
		Category: cat,
	}
}

// startList is what the page starts with: every bib a demonstration is likely
// to use, invented.
//
// The range is wide rather than exact because the feed's bibs are its own
// business — fakefeed starts at 41 — and a bib with no entry still renders,
// through the fallback in standings. This only decides which ones get a name
// before they are first seen.
func startList() map[string]entrant {
	out := make(map[string]entrant, 4000)
	for i := 1; i <= 4000; i++ {
		bib := fmt.Sprintf("%d", i)
		out[bib] = generated(bib)
	}
	return out
}

// loadStartList reads a real one: bib,name,category — with or without a header.
//
// Two columns are enough; the third is optional. Deliberately forgiving about
// the header, because the file will come from a spreadsheet somebody exported
// five minutes before the demonstration.
func loadStartList(path string) (map[string]entrant, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	rd := csv.NewReader(f)
	rd.FieldsPerRecord = -1
	rd.TrimLeadingSpace = true

	out := map[string]entrant{}
	for line := 1; ; line++ {
		rec, err := rd.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("%s:%d: %w", path, line, err)
		}
		if len(rec) < 2 {
			return nil, fmt.Errorf("%s:%d: want at least bib,name", path, line)
		}
		bib := strings.TrimSpace(rec[0])
		// A header row names its own columns. Skipping by content rather than
		// by position, because "line 1 is a header" is wrong exactly as often
		// as it is right.
		if line == 1 && strings.EqualFold(bib, "bib") {
			continue
		}
		if bib == "" {
			continue
		}
		e := entrant{Bib: bib, Name: strings.TrimSpace(rec[1])}
		if len(rec) > 2 {
			e.Category = strings.TrimSpace(rec[2])
		}
		out[bib] = e
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("%s has no entrants", path)
	}
	return out, nil
}
