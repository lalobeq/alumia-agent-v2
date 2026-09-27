package main

import (
	"fmt"
	"strings"
)

// The wire format is written out here by hand rather than taken from
// internal/protocol, and there are two reasons — one of principle and one that
// settles it on its own.
//
// The principle is the same as devserver's: a double that encodes with the same
// package the agent decodes with agrees by construction. A mistake in the codec
// would be invisible from both ends, and the vendor's own examples in
// protocol/testdata are the only thing that would catch it.
//
// The one that settles it: the faults here have to put bytes on the wire that
// are not valid V2 at all. An encoder that refuses to produce them — which is
// exactly what internal/protocol's does, and correctly — cannot be used to test
// what happens when a peer sends them.
//
//	SourceName@Function[@Data]@$
//
// Nothing escapes anything. A value carrying @ or | or $ changes the meaning of
// the message, which is why the agent checks its own output for all three, and
// why this file can produce a broken message simply by putting one in.
//
// Every message this feed sends ends terminator + lineEnd, because that is what
// the real Timing & Scoring sent on 25 Sep 2026: "\r\n" after every "@$", which
// the manual never shows. The first version of this feed followed the manual,
// and so the agent met the line end for the first time at a client demo. A
// stand-in kinder than the thing it stands in for hides exactly the bugs it is
// there to find.
//
// lineEnd belongs to what this feed sends and to nothing it reads: the agent's
// replies carry no line end, and newScanner still cuts them on the terminator
// alone.
const (
	fieldSep   = "@"
	pairSep    = "|"
	kvSep      = "="
	terminator = "@$"
	lineEnd    = "\r\n"
)

// pong opens the conversation. Timing & Scoring is the client here: it dials
// the agent, and the agent answers with the version.
func pong(source string) string {
	return source + fieldSep + "Pong" + terminator + lineEnd
}

// ping is the keepalive. Timing & Scoring sends one when it has nothing else to
// say, and the agent answers AckPing.
//
// Without it a real exporter would be disconnected before the race started: it
// connects when the crew arrives, and the first runner does not cross a mat for
// half an hour. The agent's idle watchdog is three minutes, and it is right to
// be — a link that has gone quiet with no keepalive on it has gone.
func ping(source string) string {
	return source + fieldSep + "Ping" + terminator + lineEnd
}

// passing builds one Passing message: the location as the source, then a record
// per crossing, then the message number that the acknowledgement will echo.
//
//	10KM@Passing@t=13:11:30.904|c=0000041|...@t=...|c=...|...@1016@$
func passing(location string, records []record, number string) string {
	var b strings.Builder
	b.WriteString(location)
	b.WriteString(fieldSep)
	b.WriteString("Passing")
	for _, r := range records {
		b.WriteString(fieldSep)
		b.WriteString(r.encode())
	}
	b.WriteString(fieldSep)
	b.WriteString(number)
	b.WriteString(terminator)
	b.WriteString(lineEnd)
	return b.String()
}

// record is one crossing. The keys are the vendor's and the order is the
// vendor's worked example, because a double that emits its own field order is
// testing its own field order.
type record struct {
	Time    string // t  — time of day, no date and no zone
	Chip    string // c  — the transponder
	Type    string // ct — chip type
	Date    string // d  — two-digit year, as the vendor writes it
	Lap     string // l
	Device  string // dv
	Reader  string // re
	Antenna string // an
	Gate    string // g
	Bib     string // b
	Name    string // n
}

func (r record) encode() string {
	pairs := []string{
		"t" + kvSep + r.Time,
		"c" + kvSep + r.Chip,
		"ct" + kvSep + r.Type,
		"d" + kvSep + r.Date,
		"l" + kvSep + r.Lap,
		"dv" + kvSep + r.Device,
		"re" + kvSep + r.Reader,
		"an" + kvSep + r.Antenna,
		"g" + kvSep + r.Gate,
		"b" + kvSep + r.Bib,
		"n" + kvSep + r.Name,
	}
	return strings.Join(pairs, pairSep)
}

// ack reads one reply and returns its function and message number.
//
// The reply has already had its terminator stripped by the scanner, so this is
// splitting "Test@AckPassing@1016". The number comes back as bytes and is never
// converted: it identifies the message to this sender, and "007" and "7" are
// not the same message.
func parseAck(s string) (function, number string, err error) {
	fields := strings.Split(s, fieldSep)
	if len(fields) < 2 {
		return "", "", fmt.Errorf("reply %q has no function", s)
	}
	function = fields[1]
	if len(fields) > 2 {
		number = fields[2]
	}
	return function, number, nil
}
