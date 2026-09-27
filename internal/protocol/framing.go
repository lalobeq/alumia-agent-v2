// Package protocol implements the MYLAPS Timing & Scoring TCP/IP V2 wire format.
package protocol

import (
	"bufio"
	"bytes"
	"errors"
	"io"
)

// terminator ends every V2 message: SourceName@Function[@Data]@$
var terminator = []byte("@$")

// MaxMessageSize bounds what one message may occupy before the stream is
// declared unframable. A Passing carries at most 100 records of at most 21
// fields, so on the order of 50KB; this leaves several times that, and stops a
// peer that never sends a terminator from growing the buffer without limit.
// The deliverable maximum is two bytes under it, since the terminator has to
// fit in the buffer alongside the message it ends.
const MaxMessageSize = 256 << 10

// ErrTruncated reports a stream that ended part-way through a message. It is
// deliberately distinct from a clean end of stream: the bytes held at that
// point are a fragment, and a fragment that parses is worse than no data.
var ErrTruncated = errors.New("protocol: stream ended mid-message")

// ScanMessages is a bufio.SplitFunc that cuts a byte stream into V2 messages on
// the "@$" terminator, which it strips.
//
// It searches the whole accumulated buffer rather than one read at a time,
// which is what makes a terminator split across two reads — "@" arriving in one
// and "$" in the next — still register as one boundary.
//
// An empty message is returned as an empty token rather than rejected: framing
// answers where a message ends, and nothing else. Whether a message is
// well-formed is the parser's question, and keeping the two apart means a
// malformed message costs one message rather than the connection.
//
// Line breaks in front of a message are skipped, because Timing & Scoring
// writes "\r\n" after every terminator. The manual does not say so and no feed
// in this repository did; the first real exporter, on 25 Sep 2026, did. Kept,
// the pair became the start of the next message — every location but the first
// on a connection read "\r\nStart" — and the pair after the last message was
// reported as a message cut short.
//
// Only '\r' and '\n', not whitespace in general. Those are the bytes seen, and
// a line break cannot be part of a location name typed into a single-line
// field; a space can be, and trimming it would change what the name is and so
// the identity of every passing at it. The reference trims " \t\r\n" in its
// parser instead — see the protocol package page for why not here.
//
// Skipped bytes are consumed at once, with no token, even when no message
// follows them yet. That is what makes a "\r" at the end of one read and its
// "\n" at the start of the next come out the same as the pair arriving
// together. No token is the point: an empty token would be an empty message.
func ScanMessages(data []byte, atEOF bool) (advance int, token []byte, err error) {
	skip := 0
	for skip < len(data) && (data[skip] == '\r' || data[skip] == '\n') {
		skip++
	}
	rest := data[skip:]

	if i := bytes.Index(rest, terminator); i >= 0 {
		return skip + i + len(terminator), rest[:i], nil
	}
	if atEOF && len(rest) > 0 {
		return 0, nil, ErrTruncated
	}
	return skip, nil, nil
}

// NewScanner returns a Scanner that yields one V2 message per Scan, with the
// message-size bound already applied — the bound is here, rather than left to
// each caller, because the default 64KB is under two times a legitimate
// worst-case message and forgetting to raise it would fail only under load.
//
// The buffer starts small and grows only as needed, so a connection carrying
// nothing but Ping never allocates the maximum.
//
// Scan returning false is not by itself an end of stream: check Err, which
// reports ErrTruncated for a partial tail and bufio.ErrTooLong for a message
// over MaxMessageSize. Bytes aliases the Scanner's buffer and is invalidated by
// the next Scan; anything outliving the loop must copy, or use Text.
func NewScanner(r io.Reader) *bufio.Scanner {
	s := bufio.NewScanner(r)
	s.Buffer(make([]byte, 0, 4096), MaxMessageSize)
	s.Split(ScanMessages)
	return s
}
