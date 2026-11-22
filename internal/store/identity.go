package store

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"hash"
	"maps"
	"slices"
	"strconv"

	"github.com/lalobeq/alumia-agent-v2/internal/protocol"
)

// EventID derives an event's identity from what it says rather than from when
// it arrived.
//
// This is what makes a repeat harmless. Timing & Scoring resends anything it
// has not had acknowledged every twenty seconds, and the acknowledgement path
// has a case it cannot avoid — the store succeeds, the reply fails to send, and
// the sender tries again. A generated identity would turn one runner crossing
// one mat into two rows, which is worse than losing it: a missing passing is
// visible, a doubled one is not.
//
// What is deliberately NOT in here is anything that varies between one
// transmission and the next: the message number, the time of arrival, the
// connection it came in on. Any of those would give the resend a different
// identity and defeat the whole thing.
//
// Location and function are in, because they are part of what an event is.
// The same chip at Start and at Finish is two crossings, and a Passing and a
// Marker carrying the same fields are different kinds of thing.
func EventID(location, function string, r protocol.Record) string {
	h := sha256.New()
	writeField(h, location)
	writeField(h, function)

	// Sorted, because the specification states outright that the order of
	// key/value pairs is not guaranteed. The same passing sent as c=1|t=2 and
	// as t=2|c=1 has to land on the same identity or the resend stores twice.
	for _, k := range slices.Sorted(maps.Keys(r)) {
		writeField(h, k)
		writeField(h, r[k])
	}
	return hex.EncodeToString(h.Sum(nil))
}

// UnreadableID is the identity of a record that could not be read: its
// location and function, the message it came in, its place in that message,
// and its own text. Derived from content as EventID is, and for the same
// reason: the sender resends a message unchanged, and the resend must land on
// the same row.
//
// The message and the place are what tell two apart. Until 21 Nov 2026 the
// text alone named one, and the text of a leftover is often the same in many
// messages: a name typed as Lap@B leaves B behind in each one, and Lap@ leaves
// an empty field. A second message's leftover was taken for the first's and
// not stored, although its message was acknowledged; two empty fields in one
// message were one row. Found by the verifier. The message carries what the
// leftover lacks, the time beside it.
//
// The cost, if the sender ever regrouped records into different messages when
// it resent them: a leftover would get a second row. A copy kept, never one
// lost. Timing & Scoring is not known to regroup; it resends the same bytes.
//
// It must never equal an EventID. If it could, an unreadable record could be
// taken for a readable one already held, or the reverse, and the second would
// be dropped as a duplicate. The number of fields keeps them apart: this hashes
// five, and EventID always an even number — location, function, then a key
// and a value for each pair. writeField puts each field's length in front, so a
// stream of fields can be read back only one way, and an odd number of fields
// can never produce the same bytes as an even number of them. The text is
// hashed although the message and place determine it, because without it the
// count would be four.
func UnreadableID(location, function string, u protocol.Unreadable) string {
	h := sha256.New()
	writeField(h, location)
	writeField(h, function)
	writeField(h, u.Message)
	writeField(h, strconv.Itoa(u.Index))
	writeField(h, u.Raw)
	return hex.EncodeToString(h.Sum(nil))
}

// writeField length-prefixes before writing, so the encoding cannot be
// ambiguous.
//
// Joining pairs with separators is not injective: a record of {n: "A=B"} and
// one of {"n=A": "B"} both flatten to n=A=B. Two different events would share
// an identity and the second would be discarded as a duplicate — a passing
// dropped on the floor by the mechanism meant to protect it.
func writeField(h hash.Hash, s string) {
	var n [4]byte
	binary.BigEndian.PutUint32(n[:], uint32(len(s)))
	h.Write(n[:])
	h.Write([]byte(s))
}
