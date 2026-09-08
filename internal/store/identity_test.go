package store

import (
	"math/rand"
	"slices"
	"strings"
	"testing"

	"github.com/lalobeq/alumia-agent-v2/internal/protocol"
)

// The first chip record of the Passing example on printed page 7 of the manual.
var vendorPassing = protocol.Record{
	"t": "13:11:30.904", "c": "0000041", "ct": "UH", "d": "120606",
	"l": "13", "dv": "4", "re": "0", "an": "00001111",
	"g": "0", "b": "41", "n": "41",
}

func TestSameContentSameIdentity(t *testing.T) {
	a := EventID("10KM", protocol.FuncPassing, vendorPassing)
	b := EventID("10KM", protocol.FuncPassing, clone(vendorPassing))
	if a != b {
		t.Errorf("the same passing twice got two identities:\n  %s\n  %s", a, b)
	}
}

func clone(r protocol.Record) protocol.Record {
	out := make(protocol.Record, len(r))
	for k, v := range r {
		out[k] = v
	}
	return out
}

// The specification declines to guarantee the order of key/value pairs, which
// is why the parser reads them by name. The identity has to be indifferent to
// it too, or a resend whose pairs came in a different order stores a second
// copy of the same crossing.
func TestIdentityIgnoresKeyOrder(t *testing.T) {
	want := EventID("10KM", protocol.FuncPassing, vendorPassing)

	keys := slices.Sorted(func(yield func(string) bool) {
		for k := range vendorPassing {
			if !yield(k) {
				return
			}
		}
	})

	r := rand.New(rand.NewSource(1))
	for i := range 200 {
		shuffled := slices.Clone(keys)
		r.Shuffle(len(shuffled), func(a, b int) {
			shuffled[a], shuffled[b] = shuffled[b], shuffled[a]
		})

		rebuilt := make(protocol.Record, len(shuffled))
		for _, k := range shuffled {
			rebuilt[k] = vendorPassing[k]
		}
		if got := EventID("10KM", protocol.FuncPassing, rebuilt); got != want {
			t.Fatalf("shuffle %d produced a different identity:\n got %s\nwant %s", i, got, want)
		}
	}
}

// Everything that distinguishes one event from another has to change the
// identity, or two crossings collapse into one and the second is discarded.
func TestIdentityDistinguishes(t *testing.T) {
	base := EventID("10KM", protocol.FuncPassing, vendorPassing)

	tests := []struct {
		name     string
		location string
		function string
		record   protocol.Record
	}{
		{"a different location", "Finish", protocol.FuncPassing, vendorPassing},
		{"a different function", "10KM", protocol.FuncMarker, vendorPassing},
		{"a different value", "10KM", protocol.FuncPassing, with(vendorPassing, "c", "0000042")},
		{"a different key", "10KM", protocol.FuncPassing, with(vendorPassing, "zz", "1")},
		{"one field missing", "10KM", protocol.FuncPassing, without(vendorPassing, "b")},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := EventID(tc.location, tc.function, tc.record); got == base {
				t.Errorf("%s produced the same identity as the original", tc.name)
			}
		})
	}
}

func with(r protocol.Record, k, v string) protocol.Record {
	out := clone(r)
	out[k] = v
	return out
}

func without(r protocol.Record, k string) protocol.Record {
	out := clone(r)
	delete(out, k)
	return out
}

// The encoding has to be injective: two different events must not be able to
// produce the same bytes to hash. Without a length prefix the fields are simply
// concatenated, and {"ab": "c"} and {"a": "bc"} both come out as "abc" — two
// different records sharing an identity, the second discarded as a duplicate.
// A passing dropped on the floor by the mechanism meant to protect it.
func TestIdentityIsNotFooledByAmbiguousPairs(t *testing.T) {
	a := EventID("loc", "fn", protocol.Record{"ab": "c"})
	b := EventID("loc", "fn", protocol.Record{"a": "bc"})
	if a == b {
		t.Errorf("two different records share an identity: %s", a)
	}

	// The same trick one level up: location and function are concatenated too.
	c := EventID("ab", "cd", protocol.Record{})
	d := EventID("a", "bcd", protocol.Record{})
	if c == d {
		t.Errorf("two different location/function pairs share an identity: %s", c)
	}

	// And across the boundary between them: the last field of the envelope and
	// the first key of the record run together without a prefix.
	e := EventID("loc", "fnX", protocol.Record{"k": "v"})
	f := EventID("loc", "fn", protocol.Record{"Xk": "v"})
	if e == f {
		t.Errorf("the function and the first key run together: %s", e)
	}
}

// The algorithm is a compatibility contract, not an implementation detail.
// Change it and every row already on disk carries an identity the new code will
// never produce again — so a restart re-stores the whole outbox as new, and the
// duplicates this exists to prevent arrive all at once.
//
// This constant was taken from the implementation, so unlike the vendor corpus
// in internal/protocol it proves nothing about correctness: it is a change
// detector and only that. What establishes correctness is the tests above —
// order-independence, distinguishing events that differ, and an encoding that
// cannot be made ambiguous. This one exists so that a change is deliberate.
//
// If it fails because the algorithm was changed on purpose, the change needs a
// migration, not a new constant here.
func TestIdentityIsStableAcrossBuilds(t *testing.T) {
	const want = "1160247485337afec14c82ca4097d7282e291e00875a8f825f2b47b09800e46c"
	got := EventID("10KM", protocol.FuncPassing, vendorPassing)
	if got != want {
		t.Errorf("the identity of the manual's own passing changed:\n got %s\nwant %s\n\n"+
			"Every row already stored has the old identity. If this was deliberate it "+
			"needs a migration, not a new constant here.", got, want)
	}
}

func TestIdentityIsHex(t *testing.T) {
	id := EventID("10KM", protocol.FuncPassing, vendorPassing)
	if len(id) != 64 {
		t.Errorf("identity is %d characters, want 64", len(id))
	}
	if strings.Trim(id, "0123456789abcdef") != "" {
		t.Errorf("identity is not hex: %q", id)
	}
}
