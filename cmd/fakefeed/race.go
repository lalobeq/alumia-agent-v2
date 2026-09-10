package main

import (
	"fmt"
	"math/rand/v2"
	"time"
)

// crossing is one runner reaching one mat, and when this program should send it.
type crossing struct {
	At       time.Duration // after the start
	Location string
	Record   record
}

// script builds a race: every runner crosses every mat, in order, spread over
// the length of the event.
//
// It is deterministic given a seed, which matters more than it looks. A drill
// that produces different passings every run cannot be compared with the one
// before it, so "the board shows 412" means nothing until you know the feed
// meant to send 412. The seed is printed at startup for the same reason.
//
// Runners are not evenly spaced. A real field bunches at the start and strings
// out by the finish, and the bunching is the interesting part: it is where
// batches fill up, where the window matters, and where an agent that only
// works one passing at a time falls over.
// claimScale stretches the times a passing *claims* without changing when it
// is *sent*, so a five-minute run can carry the times of a two-and-a-half-hour
// marathon.
//
// It exists for demonstrations and for nothing else. A leaderboard reading 0:25
// for a marathon is not a leaderboard anyone believes, and waiting two and a
// half hours to show one is not a demonstration anyone sits through.
//
// A multiplier of exactly 1 returns early. Measured rather than assumed: at
// race-length durations float64 round-trips a Duration exactly, so removing
// this branch changes nothing today — the test that scale 1 is a no-op still
// passes without it. It stays because what it protects is worth not having to
// think about again. Every drill and the soak call this with no scale, and a
// shift of one nanosecond would change the bytes on the wire, and therefore
// the agent's content-derived identity, and therefore what "run it twice and
// watch the duplicates" means.
func claimScale(at time.Duration, scale float64) time.Duration {
	if scale == 1 {
		return at
	}
	return time.Duration(float64(at) * scale)
}

func script(runners int, mats []string, length time.Duration, seed uint64, scale float64) []crossing {
	r := rand.New(rand.NewPCG(seed, 0x9E3779B97F4A7C15))

	// A pace per runner, so the field spreads out down the course rather than
	// arriving at every mat in the same order at the same interval.
	pace := make([]float64, runners)
	for i := range pace {
		pace[i] = 0.75 + r.Float64()*0.75 // fast runners take 0.75 of nominal
	}

	var out []crossing
	for m, mat := range mats {
		// Each mat is further along, so its crossings happen later.
		leg := time.Duration(float64(length) * float64(m+1) / float64(len(mats)))
		for i := range runners {
			at := time.Duration(float64(leg) * pace[i])
			// A little jitter so two runners do not share a millisecond
			// exactly. Identical content would be one event, not two, and the
			// outbox would be right to say so — but it would look like a bug.
			at += time.Duration(r.IntN(400)) * time.Millisecond

			bib := 41 + i
			out = append(out, crossing{
				At:       at,
				Location: mat,
				Record: record{
					Time:    timeOfDay(claimScale(at, scale)),
					Chip:    fmt.Sprintf("%07d", 1000+i),
					Type:    "UH",
					Date:    "120606",
					Lap:     fmt.Sprintf("%d", m+1),
					Device:  "4",
					Reader:  "0",
					Antenna: "00001111",
					Gate:    "0",
					Bib:     fmt.Sprintf("%d", bib),
					Name:    fmt.Sprintf("%d", bib),
				},
			})
		}
	}

	// Oldest first, which is the order a mat would actually report them in.
	slicesSortFunc(out)
	return out
}

// raceStart is the wall clock the passings claim to have happened at. It is
// fixed rather than time.Now() so that two runs of the same seed produce
// byte-identical messages — and therefore identical event identities, which is
// what makes "run it twice and watch the duplicates" a drill rather than a
// coincidence.
var raceStart = 13*time.Hour + 11*time.Minute

func timeOfDay(at time.Duration) string {
	d := raceStart + at
	return fmt.Sprintf("%02d:%02d:%02d.%03d",
		int(d.Hours())%24, int(d.Minutes())%60, int(d.Seconds())%60, d.Milliseconds()%1000)
}

func slicesSortFunc(cs []crossing) {
	// Insertion order is by mat then runner; a stable sort by time is all that
	// is needed and the slice is small.
	for i := 1; i < len(cs); i++ {
		for j := i; j > 0 && cs[j].At < cs[j-1].At; j-- {
			cs[j], cs[j-1] = cs[j-1], cs[j]
		}
	}
}

// batches groups crossings that happen close together into one message, the way
// a mat reports several runners at once.
//
// One message per crossing would be the simpler thing to write and would test
// less: a Passing carries up to a hundred records, and the whole reason Append
// is one transaction is that storing sixty of them and reporting success would
// acknowledge forty passings that are not there.
func batches(cs []crossing, window time.Duration, max int) [][]crossing {
	var out [][]crossing
	for i := 0; i < len(cs); {
		j := i + 1
		for j < len(cs) && j-i < max &&
			cs[j].Location == cs[i].Location && cs[j].At-cs[i].At < window {
			j++
		}
		out = append(out, cs[i:j])
		i = j
	}
	return out
}
