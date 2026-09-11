package main

import (
	"context"
	"strings"
	"testing"
	"time"
)

// scheduledFarOff is the same messages as immediate, an hour out.
//
// It exists because the first version of the window test used immediate(40) and
// proved less than it looked: with everything due at time zero, a feed that
// ignored the step channel entirely would send exactly the same two messages
// off its own timer, and the test passed. Deleting the step branch did not
// break it. Pushing the schedule an hour away means a message can only be sent
// by a keypress, so the test now fails when the keypress is not what sent it.
func scheduledFarOff(n int) [][]crossing {
	out := immediate(n)
	for i := range out {
		out[i][0].At = time.Hour
	}
	return out
}

// The two things this program adds to fakefeed get their own file, because they
// are the only part of the copy that is not the original.

// Stepping replaces the schedule and nothing else.
//
// The claim being checked is the one in Run: a keypress feeds the same select
// arm a timer would, so the window still gates it. Press four times at an agent
// that has stopped acknowledging, with a window of two, and only two go.
//
// This is the property that makes stepping worth having at a demonstration:
// running into backpressure by hand explains it better than any sentence about
// it can.
func TestTheWindowStillGatesAKeypress(t *testing.T) {
	agent := newStubAgent(t, false) // never acknowledges
	f := dialFeed(t, agent, 2, time.Hour)

	// Four presses, available immediately. Buffered here rather than
	// unbuffered so the test does not depend on the loop reading them.
	press := make(chan time.Time, 4)
	for i := 0; i < 4; i++ {
		press <- time.Now()
	}
	f.step = press

	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	_ = f.Run(ctx, scheduledFarOff(40))

	if f.sent != 2 {
		t.Errorf("four keypresses sent %d messages, want the window of 2", f.sent)
	}
	if got := agent.passings(); got != 2 {
		t.Errorf("the agent received %d passings, want 2", got)
	}
}

// And when the schedule is what is driving it, a keypress is not consulted at
// all — a feed with no step channel must behave exactly like fakefeed.
func TestWithoutSteppingTheClockStillDrives(t *testing.T) {
	agent := newStubAgent(t, true)
	f := dialFeed(t, agent, 10, time.Hour)
	if f.step != nil {
		t.Fatal("a feed built without stepping has a step channel")
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_ = f.Run(ctx, immediate(5))

	if f.sent != 5 {
		t.Errorf("sent %d of 5 on the clock with nothing pressed", f.sent)
	}
}

// The other half of the same claim: with a step channel and nothing on it,
// nothing is sent at all, however long the loop waits.
func TestNothingIsSentUntilSomethingIsPressed(t *testing.T) {
	agent := newStubAgent(t, true)
	f := dialFeed(t, agent, 10, time.Hour)
	f.step = make(chan time.Time) // nobody ever presses

	ctx, cancel := context.WithTimeout(context.Background(), 400*time.Millisecond)
	defer cancel()
	_ = f.Run(ctx, immediate(5))

	if f.sent != 0 {
		t.Errorf("sent %d messages with nothing pressed, want 0 -- the schedule "+
			"is not supposed to drive a stepping feed", f.sent)
	}
}

// stepper is the reader. Anything sends; only q stops.
func TestStepperSendsOnALineAndStopsOnQ(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	stopped := make(chan struct{})
	ch := stepper(ctx, strings.NewReader("n\n\nanything\nq\nn\n"),
		func() { close(stopped) }, quietLog())

	for i, want := range []string{"n", "empty line", "a stray word"} {
		select {
		case <-ch:
		case <-time.After(time.Second):
			t.Fatalf("nothing arrived for press %d (%s)", i+1, want)
		}
	}

	select {
	case <-stopped:
	case <-time.After(time.Second):
		t.Fatal("q did not stop it")
	}

	// The n after the q must not arrive: q ends the reader, it does not skip a
	// line.
	select {
	case <-ch:
		t.Error("a line after q was still sent")
	case <-time.After(100 * time.Millisecond):
	}
}

// Closing the input stops the race too, so ctrl-D behaves like q rather than
// leaving the program waiting for a keypress that can never come.
func TestClosingTheInputStops(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	stopped := make(chan struct{})
	stepper(ctx, strings.NewReader(""), func() { close(stopped) }, quietLog())

	select {
	case <-stopped:
	case <-time.After(time.Second):
		t.Fatal("EOF did not stop it")
	}
}
