//go:build windows

package main

import (
	"context"
	"errors"
	"strings"
	"testing"

	"golang.org/x/sys/windows/svc"
)

// The relay's error reaches runService's caller, and the exit code tells
// Windows whether to restart. Execute used to take the error and return only a
// number, and svc.Run returns nil after a normal Execute, so the Event Log
// entry for a service that stopped by itself (id 4) could never be written.
// Found by the verifier, 20 Nov 2026.
func TestTheServiceKeepsWhyTheRelayStopped(t *testing.T) {
	h := &handler{
		relay: func(context.Context) error { return errors.New("the outbox went away") },
		errCh: make(chan error, 1),
	}
	_, code := h.Execute(nil, make(chan svc.ChangeRequest), make(chan svc.Status, 16))
	if code == 0 {
		t.Errorf("a relay that stopped by itself exited 0, so Windows will not restart it")
	}
	if asked, err := h.outcome(); asked || err == nil || !strings.Contains(err.Error(), "outbox went away") {
		t.Errorf("asked = %v, err = %v; want the relay's own error, not asked for", asked, err)
	}
}

// A stop Windows asked for exits 0 even when the relay's shutdown reported an
// error. The service is installed to restart after a non-zero exit, and a
// service that restarts itself after an operator stopped it is a service that
// cannot be stopped.
func TestAStopThatWasAskedForIsNotRestarted(t *testing.T) {
	h := &handler{
		relay: func(ctx context.Context) error {
			<-ctx.Done()
			return errors.New("closing the outbox: disk gone")
		},
		errCh: make(chan error, 1),
	}
	r := make(chan svc.ChangeRequest, 1)
	r <- svc.ChangeRequest{Cmd: svc.Stop}
	_, code := h.Execute(nil, r, make(chan svc.Status, 16))
	if code != 0 {
		t.Errorf("an asked-for stop exited %d, and Windows would restart the service", code)
	}
	if asked, err := h.outcome(); !asked || err == nil {
		t.Errorf("asked = %v, err = %v; want asked, with the shutdown's error kept", asked, err)
	}
}

// Execute never reports Stopped itself. The library reports every status it
// is sent with exit code 0, and reports Stopped again with Execute's exit code
// once Execute returns, so a Stopped sent first was the one Windows kept: a
// clean stop, every time, and the restarts install sets never applied. Found
// by CI on Windows, 20 Nov 2026, with a service that could not bind its port.
func TestExecuteLeavesStoppedToTheLibrary(t *testing.T) {
	for _, tc := range []struct {
		name  string
		relay func(context.Context) error
		stop  bool
	}{
		{"stopped by itself", func(context.Context) error { return errors.New("bind failed") }, false},
		{"asked to stop", func(ctx context.Context) error { <-ctx.Done(); return nil }, true},
	} {
		h := &handler{relay: tc.relay, errCh: make(chan error, 1)}
		r := make(chan svc.ChangeRequest, 1)
		if tc.stop {
			r <- svc.ChangeRequest{Cmd: svc.Stop}
		}
		s := make(chan svc.Status, 64)
		h.Execute(nil, r, s)
		close(s)
		for st := range s {
			if st.State == svc.Stopped {
				t.Errorf("%s: Execute sent Stopped itself, which the library reports with exit code 0", tc.name)
			}
		}
	}
}
