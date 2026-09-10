//go:build windows

package main

import (
	"errors"
	"fmt"
	"strings"

	"golang.org/x/sys/windows/registry"

	"golang.org/x/sys/windows/svc/eventlog"
)

// eventLogReporter opens the Windows Event Log and returns something that
// writes to it, plus the way to close it.
//
// Best effort throughout, and deliberately so. This exists to explain a
// failure, and a reporter that refused to work — or worse, stopped the agent —
// because it could not open a log would be a diagnostic that causes the outage
// it was meant to describe. When it cannot open, callers get nil and carry on
// with stderr alone.
func eventLogReporter(name string) (eventReporter, func()) {
	l, err := eventlog.Open(name)
	if err != nil {
		return nil, func() {}
	}
	return func(id uint32, msg string) {
			// Errors ignored on purpose. There is nowhere left to report a
			// failure to report.
			switch id {
			case eventStarted, eventStopped:
				_ = l.Info(id, msg)
			default:
				_ = l.Error(id, msg)
			}
		}, func() {
			l.Close()
		}
}

// registerEventSource tells Windows this program is allowed to write to the
// Event Log, and what its entries mean.
//
// It needs the privileges an install already needs, which is why it happens
// there rather than at first use: a service running as LocalSystem could do it,
// but doing it at start-up means the very first failure — the one this is for —
// is the one that has nowhere to go.
//
// An already-registered source is not an error. Installing twice is something
// people do.
func registerEventSource(name string) error {
	err := eventlog.InstallAsEventCreate(name, eventlog.Error|eventlog.Warning|eventlog.Info)
	if err == nil {
		return nil
	}
	// Matched on the text, because the package returns a plain error for this
	// and offers no sentinel to compare against. Fragile, and the failure if
	// it ever changes is that installing twice reports a problem that is not
	// one — which is the safe direction for a guess like this to be wrong in.
	if strings.Contains(err.Error(), "already exists") {
		return nil
	}
	return fmt.Errorf("registering the Event Log source: %w", err)
}

func removeEventSource(name string) error {
	// A source that is not there is the state being asked for. Removing an
	// agent that was never fully installed should not stop half way and leave
	// the service registered.
	if err := eventlog.Remove(name); err != nil &&
		!errors.Is(err, registry.ErrNotExist) &&
		!strings.Contains(err.Error(), "cannot find") {
		return fmt.Errorf("removing the Event Log source: %w", err)
	}
	return nil
}
