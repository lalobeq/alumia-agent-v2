//go:build !windows

package main

// There is no Event Log anywhere but Windows, and pretending otherwise would
// mean a second place for messages to go that nobody would ever read.
//
// A nil reporter is the whole of it: startupFailure writes to stderr and skips
// the rest, which is exactly right on a machine that has a console.
func eventLogReporter(name string) (eventReporter, func()) { return nil, func() {} }

func registerEventSource(name string) error { return nil }
func removeEventSource(name string) error   { return nil }
