//go:build !windows

package main

import (
	"context"
	"fmt"
	"runtime"
)

// Everything here refuses, and says why in one sentence.
//
// The alternative — leaving the verbs out on other platforms — would make the
// command line a different shape depending on where it runs, so `service help`
// would be a mystery on the machine somebody is developing on and the
// documentation would describe a program they cannot try. A verb that exists
// and explains itself is worth more than one that does not exist.
func notWindows(verb string) error {
	return fmt.Errorf("service %s is a Windows thing, and this is %s. "+
		"On this machine, run the agent in the foreground:\n"+
		"  alumia-relay-agent run -config <file>", verb, runtime.GOOS)
}

func serviceInstall(name, display, desc, configPath string) error { return notWindows("install") }
func serviceStart(name string) error                              { return notWindows("start") }
func serviceStop(name string) error                               { return notWindows("stop") }
func serviceRemove(name string) error                             { return notWindows("remove") }

func serviceStatus(name string) (string, error) { return "", notWindows("status") }

// runningAsService is false everywhere but Windows, which is what lets cmdRun
// have one shape on both.
func runningAsService() bool { return false }

func runService(ctx context.Context, name string, relay func(context.Context) error) (asked bool, err error) {
	return false, notWindows("run")
}
