package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"path/filepath"
	"strings"

	"github.com/lalobeq/alumia-agent-v2/internal/config"
)

// serviceName is what the Service Control Manager knows this by, and what an
// operator types into `sc query`. It is a constant rather than a setting: two
// agents on one timing PC is not a thing anybody wants, and a configurable
// service name is a way to end up with two installed and one of them running.
const (
	serviceName        = "AlumiaRelayAgent"
	serviceDisplayName = "Alumia Relay Agent"
	serviceDescription = "Receives passings from MYLAPS Timing & Scoring, stores them locally, " +
		"and forwards them to the Alumia web server."
)

// The verbs live under `service` rather than at the top level.
//
// `status` would otherwise mean two different things — the Service Control
// Manager's view of the service, and the page that says OK or HOLDING — and
// the two answer different questions: whether Windows thinks the process is
// running, and whether passings are getting through. A service can be Running
// while the agent is FAILING.
//
// It also keeps the Windows-only part of the surface visibly Windows-only. The
// plan wrote these down as top-level verbs; this is a deliberate departure, and
// the plan records it.
const serviceUsage = `alumia-relay-agent service — the Windows service lifecycle.

usage:
  alumia-relay-agent service install -config <file>   register with the Service Control Manager
  alumia-relay-agent service start                    start it
  alumia-relay-agent service stop                     stop it
  alumia-relay-agent service remove                   unregister it
  alumia-relay-agent service status                   what the Service Control Manager thinks

install needs -config, and stores the absolute path: a service runs with its
working directory set to C:\Windows\System32, so a relative path would send it
looking there.
`

func cmdService(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		fmt.Fprint(stderr, serviceUsage)
		return 1
	}

	switch verb := args[0]; verb {
	case "install":
		return cmdServiceInstall(args[1:], stdout, stderr)
	case "start":
		return serviceVerb(stdout, stderr, "started", serviceStart)
	case "stop":
		return serviceVerb(stdout, stderr, "stopped", serviceStop)
	case "remove":
		return serviceVerb(stdout, stderr, "removed", removeService)
	case "status":
		return cmdServiceStatus(stdout, stderr)
	case "help", "-h", "-help", "--help":
		fmt.Fprint(stdout, serviceUsage)
		return 0
	case "uninstall", "delete":
		// Named rather than guessed at. Somebody typing this knows exactly
		// what they want, and the useful answer is the word that does it.
		fmt.Fprintf(stderr, "%q is not a verb here; the word is \"remove\":\n"+
			"  alumia-relay-agent service remove\n", verb)
		return 1
	default:
		fmt.Fprintf(stderr, "unknown service verb %q\n\n", verb)
		fmt.Fprint(stderr, serviceUsage)
		return 1
	}
}

// Event ids, so that a filter in Event Viewer can pick out one kind of entry.
// They are small and fixed for the same reason the service name is: somebody
// will write one of these into a monitoring rule and expect it to keep working.
const (
	eventStartFailed = 1
	eventStarted     = 2
	eventStopped     = 3
	eventDiedAlone   = 4
)

// eventReporter writes one line where Windows will show it. A nil one means
// nobody is watching that way — a foreground run, or any other platform.
//
// It is passed rather than reached for. A package-level hook would be one more
// thing that is different under test than it is in production, and the whole
// point of this code is what happens when nothing else is available.
type eventReporter func(id uint32, msg string)

// startupFailure reports a failure that happens before anything else can.
//
// Both places, always, and neither is redundant. stderr is what a person at a
// terminal sees and is where every other subcommand reports; the Event Log is
// the only thing a service has, because it has no console, its log file is not
// open yet and its status page is not bound. Windows will otherwise show a
// number in a dialog and nothing else.
func startupFailure(stderr io.Writer, report eventReporter, format string, args ...any) int {
	msg := fmt.Sprintf(format, args...)
	fmt.Fprintln(stderr, msg)
	if report != nil {
		report(eventStartFailed, msg)
	}
	return 1
}

// removeService takes the service away and then the Event Log source.
//
// That order, because the source is what would report a failure to remove the
// service. Unregistering first would mean the one thing that could explain the
// problem was gone before the problem happened.
func removeService(name string) error {
	if err := serviceRemove(name); err != nil {
		return err
	}
	return removeEventSource(name)
}

func serviceVerb(stdout, stderr io.Writer, done string, do func(string) error) int {
	if err := do(serviceName); err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	fmt.Fprintf(stdout, "%s %s\n", serviceName, done)
	return 0
}

func cmdServiceInstall(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("service install", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	path := fs.String("config", "", "path to the configuration file")

	if err := fs.Parse(args); err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	if *path == "" {
		fmt.Fprintln(stderr, "-config is required: the service has to be told which file to read")
		return 1
	}

	// Absolute, always, and resolved here rather than trusted from the command
	// line. A service starts with its working directory set to
	// C:\Windows\System32, so a relative path installed today is a service that
	// cannot find its configuration tomorrow — and the error it gives will name
	// a directory nobody typed.
	abs, err := filepath.Abs(*path)
	if err != nil {
		fmt.Fprintf(stderr, "resolving %s: %v\n", *path, err)
		return 1
	}

	// Read and validate before installing. Registering a service that cannot
	// start is the worst of both: Windows reports a failure with a number, and
	// the thing that would have explained it never ran.
	cfg, err := config.Load(abs)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	if err := cfg.Validate(); err != nil {
		reportProblems(stderr, abs, err)
		return 1
	}

	// A service with no log file is a program nobody can debug. It has no
	// console, so everything between "started" and "stopped" goes to a stderr
	// that does not exist — a quarantined passing, a refused batch, the reason
	// the board says HOLDING, all of it. The Event Log carries four entries and
	// is the wrong place for the rest.
	//
	// Refused here rather than at validate time, because `run` in a terminal is
	// perfectly usable without one and only an install knows a service is being
	// made. Loud, once, at a keyboard, naming the setting to add.
	if cfg.Log.File == "" {
		fmt.Fprintf(stderr, "%s sets no log.file, and a service has no console to write to.\n"+
			"Everything the agent has to say would go nowhere. Add one, for example:\n\n"+
			"  [log]\n  file = \"C:\\\\ProgramData\\\\Alumia\\\\relay.log\"\n\n"+
			"then run this again.\n", abs)
		return 1
	}

	// The key has to be in the file. The checks above ran in this shell's
	// environment, and the service does not get it: Windows starts it as
	// LocalSystem, with the machine's environment and nothing from the
	// session that installed it. A key only this shell had passed here and
	// was missing at every start, and the Event Log then advised setting the
	// variable that had been set. Found by the verifier on 20 Nov 2026.
	if !cfg.APIKeyInFile() {
		fmt.Fprintf(stderr, "%s has no upload.api_key, and the key checked here came from %s in "+
			"this shell.\nThe service will not see it: Windows starts a service as LocalSystem, "+
			"without the environment of whoever installed it.\nWrite the key into the file, and "+
			"let only administrators read it:\n\n  [upload]\n  api_key = 'your-key'\n\n"+
			"then run this again.\n", abs, config.EnvAPIKey)
		return 1
	}
	// And when the shell's key replaced one in the file, the checks ran with
	// the shell's and the service will run with the file's, which may be the
	// stale key the variable was set to replace. Said, not refused: the file's
	// key may well be the right one. Found by the verifier on 22 Nov 2026.
	if cfg.APIKeyReplacedByEnv() {
		fmt.Fprintf(stderr, "Note: the key checked here came from %s in this shell, and replaced the "+
			"one in %s.\nThe service will use the key in the file, not this one. If that is not the "+
			"key you mean, write the right one into the file and run this again.\n", config.EnvAPIKey, abs)
	}

	// Printed before the attempt, not after it. The path being wrong is the
	// classic way a Windows service fails, and it fails at start rather than at
	// install — by which time nobody remembers what was typed. Saying it here
	// means the absolute path is on screen next to the command that set it.
	fmt.Fprintf(stdout, "registering %s with config %s\n", serviceName, abs)

	// The Event Log source first, because it is what explains a failure of
	// everything after it. Registering it needs the privileges an install
	// already needs, which is why it belongs here rather than at first use: a
	// service that registered its own source at start-up would have nowhere to
	// report the one failure this is for.
	if err := registerEventSource(serviceName); err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}

	if err := serviceInstall(serviceName, serviceDisplayName, serviceDescription, abs); err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}

	fmt.Fprintf(stdout, "%s installed\n", serviceName)
	fmt.Fprintf(stdout, "start it with:  alumia-relay-agent service start\n")
	return 0
}

func cmdServiceStatus(stdout, stderr io.Writer) int {
	state, err := serviceStatus(serviceName)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	fmt.Fprintf(stdout, "%s: %s\n", serviceName, state)
	return statusExit(state)
}

// statusExit is the policy, separated from the call that produces the state.
//
// Non-zero unless it is running, so that a script — or the CI gate — can tell
// without reading. "Installed but stopped" is a perfectly ordinary state and
// still not the one anybody is hoping for when they ask.
//
// It is its own function because the Service Control Manager is not reachable
// from the machine this is written on, and a rule that can only be exercised on
// the operating system nobody here has is a rule nothing checks. This half can
// be tested anywhere; the half that asks Windows cannot.
func statusExit(state string) int {
	if strings.EqualFold(state, "running") {
		return 0
	}
	return 1
}
