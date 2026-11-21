// Command alumia-relay-agent relays MYLAPS Timing & Scoring passings from a
// race venue to a web server over HTTPS.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/lalobeq/alumia-agent-v2/internal/config"
)

func main() {
	// Ctrl+C on every platform, and SIGTERM. On Windows, Go delivers three
	// console events as SIGTERM: the console window closing, the user logging
	// off, and the machine shutting down. A comment here said SIGTERM never
	// arrives on Windows, which was wrong; the verifier found it on 20 Nov
	// 2026. A service is stopped through the service control handler, not
	// through this line, and what this line does to a service when somebody
	// logs off is on the possible work list.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)

	// Deliberately not `defer stop()`: main calls os.Exit, which skips
	// deferred functions, so that line would look right and never run.
	//
	// Releasing the handlers on the first signal also fixes something worse.
	// NotifyContext keeps swallowing signals after the first, so a shutdown
	// that gets stuck could not be interrupted at all — a second Ctrl+C would
	// do nothing and the only way out would be the task manager. Once the
	// handlers are released, the second signal gets Go's default behaviour and
	// kills the process.
	go func() {
		<-ctx.Done()
		stop()
	}()

	// os.Exit does not run deferred functions. main therefore does nothing but
	// turn a return value into an exit code, so that everything which will
	// later need a defer — closing the store, flushing a log file — can have
	// one. Taking the streams as arguments rather than reaching for os.Stdout
	// keeps all of this testable without starting a subprocess.
	os.Exit(run(ctx, os.Args[1:], os.Stdout, os.Stderr))
}

const usage = `alumia-relay-agent — relays MYLAPS timing passings to a web server.

usage:
  alumia-relay-agent run      -config <file>   run the relay in the foreground
  alumia-relay-agent validate -config <file>   check a config file and show what it means
  alumia-relay-agent reconcile -config <file>  compare what this agent holds with what the
                                               server holds, by identity rather than by count
  alumia-relay-agent service <verb>            the Windows service lifecycle; try "service help"

-config is required and takes an explicit path. There is no search path and no
default location, so a file that is not there reports the exact path tried.
Flags go after the subcommand, not before it.
`

func run(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		fmt.Fprint(stderr, usage)
		return 1
	}

	switch verb := args[0]; verb {
	case "run":
		return cmdRun(ctx, args[1:], stdout, stderr)
	case "validate":
		return cmdValidate(args[1:], stdout, stderr)
	case "reconcile":
		return cmdReconcile(ctx, args[1:], stdout, stderr)
	case "service":
		return cmdService(ctx, args[1:], stdout, stderr)
	case "help", "-h", "-help", "--help":
		fmt.Fprint(stdout, usage)
		return 0
	default:
		// "unknown subcommand \"-config\"" sends someone hunting for a typo in
		// a word they never typed. The help flags are handled above, so
		// anything starting with a dash here is a flag in the wrong place.
		if strings.HasPrefix(verb, "-") {
			fmt.Fprintf(stderr, "%q is a flag, not a subcommand. Flags go after the subcommand:\n"+
				"  alumia-relay-agent validate %s ...\n\n", verb, verb)
		} else {
			fmt.Fprintf(stderr, "unknown subcommand %q\n\n", verb)
		}
		fmt.Fprint(stderr, usage)
		return 1
	}
}

// loadConfig parses the flags shared by both subcommands and reads the file.
// It does not validate: keeping loading and validation separate is what lets
// validate exist as a subcommand at all.
func loadConfig(name string, args []string) (config.Config, string, error) {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	// Silenced because this program reports its own errors. Left alone, flag
	// prints its message and its usage, and then so does everything below.
	fs.SetOutput(io.Discard)
	path := fs.String("config", "", "path to the TOML configuration file")

	if err := fs.Parse(args); err != nil {
		return config.Config{}, "", err
	}
	if *path == "" {
		return config.Config{}, "", errors.New(
			"-config is required: this program has no default configuration location, by design")
	}

	cfg, err := config.Load(*path)
	return cfg, *path, err
}

func cmdValidate(args []string, stdout, stderr io.Writer) int {
	cfg, path, err := loadConfig("validate", args)
	switch {
	case errors.Is(err, flag.ErrHelp):
		fmt.Fprint(stdout, usage)
		return 0
	case err != nil:
		fmt.Fprintln(stderr, err)
		return 1
	}

	// The dump goes to stdout whether or not the file turns out to be valid.
	// What the agent read is usually what explains the fault, and neither a
	// filled-in default nor a resolved path is visible in the file itself.
	fmt.Fprint(stdout, cfg.Redacted())

	if err := cfg.Validate(); err != nil {
		reportProblems(stderr, path, err)
		return 1
	}

	fmt.Fprintf(stdout, "\n%s is valid.\n", path)
	return 0
}

// cmdRun repeats cmdValidate's opening rather than sharing it. The two are
// about to diverge — run acquires signal handling, a listener, a store and an
// uploader, and validate acquires none of them — and eight duplicated lines
// are cheaper to read than a helper shaped around a similarity that is
// temporary.
//
// Started by a person it prepares and serves until a signal. Started by
// Windows it connects to the Service Control Manager first, and prepares
// inside the service; see cmdRunAsService for why the order differs.
func cmdRun(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	if runningAsService() {
		return cmdRunAsService(ctx, args, stdout, stderr)
	}

	r, _, logFile, code := prepare(args, stdout, stderr, nil)
	if r == nil {
		return code
	}
	defer logFile.Close()

	// Run is the program. It serves until something cancels ctx and then shuts
	// down in the reverse of the order things were started; see relay.Run for
	// why the order matters and why there is no final flush.
	if err := r.Run(ctx); err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}

	// A stop that was asked for is not a failure.
	fmt.Fprintln(stdout, "stopped.")
	return 0
}

// prepare reads the configuration, checks it, opens the log and assembles the
// relay: everything that can fail, before a socket is held or a passing
// arrives. A relay that starts halfway is worse than one that refuses and says
// why.
//
// On a failure it has already said why, on stderr and to the Event Log when
// there is one, and r is nil; code is the exit code. On -h, r is nil and code
// is 0.
func prepare(args []string, stdout, stderr io.Writer, report eventReporter) (r *relay, log *slog.Logger, logFile io.Closer, code int) {
	cfg, path, err := loadConfig("run", args)
	switch {
	case errors.Is(err, flag.ErrHelp):
		fmt.Fprint(stdout, usage)
		return nil, nil, nil, 0
	case err != nil:
		return nil, nil, nil, startupFailure(stderr, report, "%v", err)
	}

	fmt.Fprint(stdout, cfg.Redacted())

	// Startup is validation time, not runtime: someone is standing there and
	// can fix the file. The leniency the plan calls for applies later, once
	// passings are arriving and nobody is watching.
	if err := cfg.Validate(); err != nil {
		reportProblems(stderr, path, err)
		if report != nil {
			// The count and the problems, in one line, because Event Viewer
			// shows one entry rather than a stream and somebody reading it
			// needs the whole answer in it.
			report(eventStartFailed, fmt.Sprintf("%s is not valid: %v", path, err))
		}
		return nil, nil, nil, 1
	}

	log, logFile = logger(cfg, stderr)

	// The dump again, into the log, now that there is one. The copy on stdout
	// above is for a person at a console; a service has no console, and until
	// 20 Nov 2026 what the agent read was recorded nowhere anybody could find
	// it. One record per line of the dump, so the file keeps its layout and a
	// search for msg=config returns it whole and in order.
	for line := range strings.SplitSeq(strings.TrimRight(cfg.Redacted(), "\n"), "\n") {
		log.Info("config", "line", line)
	}

	r, err = assemble(cfg, log)
	if err != nil {
		// In the log as well, now that there is one: a service restarted
		// every two minutes leaves the reason beside the dump that explains it.
		log.Error("could not start", "err", err)
		logFile.Close()
		return nil, nil, nil, startupFailure(stderr, report, "%s: %v", path, err)
	}

	fmt.Fprintf(stdout, "\nrelaying. listening on %s\n", strings.Join(r.Addrs(), ", "))
	return r, log, logFile, 0
}

// errStartFailed is what the service's relay returns when prepare failed. The
// reason has already been reported, as event id 1, so the caller must not
// report it again as a service that stopped by itself.
var errStartFailed = errors.New("the agent could not start; the reason is in the Event Log, id 1")

// cmdRunAsService connects to the Service Control Manager first, and prepares
// the relay inside the service, after.
//
// The other order was the first one, and CI on Windows showed what it cost on
// 20 Nov 2026. A service that failed while preparing, its listen port taken,
// exited before it had connected; Windows called that a start that never
// answered, and did not apply the restarts install sets. That is the race-day
// case they are for: a timing PC that boots before its network cable is in
// cannot bind an address on that network. Prepared inside the service, the
// same failure is a service that stopped with exit code 1, which Windows
// counts as a failure and restarts.
//
// Who does the cancelling is the other thing the service changes. Started by
// a person, it is a signal; started by Windows, it is the Service Control
// Manager, and runService owns the context instead — which is why the signal
// context is ignored here rather than combined with it. Two things able to
// stop the relay would be two things able to stop it halfway.
func cmdRunAsService(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	// First, before anything that can fail. A service has no console, no log
	// file yet and no status page, so a failure before the relay is serving
	// has exactly one place to go.
	report, closeLog := eventLogReporter(serviceName)
	defer closeLog()

	var st started
	asked, err := runService(ctx, serviceName, serviceRelay(args, stdout, stderr, report, &st))
	if st.logFile != nil {
		defer st.logFile.Close()
	}
	logError := func(msg string, err error) {
		if st.log != nil {
			st.log.Error(msg, "err", err)
		}
	}

	switch {
	case errors.Is(err, errStartFailed):
		// Said already, as id 1, and Windows starts it again: the exit code
		// was not zero.
		return 1
	case !asked:
		// Windows did not ask, so it is a failure, and Windows starts it
		// again after a few seconds, as install set it to.
		if report != nil {
			report(eventDiedAlone, fmt.Sprintf("the service stopped by itself: %v", err))
		}
		logError("the service stopped by itself", err)
		return 1
	case err != nil:
		// Asked for, and something went wrong on the way out. Not id 4:
		// the stop is what was asked for. The error is in the entry so
		// that it is not only in a log file nobody opens.
		if report != nil {
			report(eventStopped, fmt.Sprintf("stopped, and stopping reported: %v", err))
		}
		logError("stopping reported an error", err)
		return 1
	}
	if report != nil {
		report(eventStopped, "stopped")
	}
	return 0
}

// started is what the service's relay opened, for cmdRunAsService to log to
// and close once the service has stopped.
type started struct {
	log     *slog.Logger
	logFile io.Closer
}

// serviceRelay is the relay as the service runs it: prepare, then serve until
// the Service Control Manager cancels ctx. It returns errStartFailed when
// prepare failed, which has said why already.
//
// The service verbs drive the same code as run, the decision from 25 Aug:
// prepare and relay.Run, in both. Only the order around them differs.
func serviceRelay(args []string, stdout, stderr io.Writer, report eventReporter, st *started) func(context.Context) error {
	return func(ctx context.Context) error {
		r, log, logFile, _ := prepare(args, stdout, stderr, report)
		if r == nil {
			return errStartFailed
		}
		st.log, st.logFile = log, logFile

		// A stop asked for while prepare ran: the relay never serves, and a
		// started entry would come after the request to stop. Run still runs,
		// to close what prepare opened, and returns at once. Found by the
		// verifier on 21 Nov 2026.
		if ctx.Err() != nil {
			log.Info("stopped by the Service Control Manager before it was serving", "service", serviceName)
			return r.Run(ctx)
		}

		log.Info("started by the Service Control Manager", "service", serviceName)
		if report != nil {
			// A started entry is not decoration. Without it, an Event Log
			// showing nothing at all cannot be told apart from a service that
			// started, ran, and was stopped tidily — and those want opposite
			// responses.
			report(eventStarted, fmt.Sprintf("relaying, listening on %s",
				strings.Join(r.Addrs(), ", ")))
		}
		return r.Run(ctx)
	}
}

// reportProblems writes the count and then the problems themselves. The count
// is the point of the whole validator: it says at a glance whether one thing
// is wrong or eleven, before anyone starts reading.
func reportProblems(stderr io.Writer, path string, err error) {
	n := 1
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		n = len(joined.Unwrap())
	}

	word := "problems"
	if n == 1 {
		word = "problem"
	}

	fmt.Fprintf(stderr, "\n%s: %d %s\n%v\n", path, n, word, err)
}
