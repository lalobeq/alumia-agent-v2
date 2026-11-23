package main

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lalobeq/alumia-agent-v2/internal/config"
)

// exec runs the program in-process. Nothing here starts a subprocess or builds
// a binary: run takes its streams as arguments precisely so that its output
// and its exit code can be asserted on directly.
func exec(t *testing.T, args ...string) (code int, stdout, stderr string) {
	t.Helper()
	return execWith(t, context.Background(), args...)
}

// execStopped runs with a context that is already cancelled, which is what a
// delivered signal looks like from inside the program: run's wait returns at
// once instead of hanging the test on a program that is behaving correctly.
func execStopped(t *testing.T, args ...string) (code int, stdout, stderr string) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	return execWith(t, ctx, args...)
}

func execWith(t *testing.T, ctx context.Context, args ...string) (code int, stdout, stderr string) {
	t.Helper()
	var out, errs bytes.Buffer
	code = run(ctx, args, &out, &errs)
	return code, out.String(), errs.String()
}

func writeConfig(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "alumia.toml")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatalf("writing test config: %v", err)
	}
	return path
}

// goodConfig is a function rather than a constant because "run" now genuinely
// binds a socket.
//
// The old fixture said `listen = ":5000"`, which was harmless while cmdRun was
// a stub and became two problems the moment it was not: a socket on every
// interface of whatever machine the suite runs on, and port 5000 in
// particular — which on macOS belongs to Control Center, so the first real run
// failed with "address already in use" and blamed the wrong thing.
//
// Port zero cannot be used either, and correctly so: config.Validate rejects it
// because "any free port" is meaningless in a file an exporter has to be
// pointed at. So the port is picked here instead, from a socket opened and
// closed to find one nobody is using.
func goodConfig(t *testing.T) string {
	t.Helper()
	return fmt.Sprintf(`agent_id = "venue-oslo-01"

[[source]]
name = "start-finish"
listen = "127.0.0.1:%d"

[status]
listen = "127.0.0.1:%d"

[upload]
endpoint = "https://api.alumia.example/v1/passings"
api_key = "sk-PRETEND"
`, freePort(t), freePort(t))
}

// freePort returns a port nothing is listening on, by briefly listening on one.
// There is a race in principle — something else could take it in between — and
// in practice it is the standard way, and far better than a number in a
// constant that works on one machine.
func freePort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("finding a free port: %v", err)
	}
	defer ln.Close()
	return ln.Addr().(*net.TCPAddr).Port
}

// Exactly three, so the reported count means something.
const threeFaults = `agent_id = "venue-oslo-01"

[[source]]
name = "start-finish"
listen = ":5000"

[store]
retention_days = 0

[upload]
endpoint = "http://api.alumia.example/v1/passings"
api_key = "sk-PRETEND"

[log]
level = "chatty"
`

func TestNoArgumentsIsAFailure(t *testing.T) {
	// Printing usage and exiting 0 would make a bare invocation look like a
	// success to anything scripting this program.
	code, stdout, stderr := exec(t)

	if code != 1 {
		t.Errorf("exit = %d, want 1", code)
	}
	if stdout != "" {
		t.Errorf("stdout should be empty, got %q", stdout)
	}
	if !strings.Contains(stderr, "usage:") {
		t.Errorf("stderr should carry the usage, got %q", stderr)
	}
}

func TestHelpIsASuccessAndGoesToStdout(t *testing.T) {
	// Asked-for help is not an error, so it belongs on stdout and exits 0 --
	// the opposite of the case above, and the distinction a pipeline sees.
	code, stdout, stderr := exec(t, "help")

	if code != 0 {
		t.Errorf("exit = %d, want 0", code)
	}
	if !strings.Contains(stdout, "usage:") {
		t.Errorf("stdout should carry the usage, got %q", stdout)
	}
	if stderr != "" {
		t.Errorf("stderr should be empty, got %q", stderr)
	}
}

func TestUnknownSubcommandNamesWhatWasTyped(t *testing.T) {
	code, _, stderr := exec(t, "frobnicate")

	if code != 1 {
		t.Errorf("exit = %d, want 1", code)
	}
	if !strings.Contains(stderr, "frobnicate") {
		t.Errorf("stderr should quote what was typed, got %q", stderr)
	}
}

func TestAFlagBeforeTheSubcommandSaysSo(t *testing.T) {
	// Without the special case this reports `unknown subcommand "-config"`,
	// which sends someone looking for a typo in a word they never typed.
	code, _, stderr := exec(t, "-config", "x.toml", "validate")

	if code != 1 {
		t.Errorf("exit = %d, want 1", code)
	}
	if !strings.Contains(stderr, "Flags go after the subcommand") {
		t.Errorf("stderr should explain flag placement, got %q", stderr)
	}
}

func TestConfigFlagIsRequired(t *testing.T) {
	for _, verb := range []string{"run", "validate"} {
		t.Run(verb, func(t *testing.T) {
			code, stdout, stderr := exec(t, verb)

			if code != 1 {
				t.Errorf("exit = %d, want 1", code)
			}
			if stdout != "" {
				t.Errorf("stdout should be empty, got %q", stdout)
			}
			if !strings.Contains(stderr, "-config is required") {
				t.Errorf("stderr should name the flag, got %q", stderr)
			}
		})
	}
}

func TestAMissingFileNamesThePathThatWasTried(t *testing.T) {
	path := filepath.Join(t.TempDir(), "not-here.toml")
	code, stdout, stderr := exec(t, "validate", "-config", path)

	if code != 1 {
		t.Errorf("exit = %d, want 1", code)
	}
	if stdout != "" {
		t.Errorf("stdout should be empty when nothing could be read, got %q", stdout)
	}
	if !strings.Contains(stderr, path) {
		t.Errorf("stderr should name %s, got %q", path, stderr)
	}
}

func TestValidateAcceptsAGoodFile(t *testing.T) {
	t.Setenv("ALUMIA_UPLOAD_API_KEY", "")
	path := writeConfig(t, goodConfig(t))

	code, stdout, stderr := exec(t, "validate", "-config", path)

	if code != 0 {
		t.Errorf("exit = %d, want 0 (stderr: %s)", code, stderr)
	}
	if stderr != "" {
		t.Errorf("stderr should be empty for a valid file, got %q", stderr)
	}
	for _, want := range []string{"agent_id", "[upload]", "retention_days", "is valid."} {
		if !strings.Contains(stdout, want) {
			t.Errorf("stdout should contain %q, got:\n%s", want, stdout)
		}
	}
}

func TestValidateCountsTheProblemsAndKeepsThemOffStdout(t *testing.T) {
	t.Setenv("ALUMIA_UPLOAD_API_KEY", "")
	path := writeConfig(t, threeFaults)

	code, stdout, stderr := exec(t, "validate", "-config", path)

	if code != 1 {
		t.Errorf("exit = %d, want 1", code)
	}
	if !strings.Contains(stderr, "3 problems") {
		t.Errorf("stderr should report the count, got:\n%s", stderr)
	}
	for _, want := range []string{"store.retention_days", "upload.endpoint", "log.level"} {
		if !strings.Contains(stderr, want) {
			t.Errorf("stderr should name %s, got:\n%s", want, stderr)
		}
	}

	// The dump still goes to stdout: what was read is usually what explains
	// the fault, and a filled-in default is not visible in the file itself.
	if !strings.Contains(stdout, "retention_days") {
		t.Errorf("stdout should still carry the dump, got:\n%s", stdout)
	}
	// But the problems must not appear there, or a script capturing stdout
	// would treat a broken config as data.
	if strings.Contains(stdout, "3 problems") {
		t.Errorf("problems leaked onto stdout:\n%s", stdout)
	}
}

func TestRunRefusesToStartOnAnInvalidConfig(t *testing.T) {
	// Startup is validation time: someone is standing there who can fix the
	// file. Leniency starts once passings are arriving and nobody is watching.
	t.Setenv("ALUMIA_UPLOAD_API_KEY", "")
	path := writeConfig(t, threeFaults)

	code, _, stderr := exec(t, "run", "-config", path)

	if code != 1 {
		t.Errorf("exit = %d, want 1", code)
	}
	if !strings.Contains(stderr, "3 problems") {
		t.Errorf("stderr should report the problems, got:\n%s", stderr)
	}
}

func TestRunWaitsForASignalAndThenStops(t *testing.T) {
	t.Setenv("ALUMIA_UPLOAD_API_KEY", "")
	path := writeConfig(t, goodConfig(t))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var out, errs bytes.Buffer
	done := make(chan int, 1)
	go func() { done <- run(ctx, []string{"run", "-config", path}, &out, &errs) }()

	// It must not return on its own. Waiting a moment is a weak assertion, but
	// the failure it catches — run exiting the instant it is started — is not
	// a subtle one.
	select {
	case code := <-done:
		t.Fatalf("run returned %d without being asked to stop", code)
	case <-time.After(100 * time.Millisecond):
	}

	cancel() // what a delivered signal looks like from inside the program

	select {
	case code := <-done:
		if code != 0 {
			t.Errorf("exit = %d, want 0: a stop that was asked for is not a failure", code)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("run did not return after the context was cancelled")
	}

	// The buffers are read only after the receive above. The goroutine wrote
	// them, and that channel receive is what makes those writes visible here.
	for _, want := range []string{"relaying. listening on", "stopped"} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("stdout should contain %q, got:\n%s", want, out.String())
		}
	}
	// Not "stderr is empty" — the agent logs to it, and did not before there
	// was anything to log about. The claim worth keeping is that a run which
	// was asked to stop reports nothing wrong.
	if strings.Contains(errs.String(), "level=ERROR") {
		t.Errorf("errors were logged during a clean run:\n%s", errs.String())
	}
}

func TestTheAPIKeyReachesNeitherStream(t *testing.T) {
	// The end of the chain Secret exists for: whatever the type does
	// internally, this is the boundary where bytes actually leave the process.
	const fromFile = "sk-live-FILE-MUST-NOT-APPEAR"
	const fromEnv = "sk-live-ENV-MUST-NOT-APPEAR"

	body := strings.Replace(goodConfig(t), "sk-PRETEND", fromFile, 1)

	for _, verb := range []string{"run", "validate"} {
		t.Run(verb+", key from the file", func(t *testing.T) {
			t.Setenv("ALUMIA_UPLOAD_API_KEY", "")
			code, stdout, stderr := execStopped(t, verb, "-config", writeConfig(t, body))
			assertKeyAbsent(t, code, stdout, stderr, fromFile)
		})

		t.Run(verb+", key from the environment", func(t *testing.T) {
			t.Setenv("ALUMIA_UPLOAD_API_KEY", fromEnv)
			code, stdout, stderr := execStopped(t, verb, "-config", writeConfig(t, body))
			assertKeyAbsent(t, code, stdout, stderr, fromEnv)
		})
	}
}

// assertKeyAbsent checks that a key is missing from output that was actually
// produced. Checking absence alone would pass a run that printed nothing at
// all -- a config that failed to load leaks no key either, and proves nothing.
func assertKeyAbsent(t *testing.T, code int, stdout, stderr, key string) {
	t.Helper()

	if code != 0 {
		t.Fatalf("exit = %d, want 0; there would be no dump to inspect (stderr: %s)", code, stderr)
	}
	// The leak is checked before the guard, so a run that actually leaks says
	// so rather than complaining that it could not find a placeholder.
	if strings.Contains(stdout, key) || strings.Contains(stderr, key) {
		t.Errorf("the key left the process:\nstdout:\n%s\nstderr:\n%s", stdout, stderr)
		return
	}
	if !strings.Contains(stdout, "[redacted]") {
		t.Errorf("stdout has no redacted key in it, so this proves nothing:\n%s", stdout)
	}
}

// The configuration dump has to reach the log file. It went only to stdout,
// before the logger existed, and a Windows service has no stdout, so what the
// agent read was recorded nowhere anybody could find it. Found by the verifier
// on 20 Nov 2026.
func TestRunWritesWhatItLoadedToTheLogFile(t *testing.T) {
	t.Setenv("ALUMIA_UPLOAD_API_KEY", "")
	path := writeConfig(t, goodConfig(t)+"\n[log]\nfile = 'relay.log'\n")
	if code, _, stderr := execStopped(t, "run", "-config", path); code != 0 {
		t.Fatalf("run = %d, want 0; stderr:\n%s", code, stderr)
	}
	logged, err := os.ReadFile(filepath.Join(filepath.Dir(path), "relay.log"))
	if err != nil {
		t.Fatalf("reading the log file: %v", err)
	}
	for _, want := range []string{"retention_days", "venue-oslo-01", "[redacted]"} {
		if !strings.Contains(string(logged), want) {
			t.Errorf("the log file does not show %q from the configuration:\n%s", want, logged)
		}
	}
	if strings.Contains(string(logged), "sk-PRETEND") {
		t.Errorf("the log file shows the API key:\n%s", logged)
	}
}

// A log.file naming the folder that holds the outbox passed validation. The
// first log line, the config dump, is written before the outbox is opened, and
// the rotation library, unable to append to a folder, renamed the folder to a
// backup name and made a file in its place: the agent could not open its
// outbox, then or at any start after, until somebody moved the folder back by
// hand. Now run refuses the config before anything is written. The layout is
// the one windows-setup.html documents. Found by the verifier on 22 Nov 2026.
func TestALogFileNamingTheOutboxFolderIsRefusedBeforeAnythingMoves(t *testing.T) {
	t.Setenv(config.EnvAPIKey, "")
	root := t.TempDir()
	prog := filepath.Join(root, "Alumia")
	data := filepath.Join(root, "ProgramData", "Alumia")
	for _, d := range []string{prog, data} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	cfgPath := filepath.Join(prog, "alumia.toml")
	base := goodConfig(t) + "\n[store]\npath = '" + filepath.Join(data, "outbox.db") + "'\n"

	// A first run with a proper log file, so the outbox exists.
	writeFile(t, cfgPath, base+"\n[log]\nfile = '"+filepath.Join(data, "relay.log")+"'\n")
	if code, _, stderr := execStopped(t, "run", "-config", cfgPath); code != 0 {
		t.Fatalf("first run = %d: %s", code, stderr)
	}

	// Then log.file names the folder the log was meant to go in.
	writeFile(t, cfgPath, base+"\n[log]\nfile = '"+data+"'\n")
	code, _, stderr := execStopped(t, "run", "-config", cfgPath)
	if code == 0 {
		t.Errorf("run started with log.file naming the outbox's folder")
	}
	if !strings.Contains(stderr, "log.file") {
		t.Errorf("the refusal does not name log.file: %s", stderr)
	}
	if fi, err := os.Stat(data); err != nil || !fi.IsDir() {
		moved, _ := filepath.Glob(data + "-*")
		t.Errorf("the outbox's folder %s is no longer a folder (%v); moved to %v", data, err, moved)
	}
	if _, err := os.Stat(filepath.Join(data, "outbox.db")); err != nil {
		t.Errorf("the outbox is not where store.path says: %v", err)
	}
}
