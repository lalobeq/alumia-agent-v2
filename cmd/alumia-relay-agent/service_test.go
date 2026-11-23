package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/lalobeq/alumia-agent-v2/internal/config"
)

func writeFile(t *testing.T, path, body string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatalf("writing %s: %v", path, err)
	}
}

func serviceCmd(t *testing.T, args ...string) (code int, stdout, stderr string) {
	t.Helper()
	var out, errs strings.Builder
	code = cmdService(context.Background(), args, &out, &errs)
	return code, out.String(), errs.String()
}

// The surface exists on every platform, and on the wrong one it says so.
//
// Leaving the verbs out elsewhere would make the command line a different shape
// depending on where it runs: "service help" would be a mystery on the machine
// somebody develops on, and the documentation would describe a program they
// cannot try.
func TestServiceVerbsExistEverywhereAndExplainThemselves(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("this is about what the other platforms say")
	}

	for _, verb := range []string{"start", "stop", "remove", "status"} {
		code, _, errs := serviceCmd(t, verb)
		if code == 0 {
			t.Errorf("service %s succeeded on %s", verb, runtime.GOOS)
		}
		if !strings.Contains(errs, "Windows") {
			t.Errorf("service %s: the refusal does not say why: %q", verb, errs)
		}
		// And it says what to do instead, on the machine somebody is actually
		// sitting at.
		if !strings.Contains(errs, "alumia-relay-agent run") {
			t.Errorf("service %s: no alternative offered: %q", verb, errs)
		}
	}
}

func TestServiceHelpIsASuccessAndGoesToStdout(t *testing.T) {
	for _, verb := range []string{"help", "-h", "--help"} {
		code, out, errs := serviceCmd(t, verb)
		if code != 0 {
			t.Errorf("service %s exited %d", verb, code)
		}
		if !strings.Contains(out, "service install") {
			t.Errorf("service %s printed no usage to stdout: %q", verb, out)
		}
		if errs != "" {
			t.Errorf("service %s wrote to stderr: %q", verb, errs)
		}
	}
}

func TestNoVerbIsAUsageError(t *testing.T) {
	code, out, errs := serviceCmd(t)
	if code == 0 {
		t.Errorf("exit 0 with no verb")
	}
	if out != "" {
		t.Errorf("usage went to stdout on an error: %q", out)
	}
	if !strings.Contains(errs, "service install") {
		t.Errorf("stderr does not show what the verbs are: %q", errs)
	}
}

// Somebody typing this knows exactly what they want, and the useful answer is
// the word that does it rather than a list to search.
func TestUninstallIsNamedRatherThanGuessedAt(t *testing.T) {
	for _, verb := range []string{"uninstall", "delete"} {
		code, _, errs := serviceCmd(t, verb)
		if code == 0 {
			t.Errorf("service %s exited 0", verb)
		}
		if !strings.Contains(errs, "service remove") {
			t.Errorf("service %s does not name the word that works: %q", verb, errs)
		}
		// Not merely the usage, which also contains those words. This test
		// passed with the case deleted, because falling through to the default
		// prints the whole list and the list mentions remove — proving that a
		// verb was rejected and nothing about it being answered.
		if !strings.Contains(errs, "is not a verb here") {
			t.Errorf("service %s got the generic usage rather than an answer: %q", verb, errs)
		}
		if strings.Contains(errs, "service install") {
			t.Errorf("service %s printed the whole usage instead of the one word: %q", verb, errs)
		}
	}
}

func TestAnUnknownVerbShowsTheVerbs(t *testing.T) {
	code, _, errs := serviceCmd(t, "frobnicate")
	if code == 0 {
		t.Errorf("exit 0 on an unknown verb")
	}
	if !strings.Contains(errs, "frobnicate") {
		t.Errorf("stderr does not quote what was typed: %q", errs)
	}
	if !strings.Contains(errs, "service status") {
		t.Errorf("stderr does not list the verbs: %q", errs)
	}
}

// install refuses before it registers anything. A service that cannot start is
// the worst of both: Windows reports a failure with a number, and the thing
// that would have explained it never ran.
func TestInstallValidatesBeforeItRegistersAnything(t *testing.T) {
	code, _, errs := serviceCmd(t, "install")
	if code == 0 || !strings.Contains(errs, "-config is required") {
		t.Errorf("install without -config: exit %d, stderr %q", code, errs)
	}

	missing := filepath.Join(t.TempDir(), "nope.toml")
	code, _, errs = serviceCmd(t, "install", "-config", missing)
	if code == 0 {
		t.Errorf("install accepted a config file that is not there")
	}
	if !strings.Contains(errs, missing) {
		t.Errorf("the error does not name the path tried: %q", errs)
	}

	// A file that is there and is wrong is reported as a config problem, with
	// the count — the same report `validate` gives, because it is the same
	// question and somebody should not have to learn it twice.
	bad := filepath.Join(t.TempDir(), "alumia.toml")
	writeFile(t, bad, "agent_id = \"\"\n")
	code, _, errs = serviceCmd(t, "install", "-config", bad)
	if code == 0 {
		t.Errorf("install accepted a config that does not validate")
	}
	if !strings.Contains(errs, "problem") {
		t.Errorf("the refusal is not the validator's report: %q", errs)
	}
}

// The service runs with its working directory set to C:\Windows\System32, so a
// relative path installed today is a service that cannot find its
// configuration tomorrow — and the error names a directory nobody typed.
func TestInstallStoresAnAbsolutePath(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("the refusal below is the non-Windows one")
	}

	dir := t.TempDir()
	path := filepath.Join(dir, "alumia.toml")
	// With a log file, or the newer refusal fires before the path is reported.
	writeFile(t, path, goodConfig(t)+"\n[log]\nfile = \"relay.log\"\n")

	// Run from inside the directory, so a path that was not resolved would
	// still find the file and every other assertion would pass.
	cwd, err := os.Getwd()
	if err != nil {
		t.Fatalf("getwd: %v", err)
	}
	if err := os.Chdir(dir); err != nil {
		t.Fatalf("chdir: %v", err)
	}
	defer os.Chdir(cwd)

	code, out, errs := serviceCmd(t, "install", "-config", "alumia.toml")
	if code == 0 {
		t.Fatalf("install succeeded on %s", runtime.GOOS)
	}
	if !strings.Contains(errs, "Windows") {
		t.Errorf("it failed before reaching the platform: %q", errs)
	}

	// The path it says it is registering has to be absolute, or the service
	// would look for it in C:\Windows\System32.
	if !strings.Contains(out, "registering") {
		t.Fatalf("nothing was reported before the attempt: %q", out)
	}
	for _, line := range strings.Split(out, "\n") {
		if !strings.HasPrefix(line, "registering") {
			continue
		}
		got := line[strings.LastIndex(line, " ")+1:]
		if !filepath.IsAbs(got) {
			t.Errorf("registering a relative path %q; the service would look in System32", got)
		}
	}
}

// The half of `service status` that can be exercised on a machine without a
// Service Control Manager. The other half — asking Windows — cannot be, and
// that is why this is a function of its own.
func TestStatusExitSaysWhetherItIsRunning(t *testing.T) {
	if got := statusExit("running"); got != 0 {
		t.Errorf("running exited %d, want 0", got)
	}
	if got := statusExit("Running"); got != 0 {
		t.Errorf("the state's case decided the exit code: got %d", got)
	}
	for _, state := range []string{"stopped", "starting", "stopping", "paused", "state 9"} {
		if got := statusExit(state); got == 0 {
			t.Errorf("%q exited 0; only running should", state)
		}
	}
}

// The lifecycle owner changes; the program does not.
//
// On anything but Windows, runningAsService is false and cmdRun takes the
// foreground path — which is what lets one function serve both, and what makes
// every test in this package about the real code path rather than a
// development-only one.
func TestTheForegroundPathIsTheOnlyOneOffWindows(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("on Windows this depends on how the process was started")
	}
	if runningAsService() {
		t.Fatalf("runningAsService is true on %s", runtime.GOOS)
	}
}

// recorder is somewhere for the Event Log entries to go on a machine that has
// no Event Log.
type recorder struct {
	ids  []uint32
	msgs []string
}

func (r *recorder) report(id uint32, msg string) {
	r.ids = append(r.ids, id)
	r.msgs = append(r.msgs, msg)
}

// A start-up failure has to reach both places, and neither is redundant.
// stderr is what a person at a terminal reads; the Event Log is all a service
// has, because it has no console, its log file is not open and its status page
// is not bound.
func TestAStartupFailureGoesToBothPlaces(t *testing.T) {
	var errs strings.Builder
	rec := &recorder{}

	code := startupFailure(&errs, rec.report, "%s: %v", "alumia.toml", errors.New("port in use"))

	if code != 1 {
		t.Errorf("exit %d, want 1", code)
	}
	if !strings.Contains(errs.String(), "port in use") {
		t.Errorf("stderr does not carry the reason: %q", errs.String())
	}
	if len(rec.msgs) != 1 {
		t.Fatalf("%d event log entries, want 1", len(rec.msgs))
	}
	if !strings.Contains(rec.msgs[0], "port in use") {
		t.Errorf("the event log entry does not carry the reason: %q", rec.msgs[0])
	}
	if !strings.Contains(rec.msgs[0], "alumia.toml") {
		t.Errorf("the entry does not say which file: %q", rec.msgs[0])
	}
	if rec.ids[0] != eventStartFailed {
		t.Errorf("event id %d, want %d", rec.ids[0], eventStartFailed)
	}
}

// A nil reporter is a foreground run, or any platform that has no Event Log.
// It must still say everything it would have said, on the stream a person is
// looking at.
func TestWithNoEventLogTheFailureStillReachesStderr(t *testing.T) {
	var errs strings.Builder
	code := startupFailure(&errs, nil, "the disk is full")
	if code != 1 {
		t.Errorf("exit %d, want 1", code)
	}
	if !strings.Contains(errs.String(), "the disk is full") {
		t.Errorf("stderr: %q", errs.String())
	}
}

// The ids are fixed because somebody will write one into a monitoring rule and
// expect it to keep working. Distinct, because a filter that cannot tell a
// start from a failure is not a filter.
func TestTheEventIdsAreDistinctAndFixed(t *testing.T) {
	// Built at runtime rather than as a map literal: duplicate constant keys
	// in a literal are a compile error, so the test would not run at all
	// rather than failing — and a break that will not compile is a break
	// nobody can measure.
	named := []struct {
		id   uint32
		name string
	}{
		{eventStartFailed, "start failed"},
		{eventStarted, "started"},
		{eventStopped, "stopped"},
		{eventDiedAlone, "died alone"},
	}
	seen := map[uint32]string{}
	for _, n := range named {
		if other, dup := seen[n.id]; dup {
			t.Errorf("%s and %s are both event id %d", other, n.name, n.id)
		}
		seen[n.id] = n.name
	}
	if eventStartFailed != 1 || eventStarted != 2 || eventStopped != 3 || eventDiedAlone != 4 {
		t.Errorf("the ids moved: %d %d %d %d",
			eventStartFailed, eventStarted, eventStopped, eventDiedAlone)
	}
}

// Off Windows there is nothing to register, and saying so with an error would
// make `service install` fail on a machine where the rest of it is only ever
// going to refuse anyway.
func TestRegisteringTheSourceIsANoOpOffWindows(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("there it does something")
	}
	if err := registerEventSource("whatever"); err != nil {
		t.Errorf("registerEventSource: %v", err)
	}
	if err := removeEventSource("whatever"); err != nil {
		t.Errorf("removeEventSource: %v", err)
	}
	if r, _ := eventLogReporter("whatever"); r != nil {
		t.Errorf("a reporter was produced on %s", runtime.GOOS)
	}
}

// A service with no log file is a program nobody can debug: no console, so
// everything between "started" and "stopped" goes to a stderr that does not
// exist. Refused at install rather than at validate time, because `run` in a
// terminal is perfectly usable without one and only an install knows a service
// is being made.
func TestInstallRefusesAServiceWithNowhereToLog(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "alumia.toml")
	writeFile(t, path, goodConfig(t)) // no [log] file

	code, _, errs := serviceCmd(t, "install", "-config", path)
	if code == 0 {
		t.Fatal("install accepted a service with no log file")
	}
	if !strings.Contains(errs, "log.file") {
		t.Errorf("the refusal does not name the setting: %q", errs)
	}
	if !strings.Contains(errs, "no console") {
		t.Errorf("the refusal does not say why it matters: %q", errs)
	}
	// And it shows what to write, because somebody reading this at a venue
	// should not have to go and find the documentation.
	if !strings.Contains(errs, "[log]") {
		t.Errorf("the refusal does not show the setting: %q", errs)
	}
}

// And with one, it gets past that check to the platform.
func TestInstallAcceptsAConfigWithALogFile(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("the refusal below is the non-Windows one")
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "alumia.toml")
	writeFile(t, path, goodConfig(t)+"\n[log]\nfile = \"relay.log\"\n")

	_, _, errs := serviceCmd(t, "install", "-config", path)
	if strings.Contains(errs, "log.file") {
		t.Errorf("it still complained about the log file: %q", errs)
	}
	if !strings.Contains(errs, "Windows") {
		t.Errorf("it stopped before reaching the platform: %q", errs)
	}
}

// install checks the configuration in the installer's own environment, and the
// service does not run in it: Windows starts it as LocalSystem, with the
// machine's environment and nothing from the session that installed it. A key
// that only the installing shell had passed here and was missing at every
// start, and the Event Log then advised setting the variable that had been set.
// Found by the verifier, 20 Nov 2026.
func TestInstallRefusesAKeyOnlyTheInstallerHas(t *testing.T) {
	const key = "sk-only-in-this-shell"
	t.Setenv(config.EnvAPIKey, key)
	dir := t.TempDir()
	path := filepath.Join(dir, "alumia.toml")
	body := strings.Replace(goodConfig(t), "api_key = \"sk-PRETEND\"\n", "", 1)
	writeFile(t, path, body+"\n[log]\nfile = \"relay.log\"\n")

	code, out, errs := serviceCmd(t, "install", "-config", path)
	if code == 0 || strings.Contains(out, "registering") {
		t.Fatalf("install went on with a key the service will not have.\nstdout: %s\nstderr: %s", out, errs)
	}
	if !strings.Contains(errs, "api_key") || !strings.Contains(errs, config.EnvAPIKey) {
		t.Errorf("the refusal does not name the setting and the variable: %q", errs)
	}
	if strings.Contains(out+errs, key) {
		t.Errorf("the refusal shows the key")
	}
}

// When the shell's key replaced one in the file, install checked the shell's
// key and said nothing, but the service will run with the file's, which may be
// the stale one the variable was set to replace. It says so now, and goes on:
// the file's key may well be right. Found by the verifier on 22 Nov 2026.
// Skipped on Windows, where it would really install a service.
func TestInstallSaysTheServiceWillUseTheFilesKey(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("this would really install a service on Windows")
	}
	const key = "sk-NEW-FROM-SHELL"
	t.Setenv(config.EnvAPIKey, key)
	dir := t.TempDir()
	path := filepath.Join(dir, "alumia.toml")
	writeFile(t, path, goodConfig(t)+"\n[log]\nfile = \"relay.log\"\n")

	_, out, errs := serviceCmd(t, "install", "-config", path)
	if !strings.Contains(out, "registering") {
		t.Fatalf("install stopped before registering:\nstdout: %s\nstderr: %s", out, errs)
	}
	if !strings.Contains(errs, config.EnvAPIKey) || !strings.Contains(errs, "in the file") {
		t.Errorf("install did not say the service will use the key in the file, not %s:\n%s", config.EnvAPIKey, errs)
	}
	if strings.Contains(out+errs, key) {
		t.Errorf("the warning shows the key")
	}
}

// A service prepares inside the service, after it has connected to Windows,
// so that a failure to start is a service that stopped with exit code 1, which
// Windows restarts. Prepared before connecting, as it was until CI on Windows
// showed it on 20 Nov 2026, the same failure was a start that never answered,
// and Windows did not restart it. serviceRelay is that inside part, and needs
// no Windows to run.
func TestAServiceThatCannotStartSaysSoOnceAndFails(t *testing.T) {
	taken, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer taken.Close()

	dir := t.TempDir()
	path := filepath.Join(dir, "alumia.toml")
	writeFile(t, path, fmt.Sprintf(`agent_id = "venue-oslo-01"

[[source]]
name = "start-finish"
listen = %q

[status]
listen = ""

[upload]
endpoint = "https://api.alumia.example/v1/passings"
api_key = "sk-PRETEND"

[log]
file = "relay.log"
`, taken.Addr().String()))

	var rec recorder
	var st started
	err = serviceRelay([]string{"-config", path}, io.Discard, io.Discard, rec.report, &st)(context.Background())
	if !errors.Is(err, errStartFailed) {
		t.Fatalf("serviceRelay = %v, want errStartFailed", err)
	}
	if len(rec.ids) != 1 || rec.ids[0] != eventStartFailed {
		t.Errorf("Event Log entries %v, want one id %d", rec.ids, eventStartFailed)
	}
	if st.log != nil || st.logFile != nil {
		t.Errorf("a relay that never started handed back a log to use")
	}
	if b, _ := os.ReadFile(filepath.Join(dir, "relay.log")); !strings.Contains(string(b), "could not start") {
		t.Errorf("the log file does not say why it could not start:\n%s", b)
	}

	// A configuration that does not validate fails the same way, with its
	// problems in the one entry.
	invalid := filepath.Join(dir, "invalid.toml")
	writeFile(t, invalid, strings.Replace(goodConfig(t), `agent_id = "venue-oslo-01"`, "", 1))
	rec = recorder{}
	err = serviceRelay([]string{"-config", invalid}, io.Discard, io.Discard, rec.report, &st)(context.Background())
	if !errors.Is(err, errStartFailed) {
		t.Fatalf("serviceRelay on an invalid config = %v, want errStartFailed", err)
	}
	if len(rec.ids) != 1 || rec.ids[0] != eventStartFailed || !strings.Contains(rec.msgs[0], "agent_id") {
		t.Errorf("Event Log entries %v %q, want one id %d naming agent_id", rec.ids, rec.msgs, eventStartFailed)
	}
}

// And with a configuration that works, it says started, serves until the
// context ends, and hands back the log it opened for the stop to be logged to.
func TestAServiceThatStartsServesUntilAsked(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "alumia.toml")
	writeFile(t, path, goodConfig(t)+"\n[log]\nfile = \"relay.log\"\n")

	ids := make(chan uint32, 8)
	report := func(id uint32, _ string) { ids <- id }
	var st started
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- serviceRelay([]string{"-config", path}, io.Discard, io.Discard, report, &st)(ctx) }()

	select {
	case id := <-ids:
		if id != eventStarted {
			t.Fatalf("first Event Log entry is id %d, want %d", id, eventStarted)
		}
	case err := <-done:
		t.Fatalf("returned before starting: %v", err)
	case <-time.After(10 * time.Second):
		t.Fatal("no started entry")
	}
	cancel()
	if err := <-done; err != nil {
		t.Errorf("an asked-for stop returned %v", err)
	}
	if st.log == nil || st.logFile == nil {
		t.Fatalf("the log it opened was not handed back")
	}
	st.logFile.Close()
}

// A stop asked for while the service was still preparing: the relay never
// served, and the Event Log said "relaying" after Windows had asked it to stop.
// Found by the verifier on 21 Nov 2026. It says nothing about starting, and
// comes back at once; cmdRunAsService then says stopped.
func TestAStopDuringStartUpIsNotReportedAsStarted(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "alumia.toml")
	writeFile(t, path, goodConfig(t)+"\n[log]\nfile = \"relay.log\"\n")

	ids := make(chan uint32, 8)
	report := func(id uint32, _ string) { ids <- id }
	var st started
	ctx, cancel := context.WithCancel(context.Background())
	cancel() // before prepare has finished, since it has not begun
	done := make(chan error, 1)
	go func() { done <- serviceRelay([]string{"-config", path}, io.Discard, io.Discard, report, &st)(ctx) }()

	select {
	case err := <-done:
		if err != nil {
			t.Errorf("a stop during start-up returned %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("a relay stopped before it was serving had not returned after 10s")
	}
	close(ids)
	for id := range ids {
		if id == eventStarted {
			t.Errorf("the Event Log says started, after the stop was asked for")
		}
	}
	if st.logFile != nil {
		st.logFile.Close()
	}
}
