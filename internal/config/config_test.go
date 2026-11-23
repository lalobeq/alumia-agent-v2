package config

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"testing"
	"time"
)

// writeConfig puts body in a fresh temporary directory and returns the path.
// A directory per test matters more than it looks: Load resolves relative
// paths against the config file's directory, so tests that shared one would
// stop proving that.
func writeConfig(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "alumia.toml")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatalf("writing test config: %v", err)
	}
	return path
}

// problems unwraps whatever errors.Join produced into the individual errors.
//
// Counting lines of err.Error() would pass today and start lying the first
// time a message contains a newline. The joined error implements
// Unwrap() []error, and that is the only account of how many problems were
// found that cannot drift from the truth.
func problems(t *testing.T, err error) []error {
	t.Helper()
	if err == nil {
		return nil
	}
	joined, ok := err.(interface{ Unwrap() []error })
	if !ok {
		return []error{err}
	}
	return joined.Unwrap()
}

// mentions reports whether any problem names key.
//
// Tests assert on the key an operator has to go and fix, never on the wording
// around it. Pinning exact prose turns every improvement to a message into a
// test failure, and messages then stop being improved.
func mentions(errs []error, key string) bool {
	for _, e := range errs {
		if strings.Contains(e.Error(), key) {
			return true
		}
	}
	return false
}

// equal reports a mismatch and keeps going. Generic so one helper covers ints,
// strings, Durations and keySource without a conversion at every call site;
// comparable is the constraint because == is all it needs.
func equal[T comparable](t *testing.T, name string, got, want T) {
	t.Helper()
	if got != want {
		t.Errorf("%s = %v, want %v", name, got, want)
	}
}

// The smallest config that validates. Everything absent from it is supplied by
// Defaults, so this file is also the list of what a venue genuinely must write.
const minimalConfig = `agent_id = "venue-oslo-01"

[[source]]
name = "start-finish"
listen = ":5000"

[upload]
endpoint = "https://api.alumia.example/v1/passings"
api_key = "sk-PRETEND"
`

func TestValidateAcceptsTheMinimalConfig(t *testing.T) {
	// Forced empty rather than left alone: otherwise this test reads whatever
	// the developer happens to have exported and passes or fails accordingly.
	t.Setenv(EnvAPIKey, "")

	cfg, err := Load(writeConfig(t, minimalConfig))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("minimal config should validate clean, got:\n%v", err)
	}
}

// Three faults, deliberately one per validator: the source loop in
// Config.Validate, Store.validate and Log.validate. A file whose faults all sit
// in one section would not show that the results are joined across sections.
const threeFaults = `agent_id = "venue-oslo-01"

[[source]]
name = "start-finish"
listen = ":5000"

[[source]]
name = "start-finish"
listen = ":5001"

[store]
retention_days = 0

[upload]
endpoint = "https://api.alumia.example/v1/passings"
api_key = "sk-PRETEND"

[log]
level = "chatty"
`

func TestValidateReportsEveryFaultAtOnce(t *testing.T) {
	t.Setenv(EnvAPIKey, "")

	cfg, err := Load(writeConfig(t, threeFaults))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}

	errs := problems(t, cfg.Validate())
	want := []string{`source "start-finish"`, "store.retention_days", "log.level"}

	if len(errs) != len(want) {
		t.Errorf("got %d problems, want %d", len(errs), len(want))
		for _, e := range errs {
			t.Errorf("  - %v", e)
		}
	}
	for _, key := range want {
		if !mentions(errs, key) {
			t.Errorf("no problem mentions %s", key)
		}
	}
}

// ---------------------------------------------------------------- Load ----
//
// Each case writes its config out in full rather than appending to a shared
// base. TOML rejects a table defined twice, so a base carrying [upload] cannot
// be extended with more [upload] keys — and a test that fails for that reason
// is a test that stopped checking what it claims to check.

func TestLoadKeepsDefaultsForAbsentKeys(t *testing.T) {
	t.Setenv(EnvAPIKey, "")

	cfg, err := Load(writeConfig(t, minimalConfig))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}

	equal(t, "store.retention_days", cfg.Store.RetentionDays, 14)
	equal(t, "upload.batch_max_events", cfg.Upload.BatchMaxEvents, 200)
	equal(t, "upload.timeout", cfg.Upload.Timeout, Duration(15*time.Second))
	equal(t, "upload.retry_max", cfg.Upload.RetryMax, Duration(60*time.Second))
	equal(t, "feed.idle_timeout", cfg.Feed.IdleTimeout, Duration(3*time.Minute))
	equal(t, "status.listen", cfg.Status.Listen, "127.0.0.1:8090")
	equal(t, "log.level", cfg.Log.Level, "info")
	equal(t, "log.keep", cfg.Log.Keep, 5)
}

func TestLoadFileOverridesDefaults(t *testing.T) {
	t.Setenv(EnvAPIKey, "")

	cfg, err := Load(writeConfig(t, `agent_id = "venue-oslo-01"

[[source]]
name = "start-finish"
listen = ":5000"

[store]
retention_days = 30

[upload]
endpoint = "https://api.alumia.example/v1/passings"
api_key = "sk-PRETEND"
timeout = "45s"

[log]
level = "debug"
`))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}

	equal(t, "store.retention_days", cfg.Store.RetentionDays, 30)
	equal(t, "upload.timeout", cfg.Upload.Timeout, Duration(45*time.Second))
	equal(t, "log.level", cfg.Log.Level, "debug")

	// Untouched keys keep their defaults rather than going to the zero value.
	equal(t, "upload.retry_max", cfg.Upload.RetryMax, Duration(60*time.Second))
}

func TestLoadResolvesRelativePathsAgainstTheConfigFile(t *testing.T) {
	t.Setenv(EnvAPIKey, "")

	path := writeConfig(t, `agent_id = "venue-oslo-01"

[[source]]
name = "start-finish"
listen = ":5000"

[store]
path = "agent.db"

[upload]
endpoint = "https://api.alumia.example/v1/passings"
api_key = "sk-PRETEND"

[log]
file = "agent.log"
`)
	dir := filepath.Dir(path)

	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}

	equal(t, "store.path", cfg.Store.Path, filepath.Join(dir, "agent.db"))
	equal(t, "log.file", cfg.Log.File, filepath.Join(dir, "agent.log"))

	// The assertions above would also pass if resolution moved to the working
	// directory and the working directory happened to be the config's. It is
	// not — go test runs in the package directory — so say so explicitly. This
	// is the case the Windows service manager creates by starting processes in
	// C:\Windows\System32.
	wd, err := os.Getwd()
	if err != nil {
		t.Fatalf("Getwd: %v", err)
	}
	if strings.HasPrefix(cfg.Store.Path, wd) {
		t.Errorf("store.path resolved against the working directory %s: %s", wd, cfg.Store.Path)
	}
}

func TestLoadLeavesAbsolutePathsAlone(t *testing.T) {
	t.Setenv(EnvAPIKey, "")

	elsewhere := filepath.Join(t.TempDir(), "elsewhere.db")
	cfg, err := Load(writeConfig(t, fmt.Sprintf(`agent_id = "venue-oslo-01"

[[source]]
name = "start-finish"
listen = ":5000"

[store]
path = %q

[upload]
endpoint = "https://api.alumia.example/v1/passings"
api_key = "sk-PRETEND"
`, elsewhere)))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}

	equal(t, "store.path", cfg.Store.Path, elsewhere)
}

func TestLoadEnvironmentOverridesTheFileKey(t *testing.T) {
	t.Setenv(EnvAPIKey, "sk-FROM-ENV")

	cfg, err := Load(writeConfig(t, minimalConfig))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}

	equal(t, "api key", cfg.Upload.APIKey.Reveal(), "sk-FROM-ENV")
	equal(t, "api key source", cfg.apiKeySource, keyFromEnvOverFile)
}

func TestLoadEmptyEnvironmentLeavesTheFileKey(t *testing.T) {
	// An exported-but-empty variable must not wipe out the file's key. It is a
	// separate state from unset only to the shell; to this program both are
	// "nothing supplied", and clobbering on either would strip a working key
	// from an agent whose environment was merely declared.
	t.Setenv(EnvAPIKey, "")

	cfg, err := Load(writeConfig(t, minimalConfig))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}

	equal(t, "api key", cfg.Upload.APIKey.Reveal(), "sk-PRETEND")
	equal(t, "api key source", cfg.apiKeySource, keyFromFile)
}

func TestLoadRejectsBadFiles(t *testing.T) {
	t.Setenv(EnvAPIKey, "")

	cases := []struct {
		name   string
		body   string
		wantIn []string
	}{
		{
			name: "every unknown key is named, not only the first",
			body: `agent_id = "venue-oslo-01"

[[source]]
name = "start-finish"
listen = ":5000"

[store]
retention_dayz = 7
rotate = true

[upload]
endpoint = "https://api.alumia.example/v1/passings"
api_key = "sk-PRETEND"
`,
			wantIn: []string{"retention_dayz", "rotate"},
		},
		{
			name: "a duration that is not a duration",
			body: `agent_id = "venue-oslo-01"

[[source]]
name = "start-finish"
listen = ":5000"

[upload]
endpoint = "https://api.alumia.example/v1/passings"
api_key = "sk-PRETEND"
timeout = "quickly"
`,
			wantIn: []string{"timeout", "quickly"},
		},
		{
			name:   "malformed TOML names the file",
			body:   "agent_id =\n",
			wantIn: []string{"alumia.toml"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Load(writeConfig(t, tc.body))
			if err == nil {
				t.Fatal("expected an error, got nil")
			}
			for _, want := range tc.wantIn {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("error should mention %q, got: %v", want, err)
				}
			}
		})
	}
}

func TestLoadMissingFileNamesTheAbsolutePath(t *testing.T) {
	// The decision this defends: every error names the exact absolute path
	// that was tried, which is the difference between a five-second fix and a
	// phone call from a venue.
	path := filepath.Join(t.TempDir(), "not-here.toml")

	if _, err := Load(path); err == nil {
		t.Fatal("expected an error, got nil")
	} else if !strings.Contains(err.Error(), path) {
		t.Errorf("error should name %s, got: %v", path, err)
	}
}

// -------------------------------------------------------------- Secret ----

const testKey = "sk-live-DO-NOT-LOG-ME"

func TestSecretStaysOutOfEveryFormattingPath(t *testing.T) {
	cfg := Defaults()
	cfg.AgentID = "venue-oslo-01"
	cfg.Sources = []Source{{Name: "start-finish", Listen: ":5000"}}
	cfg.Upload.Endpoint = "https://api.alumia.example/v1/passings"
	cfg.Upload.APIKey = Secret(testKey)

	asJSON, err := json.Marshal(cfg)
	if err != nil {
		t.Fatalf("json.Marshal: %v", err)
	}

	var slogText, slogJSON bytes.Buffer
	slog.New(slog.NewTextHandler(&slogText, nil)).Info("config", "upload", cfg.Upload)
	slog.New(slog.NewJSONHandler(&slogJSON, nil)).Info("config", "upload", cfg.Upload)

	// A slice, not a map, for the same reason the production code uses one:
	// map iteration order is randomised, and failure output that reorders
	// between runs is harder to read than it needs to be.
	paths := []struct {
		where string
		out   string
	}{
		{"%v", fmt.Sprintf("%v", cfg.Upload.APIKey)},
		{"%s", fmt.Sprintf("%s", cfg.Upload.APIKey)},
		{"%q", fmt.Sprintf("%q", cfg.Upload.APIKey)},
		{"%v of Config", fmt.Sprintf("%v", cfg)},
		{"%+v of Config", fmt.Sprintf("%+v", cfg)},
		{"json.Marshal", string(asJSON)},
		{"slog text handler", slogText.String()},
		{"slog JSON handler", slogJSON.String()},
		{"Redacted()", cfg.Redacted()},
	}

	for _, p := range paths {
		// The load-bearing assertion is that the key is absent. Checking only
		// for "[redacted]" would pass a rendering that printed both.
		if strings.Contains(p.out, testKey) {
			t.Errorf("%s leaked the key: %s", p.where, p.out)
		}
		if !strings.Contains(p.out, "[redacted]") {
			t.Errorf("%s did not redact: %s", p.where, p.out)
		}
	}
}

func TestSecretEmptyReadsAsNotSet(t *testing.T) {
	// Absent and hidden are different facts. If an unset key printed
	// [redacted], the startup log would look correctly configured right up
	// until the first upload was rejected.
	var empty Secret

	equal(t, "String()", empty.String(), "[not set]")

	text, err := empty.MarshalText()
	if err != nil {
		t.Fatalf("MarshalText: %v", err)
	}
	equal(t, "MarshalText()", string(text), "[not set]")
}

func TestSecretRevealReturnsTheKeyItself(t *testing.T) {
	// Without this, a Secret whose Reveal also redacted would pass every other
	// test in this file while leaving the agent unable to authenticate.
	equal(t, "Reveal()", Secret(testKey).Reveal(), testKey)
}

// ------------------------------------------------------------ Redacted ----

// tomlKeys returns the TOML key of every field reachable from rt, following
// nested structs and slice elements. Unexported fields carry no tag and are
// skipped, which is right: they are not part of the file.
func tomlKeys(rt reflect.Type) []string {
	var keys []string
	for i := range rt.NumField() {
		f := rt.Field(i)
		tag := f.Tag.Get("toml")
		if tag == "" || tag == "-" {
			continue
		}
		keys = append(keys, tag)

		ft := f.Type
		if ft.Kind() == reflect.Slice {
			ft = ft.Elem()
		}
		if ft.Kind() == reflect.Struct {
			keys = append(keys, tomlKeys(ft)...)
		}
	}
	return keys
}

func TestRedactedNamesEveryConfigField(t *testing.T) {
	// Redacted writes every field out by hand, so a field added to Config and
	// not added there disappears from the startup dump with nothing to report
	// it. The test reflects so that the production code does not have to.
	cfg := Defaults()
	cfg.AgentID = "venue-oslo-01"
	cfg.Sources = []Source{{Name: "start-finish", Listen: ":5000"}}

	dump := cfg.Redacted()
	for _, key := range tomlKeys(reflect.TypeOf(Config{})) {
		if !strings.Contains(dump, key) {
			t.Errorf("Redacted() never mentions %q - a field was added to Config without being added to the dump", key)
		}
	}
}

func TestRedactedNamesWhereTheKeyCameFrom(t *testing.T) {
	const noKeyInFile = `agent_id = "venue-oslo-01"

[[source]]
name = "start-finish"
listen = ":5000"

[upload]
endpoint = "https://api.alumia.example/v1/passings"
`
	cases := []struct {
		name    string
		env     string
		body    string
		want    string
		notWant string
	}{
		{
			name: "from the file",
			body: minimalConfig,
			want: "[redacted] (from the config file)",
		},
		{
			name: "environment overriding the file",
			env:  "sk-FROM-ENV",
			body: minimalConfig,
			want: "[redacted] (from ALUMIA_UPLOAD_API_KEY, overriding the file)",
		},
		{
			name:    "environment only",
			env:     "sk-FROM-ENV",
			body:    noKeyInFile,
			want:    "[redacted] (from ALUMIA_UPLOAD_API_KEY)",
			notWant: "overriding",
		},
		{
			name: "nowhere at all",
			body: noKeyInFile,
			want: "[not set]",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(EnvAPIKey, tc.env)

			cfg, err := Load(writeConfig(t, tc.body))
			if err != nil {
				t.Fatalf("Load: %v", err)
			}

			dump := cfg.Redacted()
			if !strings.Contains(dump, tc.want) {
				t.Errorf("dump should contain %q, got:\n%s", tc.want, dump)
			}
			if tc.notWant != "" && strings.Contains(dump, tc.notWant) {
				t.Errorf("dump should not contain %q, got:\n%s", tc.notWant, dump)
			}
			if strings.Contains(dump, "sk-FROM-ENV") || strings.Contains(dump, "sk-PRETEND") {
				t.Errorf("dump leaked the key:\n%s", dump)
			}
		})
	}
}

// dumpLine finds the line for field and returns it with runs of whitespace
// collapsed, so assertions are about what the dump says rather than how wide
// its columns happen to be.
func dumpLine(dump, field string) string {
	for _, line := range strings.Split(dump, "\n") {
		if strings.HasPrefix(strings.TrimSpace(line), field+" ") {
			return strings.Join(strings.Fields(line), " ")
		}
	}
	return ""
}

func TestRedactedShowsDefaultsResolvedPathsAndAbsentOptionals(t *testing.T) {
	t.Setenv(EnvAPIKey, "")

	path := writeConfig(t, minimalConfig)
	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	dump := cfg.Redacted()

	// A default the file never mentioned, so the dump and the file differing
	// is itself the information.
	equal(t, "retention_days line", dumpLine(dump, "retention_days"), "retention_days 14")

	// An optional deliberately switched off reads as (none), not as a blank
	// that looks like a field nobody thought about.
	equal(t, "log.file line", dumpLine(dump, "file"), "file (none)")

	// And the dump says which file it read, absolutely.
	if !strings.Contains(dump, path) {
		t.Errorf("dump should name the config file %s, got:\n%s", path, dump)
	}
}

// ------------------------------------------------------- address rules ----

func TestCheckHTTPURLRejectsPlainHTTPExceptOnLoopback(t *testing.T) {
	// The decision this pins: the API key travels as a bearer token in a
	// request header. Under https that header is encrypted; under http it is
	// plaintext on the venue's network, readable by anyone on it, with nothing
	// anywhere reporting that it happened. The single legitimate use for http
	// is a development server on this machine.
	cases := []struct {
		name    string
		raw     string
		wantErr bool
	}{
		{"https is the ordinary case", "https://api.alumia.example/v1/passings", false},
		{"https with no path", "https://api.example.com", false},
		{"http on localhost, for a development server", "http://localhost:8080/ingest", false},
		{"http on the loopback address", "http://127.0.0.1:8080/ingest", false},
		{"http anywhere in 127.0.0.0/8", "http://127.0.0.2:8080/ingest", false},
		{"http on the IPv6 loopback", "http://[::1]:8080/ingest", false},

		{"http to a real host puts the key on the wire", "http://api.example.com/ingest", true},
		{"a scheme that is neither", "ftp://api.example.com/ingest", true},
		{"no scheme, so no host either", "api.example.com/ingest", true},
		{"a scheme but no host", "https://", true},
		{"not parseable as a URL", "http://[::1", true},
		{"empty", "", true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := checkHTTPURL(tc.raw)
			switch {
			case tc.wantErr && err == nil:
				t.Fatalf("checkHTTPURL(%q) = nil, want an error", tc.raw)
			case !tc.wantErr && err != nil:
				t.Fatalf("checkHTTPURL(%q) = %v, want nil", tc.raw, err)
			}
			// Every rejection quotes what was written, so an operator sees
			// their own typo rather than a description of it. The empty case
			// has nothing to quote. A password or query string would be cut
			// out first; none of these has one.
			if tc.wantErr && tc.raw != "" && !strings.Contains(err.Error(), tc.raw) {
				t.Errorf("error should quote the input %q, got: %v", tc.raw, err)
			}
		})
	}
}

func TestCheckListenAddr(t *testing.T) {
	cases := []struct {
		name    string
		addr    string
		wantErr bool
	}{
		{"every interface", ":5000", false},
		{"one interface", "127.0.0.1:5000", false},
		{"all interfaces, written out", "0.0.0.0:5000", false},
		{"IPv6", "[::1]:5000", false},
		{"lowest valid port", ":1", false},
		{"highest valid port", ":65535", false},

		{"empty", "", true},
		{"a bare port with no colon", "5000", true},
		{"a host with no port", "127.0.0.1", true},
		{"port zero", ":0", true},
		{"one past the top", ":65536", true},
		{"a port that is not a number", ":http", true},
		{"too many colons", "127.0.0.1:5000:6000", true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := checkListenAddr(tc.addr)
			switch {
			case tc.wantErr && err == nil:
				t.Fatalf("checkListenAddr(%q) = nil, want an error", tc.addr)
			case !tc.wantErr && err != nil:
				t.Fatalf("checkListenAddr(%q) = %v, want nil", tc.addr, err)
			}
			if tc.wantErr && tc.addr != "" && !strings.Contains(err.Error(), tc.addr) {
				t.Errorf("error should quote the input %q, got: %v", tc.addr, err)
			}
		})
	}
}

func TestValidateChecksTheRulesThatComeInPairs(t *testing.T) {
	// Rules where one field is only wrong relative to another, or only
	// required because another is set. Each is its own config so a single
	// failure names one rule rather than a pile of them.
	cases := []struct {
		name string
		body string
		want string
	}{
		{
			name: "retry_min above retry_max",
			body: `agent_id = "v"

[[source]]
name = "sf"
listen = ":5000"

[upload]
endpoint = "https://api.example.com/x"
api_key = "k"
retry_min = "90s"
retry_max = "60s"
`,
			want: "upload.retry_min",
		},
		{
			name: "status.interval must be positive once status.endpoint is set",
			body: `agent_id = "v"

[[source]]
name = "sf"
listen = ":5000"

[upload]
endpoint = "https://api.example.com/x"
api_key = "k"

[status]
endpoint = "https://api.example.com/health"
interval = "0s"
`,
			want: "status.interval",
		},
		{
			name: "two sources on the same port",
			body: `agent_id = "v"

[[source]]
name = "start"
listen = ":5000"

[[source]]
name = "finish"
listen = ":5000"

[upload]
endpoint = "https://api.example.com/x"
api_key = "k"
`,
			want: "already used by source[0]",
		},
		{
			name: "a source with no name",
			body: `agent_id = "v"

[[source]]
listen = ":5000"

[upload]
endpoint = "https://api.example.com/x"
api_key = "k"
`,
			want: "name is required",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(EnvAPIKey, "")

			cfg, err := Load(writeConfig(t, tc.body))
			if err != nil {
				t.Fatalf("Load: %v", err)
			}

			errs := problems(t, cfg.Validate())
			if len(errs) != 1 {
				t.Errorf("got %d problems, want exactly 1", len(errs))
				for _, e := range errs {
					t.Errorf("  - %v", e)
				}
			}
			if !mentions(errs, tc.want) {
				t.Errorf("no problem mentions %q", tc.want)
			}
		})
	}
}

// --------------------------------------------- one bad field at a time ----

func TestValidateNamesTheOneFieldThatIsWrong(t *testing.T) {
	// Every remaining rule, each in a config that is otherwise valid, so a
	// failure here names a single rule rather than a pile of them. Each body
	// is written out in full: composing them from fragments would make a
	// structural mistake in the fixture look like a validation result.
	cases := []struct {
		name string
		body string
		want string
	}{
		{
			name: "agent_id missing",
			body: `[[source]]
name = "sf"
listen = ":5000"

[upload]
endpoint = "https://e.example/x"
api_key = "k"
`,
			want: "agent_id",
		},
		{
			name: "no sources at all",
			body: `agent_id = "v"

[upload]
endpoint = "https://e.example/x"
api_key = "k"
`,
			want: "[[source]]",
		},
		{
			name: "upload.endpoint missing",
			body: `agent_id = "v"

[[source]]
name = "sf"
listen = ":5000"

[upload]
api_key = "k"
`,
			want: "upload.endpoint",
		},
		{
			name: "upload.api_key missing from file and environment",
			body: `agent_id = "v"

[[source]]
name = "sf"
listen = ":5000"

[upload]
endpoint = "https://e.example/x"
`,
			want: "upload.api_key",
		},
		{
			name: "batch_max_events of zero would send empty requests forever",
			body: `agent_id = "v"

[[source]]
name = "sf"
listen = ":5000"

[upload]
endpoint = "https://e.example/x"
api_key = "k"
batch_max_events = 0
`,
			want: "upload.batch_max_events",
		},
		{
			name: "idle_timeout of zero would drop every connection instantly",
			body: `agent_id = "v"

[[source]]
name = "sf"
listen = ":5000"

[upload]
endpoint = "https://e.example/x"
api_key = "k"

[feed]
idle_timeout = "0s"
`,
			want: "feed.idle_timeout",
		},
		{
			name: "log.format outside the known set",
			body: `agent_id = "v"

[[source]]
name = "sf"
listen = ":5000"

[upload]
endpoint = "https://e.example/x"
api_key = "k"

[log]
format = "xml"
`,
			want: "log.format",
		},
		{
			name: "max_size_mb of zero would rotate on every line",
			body: `agent_id = "v"

[[source]]
name = "sf"
listen = ":5000"

[upload]
endpoint = "https://e.example/x"
api_key = "k"

[log]
max_size_mb = 0
`,
			want: "log.max_size_mb",
		},
		{
			name: "a negative number of log files to keep",
			body: `agent_id = "v"

[[source]]
name = "sf"
listen = ":5000"

[upload]
endpoint = "https://e.example/x"
api_key = "k"

[log]
keep = -1
`,
			want: "log.keep",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(EnvAPIKey, "")

			cfg, err := Load(writeConfig(t, tc.body))
			if err != nil {
				t.Fatalf("Load: %v", err)
			}

			errs := problems(t, cfg.Validate())
			if len(errs) != 1 {
				t.Errorf("got %d problems, want exactly 1", len(errs))
				for _, e := range errs {
					t.Errorf("  - %v", e)
				}
			}
			if !mentions(errs, tc.want) {
				t.Errorf("no problem mentions %q", tc.want)
			}
		})
	}
}

func TestValidateRejectsAnEmptyStorePath(t *testing.T) {
	// Not reachable through Load, which always supplies a default, so this one
	// is built directly. The rule still earns its place: Defaults can change,
	// and nothing stops a caller constructing a Config itself.
	cfg := Defaults()
	cfg.AgentID = "v"
	cfg.Sources = []Source{{Name: "sf", Listen: ":5000"}}
	cfg.Upload.Endpoint = "https://e.example/x"
	cfg.Upload.APIKey = "k"
	cfg.Store.Path = ""

	errs := problems(t, cfg.Validate())
	if len(errs) != 1 {
		t.Errorf("got %d problems, want exactly 1", len(errs))
		for _, e := range errs {
			t.Errorf("  - %v", e)
		}
	}
	if !mentions(errs, "store.path") {
		t.Errorf("no problem mentions store.path")
	}
}

// store.Open refuses a '?' in the outbox path. validate must refuse it as well,
// or it passes a config that run then rejects — after validate said it was fine,
// and alone rather than with every other problem.
func TestValidateRefusesAQuestionMarkInTheStorePath(t *testing.T) {
	cfg := Defaults()
	cfg.AgentID = "v"
	cfg.Sources = []Source{{Name: "sf", Listen: ":5000"}}
	cfg.Upload.Endpoint = "https://e.example/x"
	cfg.Upload.APIKey = "k"
	cfg.Store.Path = filepath.Join(t.TempDir(), "what?", "agent.db")

	errs := problems(t, cfg.Validate())
	if len(errs) != 1 {
		t.Errorf("got %d problems, want exactly 1", len(errs))
		for _, e := range errs {
			t.Errorf("  - %v", e)
		}
	}
	if !mentions(errs, "store.path") {
		t.Errorf("no problem mentions store.path")
	}
}

func TestValidateNamesEachNonPositiveDuration(t *testing.T) {
	// Upload.validate walks four durations in one loop, pairing a name with a
	// field. Setting all four to zero would not catch a mispaired name, since
	// every name appears in the output whichever field it sits beside. One
	// zero at a time is what makes the pairing observable.
	//
	// Composing the body here is safe where it was not earlier: the line goes
	// under [upload], which is the final section, and a structurally broken
	// file would fail Load and stop the test rather than look like a result.
	const base = `agent_id = "v"

[[source]]
name = "sf"
listen = ":5000"

[upload]
endpoint = "https://e.example/x"
api_key = "k"
%s
`
	cases := []struct {
		name      string
		line      string
		want      string
		wantCount int
	}{
		{"batch_max_wait", `batch_max_wait = "0s"`, "upload.batch_max_wait", 1},
		{"timeout", `timeout = "0s"`, "upload.timeout", 1},
		{"retry_min", `retry_min = "0s"`, "upload.retry_min", 1},

		// Two, not one: a zero ceiling is both non-positive and below the
		// default retry_min of 1s, so the ordering rule fires as well. That is
		// the validator being right, not the fixture being wrong.
		{"retry_max", `retry_max = "0s"`, "upload.retry_max", 2},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(EnvAPIKey, "")

			cfg, err := Load(writeConfig(t, fmt.Sprintf(base, tc.line)))
			if err != nil {
				t.Fatalf("Load: %v", err)
			}

			errs := problems(t, cfg.Validate())
			if len(errs) != tc.wantCount {
				t.Errorf("got %d problems, want %d", len(errs), tc.wantCount)
				for _, e := range errs {
					t.Errorf("  - %v", e)
				}
			}
			if !mentions(errs, tc.want) {
				t.Errorf("no problem mentions %s", tc.want)
			}
		})
	}
}

// agent_id is not only a label for the web server. It is the name this agent
// puts at the front of every reply it sends Timing & Scoring, and the wire
// format has no escaping — so one of these characters in it would corrupt every
// acknowledgement for the life of the process. Refused at validate time, where
// somebody is standing at a keyboard, rather than at a race.
func TestAgentIDIsRefusedIfItCannotGoOnTheWire(t *testing.T) {
	for _, id := range []string{"venue@42", "venue|42", "venue$42", "@", "a$b", "\nvenue-42", "venue-42\r\n"} {
		cfg := Defaults()
		cfg.AgentID = id
		cfg.Sources = []Source{{Name: "s", Listen: "127.0.0.1:5000"}}
		cfg.Upload.Endpoint = "https://api.example/v1"
		cfg.Upload.APIKey = Secret("sk-x")

		err := cfg.Validate()
		if err == nil {
			t.Errorf("agent_id %q was accepted; every reply would be unparseable", id)
			continue
		}
		if !strings.Contains(err.Error(), "agent_id") {
			t.Errorf("agent_id %q: the error does not name the field: %v", id, err)
		}
	}

	// And an ordinary one still passes, or the check is just refusing things.
	cfg := Defaults()
	cfg.AgentID = "venue-oslo-01"
	cfg.Sources = []Source{{Name: "s", Listen: "127.0.0.1:5000"}}
	cfg.Upload.Endpoint = "https://api.example/v1"
	cfg.Upload.APIKey = Secret("sk-x")
	if err := cfg.Validate(); err != nil {
		t.Errorf("a perfectly good agent_id was refused: %v", err)
	}
}

// status.open is permission rather than an address. The page shows live
// passings — chip codes, times, who is where — so serving it anywhere but this
// machine has to be asked for in writing.
func TestANonLoopbackStatusPageMustBeAskedFor(t *testing.T) {
	base := func() Config {
		c := Defaults()
		c.AgentID = "venue-oslo-01"
		c.Sources = []Source{{Name: "s", Listen: "127.0.0.1:5000"}}
		c.Upload.Endpoint = "https://api.example/v1"
		c.Upload.APIKey = Secret("sk-x")
		return c
	}

	// ":8090" is the one that catches people: not shorthand for localhost, but
	// every interface the machine has.
	for _, addr := range []string{":8090", "0.0.0.0:8090", "192.168.1.10:8090"} {
		c := base()
		c.Status.Listen = addr
		err := c.Validate()
		if err == nil {
			t.Errorf("status.listen %q was accepted without open = true", addr)
			continue
		}
		if !strings.Contains(err.Error(), "status.open") {
			t.Errorf("status.listen %q: the error does not say what to do: %v", addr, err)
		}

		// And with permission, the same address is fine.
		c.Status.Open = true
		if err := c.Validate(); err != nil {
			t.Errorf("status.listen %q with open = true: %v", addr, err)
		}
	}

	// Loopback needs no permission, with or without a host name.
	for _, addr := range []string{"127.0.0.1:8090", "localhost:8090", "[::1]:8090"} {
		c := base()
		c.Status.Listen = addr
		if err := c.Validate(); err != nil {
			t.Errorf("status.listen %q was refused: %v", addr, err)
		}
	}

	// Empty turns the page off, which is a choice and not a problem.
	c := base()
	c.Status.Listen = ""
	if err := c.Validate(); err != nil {
		t.Errorf("an empty status.listen was refused: %v", err)
	}
}

// The tests below come from the verifier's run on this package, 20 Nov 2026.
// Each one failed against the code as it was.

// valid is a configuration Validate accepts, for a test to change one thing in.
func valid() Config {
	cfg := Defaults()
	cfg.AgentID = "venue-oslo-01"
	cfg.Sources = []Source{{Name: "start-finish", Listen: ":5000"}}
	cfg.Upload.Endpoint = "https://api.alumia.example/v1/passings"
	cfg.Upload.APIKey = Secret("sk-PRETEND")
	return cfg
}

func refuses(t *testing.T, what string, cfg Config, field string) {
	t.Helper()
	if errs := problems(t, cfg.Validate()); !mentions(errs, field) {
		t.Errorf("%s: Validate = %v, want a problem naming %s", what, errs, field)
	}
}

func accepts(t *testing.T, what string, cfg Config) {
	t.Helper()
	if err := cfg.Validate(); err != nil {
		t.Errorf("%s: Validate refused it: %v", what, err)
	}
}

// String covers %v and %s, and MarshalText covers the encoders, but not every
// verb. For a verb that does not suit a string, %d say, fmt reports the
// mistake by printing the value while it is already handling an error, and
// that path skips String; %#v skips it too, looking for GoString instead. go
// vet catches a literal format, not one held in a variable.
//
// %p is left out, and it is the one gap Format cannot close: fmt handles %p
// before it looks for any method, so a struct holding a Secret, printed with
// %p, prints its fields raw. go vet refuses %p on anything that is not a
// pointer when the format is written out.
func TestSecretStaysOutOfEveryVerb(t *testing.T) {
	cfg := valid()
	cfg.Upload.APIKey = Secret(testKey)
	verbs := "v s q x X d t b c o O e E f F g G U"
	for verb := range strings.FieldsSeq(verbs) {
		for _, flag := range []string{"", "+", "#", "+#", "-12", "012"} {
			format := "%" + flag + verb
			for _, v := range []any{cfg.Upload.APIKey, cfg.Upload, cfg, &cfg} {
				if out := fmt.Sprintf(format, v); strings.Contains(out, testKey) {
					t.Errorf("%s of %T leaks the key: %s", format, v, out)
				}
			}
		}
	}
}

// When a value cannot be read, the TOML reader quotes what it found, and for
// api_key that is the key. Load's error goes to stderr and, under the service,
// to the Windows Event Log.
func TestLoadKeepsAnUnreadableKeyOutOfItsError(t *testing.T) {
	t.Setenv(EnvAPIKey, "")
	const key = "Zq7Xw9Kp3Lm5Vb2Nc8Rt"
	for _, line := range []string{
		"api_key = " + key, // no quotes at all
		`api_key = "` + key[:6] + `\u` + key[6:] + `"`, // a backslash read as an escape
		"API_KEY = " + key, // and spelt in capitals
	} {
		body := strings.Replace(minimalConfig, `api_key = "sk-PRETEND"`, line, 1)
		_, err := Load(writeConfig(t, body))
		if err == nil {
			t.Errorf("%s: loaded, want an error", line)
			continue
		}
		if strings.Contains(err.Error(), key[:6]) {
			t.Errorf("%s: the error carries the key: %v", line, err)
		}
		if !strings.Contains(err.Error(), "api_key") {
			t.Errorf("%s: the error does not say which setting to fix: %v", line, err)
		}
	}
}

// An endpoint can carry a password, and a query string can carry a token. The
// dump is what gets pasted into an email to support, and Validate's errors go
// to stderr and the Event Log, so both show scheme, host and path only.
func TestEndpointsAreShownWithoutWhatTheyCanCarry(t *testing.T) {
	secrets := []string{"hunter2", "tok-SECRET", "frag-SECRET"}

	cfg := valid()
	cfg.Upload.Endpoint = "https://relay:hunter2@api.alumia.example/v1/passings?token=tok-SECRET#frag-SECRET"
	cfg.Status.Endpoint = "https://api.alumia.example/v1/health?token=tok-SECRET"
	dump := cfg.Redacted()
	for _, s := range secrets {
		if strings.Contains(dump, s) {
			t.Errorf("Redacted() shows %q:\n%s", s, dump)
		}
	}
	for _, s := range []string{"https://api.alumia.example/v1/passings", "https://api.alumia.example/v1/health"} {
		if !strings.Contains(dump, s) {
			t.Errorf("Redacted() no longer shows where it sends: want %q in\n%s", s, dump)
		}
	}

	bad := valid()
	bad.Upload.Endpoint = "http://relay:hunter2@api.alumia.example/v1/passings?token=tok-SECRET"
	bad.Status.Endpoint = "https://relay:hunter2@api.alumia.example/%zz?token=tok-SECRET"
	errs := problems(t, bad.Validate())
	for _, field := range []string{"upload.endpoint", "status.endpoint"} {
		if !mentions(errs, field) {
			t.Errorf("Validate = %v, want a problem naming %s", errs, field)
		}
	}
	for _, s := range secrets {
		if mentions(errs, s) {
			t.Errorf("Validate's errors show %q: %v", s, errs)
		}
	}
}

// Every file the agent writes or reads has to be its own. A log file that is
// the outbox is renamed away by rotation, and with it every passing not yet
// uploaded; the two differing only in case is no protection, because Windows
// and macOS both ignore case in file names. SQLite keeps three more files
// beside the outbox, with these suffixes.
func TestValidateRefusesALogFileThatIsAnotherFile(t *testing.T) {
	dir := t.TempDir()
	db := filepath.Join(dir, "relay.db")
	for _, log := range []string{db, filepath.Join(dir, "RELAY.db"), filepath.Join(dir, ".", "relay.db"),
		db + "-wal", db + "-shm", db + "-journal"} {
		cfg := valid()
		cfg.Store.Path, cfg.Log.File = db, log
		refuses(t, "log.file "+log, cfg, "log.file")
	}
	cfg := valid()
	cfg.Store.Path, cfg.Log.File = db, filepath.Join(dir, "relay.log")
	accepts(t, "a log file beside the outbox", cfg)

	// The config file itself, which only Load knows the path of. The file
	// written here is called alumia.toml.
	t.Setenv(EnvAPIKey, "")
	for _, tc := range []struct{ table, field string }{
		{"[log]\nfile = 'ALUMIA.toml'", "log.file"},
		{"[store]\npath = 'alumia.toml'", "store.path"},
	} {
		cfg, err := Load(writeConfig(t, minimalConfig+"\n"+tc.table+"\n"))
		if err != nil {
			t.Fatalf("Load: %v", err)
		}
		refuses(t, tc.field+" naming the config file", cfg, tc.field)
	}
}

// A Windows path in double quotes is not a Windows path. TOML reads \t, \r, \b
// and \n in it as a tab, a carriage return, a backspace and a line break, and
// the file loaded and validated, and then could not be opened. The error has
// to name the fix, because the mistake looks correct.
const windowsPathsInDoubleQuotes = minimalConfig + `
[store]
path = "C:\timing\relay.db"

[log]
file = "D:\backup\relay.log"
`

func TestValidateRefusesWindowsPathsWrittenInDoubleQuotes(t *testing.T) {
	t.Setenv(EnvAPIKey, "")
	cfg, err := Load(writeConfig(t, windowsPathsInDoubleQuotes))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if !strings.ContainsAny(cfg.Store.Path, "\t\r") {
		t.Fatalf("store.path is %q, with no control character in it, so this proves nothing", cfg.Store.Path)
	}
	errs := problems(t, cfg.Validate())
	for _, want := range []string{"store.path", "log.file", "single quotes"} {
		if !mentions(errs, want) {
			t.Errorf("Validate = %v, want a problem naming %s", errs, want)
		}
	}
	// The dump is printed before Validate runs. Raw, the carriage return sent
	// the cursor back and the rest of the line overwrote the start of it.
	if dump := cfg.Redacted(); strings.ContainsAny(dump, "\t\r\b") || !strings.Contains(dump, `\t`) {
		t.Errorf("Redacted() does not show the control characters as \\t and \\r:\n%s", dump)
	}

	// The fix the error names has to work. Only on Windows, because only
	// there is C:\ the start of an absolute path.
	if runtime.GOOS == "windows" {
		fixed := strings.NewReplacer(`"C:\timing\relay.db"`, `'C:\timing\relay.db'`,
			`"D:\backup\relay.log"`, `'D:\backup\relay.log'`).Replace(windowsPathsInDoubleQuotes)
		cfg, err := Load(writeConfig(t, fixed))
		if err != nil {
			t.Fatalf("Load: %v", err)
		}
		accepts(t, "the same paths in single quotes", cfg)
	}

	// Every other string that matters, with a control character in it.
	for _, tc := range []struct {
		field  string
		change func(*Config)
	}{
		{"agent_id", func(c *Config) { c.AgentID = "venue\t01" }},
		{"name", func(c *Config) { c.Sources[0].Name = "start\tfinish" }},
		{"store.path", func(c *Config) { c.Store.Path = "outbox\b.db" }},
		{"log.file", func(c *Config) { c.Log.File = "relay\r.log" }},
	} {
		cfg := valid()
		tc.change(&cfg)
		refuses(t, tc.field+" with a control character", cfg, tc.field)
	}
}

// Paths that pass for a path and mean something else on Windows. A share is
// refused for the outbox because SQLite's write-ahead log, which the outbox
// uses, does not work over a network file system. "D:outbox.db" is relative to
// whatever folder was last current on drive D, and is joined to the config
// file's folder as `C:\Alumia\D:outbox.db`, which is not a legal name. Load
// does the same to C:\ on a Mac, so the colon is refused wherever it is.
func TestValidateRefusesPathsThatMeanSomethingElseOnWindows(t *testing.T) {
	for _, tc := range []struct{ field, path string }{
		{"store.path", `\\nas\share\outbox.db`},
		{"store.path", `//nas/share/outbox.db`},
		{"store.path", `D:outbox.db`},
		{"store.path", `C:\Alumia\D:outbox.db`},
		{"store.path", `/Users/timing/C:\Alumia\outbox.db`},
		{"log.file", `D:relay.log`},
	} {
		cfg := valid()
		if tc.field == "store.path" {
			cfg.Store.Path = tc.path
		} else {
			cfg.Log.File = tc.path
		}
		refuses(t, tc.path, cfg, tc.field)
	}
	for _, path := range []string{`C:\Alumia\outbox.db`, `C:/Alumia/outbox.db`, `outbox.db`, "/var/lib/alumia/outbox.db"} {
		cfg := valid()
		cfg.Store.Path = path
		accepts(t, path, cfg)
	}
}

// The rotation library reads keep = 0 as "keep every old file", not as "keep
// none", so the documented bound of max_size_mb * (keep + 1) did not hold and
// the log grew until the disk was full. It cannot be asked to keep none.
func TestValidateRequiresAtLeastOneOldLogFile(t *testing.T) {
	cfg := valid()
	cfg.Log.Keep = 0
	refuses(t, "keep = 0", cfg, "log.keep")
	cfg.Log.Keep = 1
	accepts(t, "keep = 1", cfg)
}

// Every number has a floor and a ceiling. Without them a value typed to mean
// "never" overflowed: an idle timeout of 999999h made the listener's message
// limit, four times it, negative, and every connection was dropped at once.
// 213504 days of retention became 25 minutes. A wait of 1ns kept a processor
// busy on the timing PC. The ceilings on batch size and timeout are the ones
// the server contract promises.
func TestValidateBoundsEveryNumber(t *testing.T) {
	withHealth := func(c *Config, d time.Duration) {
		c.Status.Endpoint = "https://api.alumia.example/v1/health"
		c.Status.Interval = Duration(d)
	}
	for _, tc := range []struct {
		field   string
		bad, ok func(*Config)
	}{
		{"feed.idle_timeout",
			func(c *Config) { c.Feed.IdleTimeout = Duration(999999 * time.Hour) },
			func(c *Config) { c.Feed.IdleTimeout = Duration(24 * time.Hour) }},
		{"feed.idle_timeout",
			func(c *Config) { c.Feed.IdleTimeout = Duration(999 * time.Millisecond) },
			func(c *Config) { c.Feed.IdleTimeout = Duration(time.Second) }},
		{"upload.timeout",
			func(c *Config) { c.Upload.Timeout = Duration(16 * time.Second) },
			func(c *Config) { c.Upload.Timeout = Duration(15 * time.Second) }},
		{"upload.timeout",
			func(c *Config) { c.Upload.Timeout = Duration(999 * time.Millisecond) },
			func(c *Config) { c.Upload.Timeout = Duration(time.Second) }},
		{"upload.retry_min",
			func(c *Config) { c.Upload.RetryMin = Duration(time.Nanosecond) },
			func(c *Config) { c.Upload.RetryMin = Duration(10 * time.Millisecond) }},
		// The wait between failed passes grows to retry_max and does not
		// listen for new passings while it lasts, so 24h, which validated, let
		// one wait last 23h50m. Ten minutes is the longest the agent honours
		// from a server's Retry-After too.
		{"upload.retry_max",
			func(c *Config) { c.Upload.RetryMax = Duration(10*time.Minute + time.Second) },
			func(c *Config) { c.Upload.RetryMax = Duration(10 * time.Minute) }},
		{"upload.batch_max_wait",
			func(c *Config) { c.Upload.BatchMaxWait = Duration(time.Nanosecond) },
			func(c *Config) { c.Upload.BatchMaxWait = Duration(10 * time.Millisecond) }},
		{"upload.batch_max_events",
			func(c *Config) { c.Upload.BatchMaxEvents = 201 },
			func(c *Config) { c.Upload.BatchMaxEvents = 200 }},
		{"store.retention_days",
			func(c *Config) { c.Store.RetentionDays = 36501 },
			func(c *Config) { c.Store.RetentionDays = 36500 }},
		{"log.max_size_mb",
			func(c *Config) { c.Log.MaxSizeMB, c.Log.Keep = 5121, 1 },
			func(c *Config) { c.Log.MaxSizeMB, c.Log.Keep = 5120, 1 }},
		{"status.interval",
			func(c *Config) { withHealth(c, 999*time.Millisecond) },
			func(c *Config) { withHealth(c, time.Second) }},
	} {
		cfg := valid()
		tc.bad(&cfg)
		refuses(t, tc.field+" out of range", cfg, tc.field)
		cfg = valid()
		tc.ok(&cfg)
		accepts(t, tc.field+" at its limit", cfg)
	}
}

// Two listen addresses are the same socket when they share a port and one of
// them is every address, or both are the same one. Compared as text, ":5000"
// and "0.0.0.0:5000" passed and then failed to bind. The status page was never
// compared with the sources at all, and with a source on ":5000" and the page
// on "127.0.0.1:5000" both bound: Timing & Scoring on the same PC reached the
// status page, and its passings were never acknowledged.
func TestValidateRefusesTwoListenersOnOnePort(t *testing.T) {
	for _, tc := range []struct{ a, b string }{
		{":5000", ":05000"},
		{":5000", "0.0.0.0:5000"},
		{"127.0.0.1:5000", ":5000"},
		{"[::]:5000", "127.0.0.1:5000"},
		{"localhost:5000", "127.0.0.1:5000"},
		{"127.0.0.1:5000", "127.0.0.1:5000"},
	} {
		cfg := valid()
		cfg.Sources = []Source{{Name: "a", Listen: tc.a}, {Name: "b", Listen: tc.b}}
		refuses(t, tc.a+" and "+tc.b, cfg, "listen")
	}

	cfg := valid()
	cfg.Status.Listen = "127.0.0.1:5000"
	refuses(t, "the status page on a source's port", cfg, "status.listen")

	cfg = valid()
	cfg.Sources = []Source{{Name: "a", Listen: "127.0.0.1:5000"}, {Name: "b", Listen: "192.168.1.10:5000"}}
	accepts(t, "two different addresses on one port", cfg)
	cfg.Sources[1].Listen = ":5001"
	accepts(t, "two ports", cfg)

	cfg = valid()
	cfg.Sources[0].Listen = " :5000"
	refuses(t, "a space where the host goes", cfg, "listen")
}

// The TOML reader matches keys to settings ignoring case, so a file setting
// retention_days = 30 and then Retention_Days = 1 loaded with 1, and nothing
// said the first had been replaced. Every key is lower case, so any other
// spelling is refused.
func TestLoadRefusesAKeyNotWrittenInLowerCase(t *testing.T) {
	t.Setenv(EnvAPIKey, "")
	for _, tc := range []struct{ body, key string }{
		{minimalConfig + "\n[store]\nretention_days = 30\nRetention_Days = 1\n", "Retention_Days"},
		{strings.Replace(minimalConfig, "[upload]", "[Upload]", 1), "Upload"},
		{strings.Replace(minimalConfig, "api_key", "API_KEY", 1), "API_KEY"},
	} {
		_, err := Load(writeConfig(t, tc.body))
		if err == nil || !strings.Contains(err.Error(), tc.key) {
			t.Errorf("Load = %v, want an error naming %s", err, tc.key)
		}
	}
}

// APIKeyInFile says whether the file itself holds a key, which is the only key
// a Windows service sees: it does not get the environment of whoever
// installed it. Asked for by service install, 20 Nov 2026.
func TestAPIKeyInFileSaysWhatAServiceWillSee(t *testing.T) {
	noKey := strings.Replace(minimalConfig, `api_key = "sk-PRETEND"`, "", 1)
	for _, tc := range []struct {
		name, env, body string
		want            bool
	}{
		{"in the file", "", minimalConfig, true},
		{"in the environment only", "sk-FROM-ENV", noKey, false},
		{"in both", "sk-FROM-ENV", minimalConfig, true},
		{"nowhere", "", noKey, false},
	} {
		t.Setenv(EnvAPIKey, tc.env)
		cfg, err := Load(writeConfig(t, tc.body))
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if got := cfg.APIKeyInFile(); got != tc.want {
			t.Errorf("%s: APIKeyInFile = %v, want %v", tc.name, got, tc.want)
		}
	}
}
