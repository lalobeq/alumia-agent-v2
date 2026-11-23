package config

import (
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"
)

// The tests for what the second verifier pass on this package found, on 22 Nov
// 2026. Each failed against the code as it was.

// A log.file that names a folder passed. The rotation library cannot open a
// folder to append to, so it renames it to a backup name and puts a file in
// its place, and with the outbox's folder, the outbox went with it: the agent
// could not start again until somebody moved the folder back by hand. The
// config file's own folder, '.', passed too.
func TestALogFileThatNamesAFolderIsRefused(t *testing.T) {
	t.Setenv(EnvAPIKey, "")
	for _, file := range []string{".", ".."} {
		cfg, err := Load(writeConfig(t, minimalConfig+"\n[log]\nfile = '"+file+"'\n"))
		if err != nil {
			t.Fatal(err)
		}
		refuses(t, "log.file = '"+file+"', a folder above the outbox and the config", cfg, "log.file")
	}

	root := t.TempDir()
	data := filepath.Join(root, "ProgramData", "Alumia")
	cfg := valid()
	cfg.Store.Path = filepath.Join(data, "outbox.db")

	// Before the folder exists: the first run would make the log a file where
	// the outbox's folder has to go.
	cfg.Log.File = data
	refuses(t, "log.file = the outbox's folder, not made yet", cfg, "log.file")
	cfg.Log.File = filepath.Dir(data)
	refuses(t, "log.file = a folder above the outbox's", cfg, "log.file")

	// An existing folder, anywhere.
	other := filepath.Join(root, "logs")
	if err := os.MkdirAll(other, 0o755); err != nil {
		t.Fatal(err)
	}
	cfg.Log.File = other
	refuses(t, "log.file = an existing folder", cfg, "log.file")

	// A trailing separator says a folder, whether or not one is there.
	cfg.Log.File = filepath.Join(root, "notyet") + string(filepath.Separator)
	refuses(t, "log.file ending in a separator", cfg, "log.file")

	// And the ordinary cases still pass: a file beside the outbox, and files
	// beside its folder whose names it starts with, or that start with its.
	cfg.Log.File = filepath.Join(data, "relay.log")
	accepts(t, "log.file beside the outbox", cfg)
	cfg.Log.File = data + "-relay.log"
	accepts(t, "log.file named like the outbox's folder, but beside it", cfg)
	cfg.Log.File = filepath.Join(filepath.Dir(data), "Alum")
	accepts(t, "log.file whose name the outbox's folder's name starts with", cfg)
}

// The check that two settings name one file compared the text, so a spelling
// the system reads as the outbox passed. Windows drops trailing dots and
// spaces from a name, so outbox.db. is outbox.db there; reasoned for Windows,
// not run, and refused on every system so that it can be tested here. A
// spelling only the disk knows, such as /private/var for /var on a Mac or a
// short name like ALUMIA~1.DB on Windows, is caught by asking the disk.
func TestALogFileThatIsTheOutboxByAnotherSpellingIsRefused(t *testing.T) {
	dir := t.TempDir()
	db := filepath.Join(dir, "outbox.db")
	for _, log := range []string{db + ".", db + " ", db + ". .", db + "-wal."} {
		cfg := valid()
		cfg.Store.Path, cfg.Log.File = db, log
		refuses(t, "log.file "+log+" (the outbox, on Windows)", cfg, "log.file")
	}

	if runtime.GOOS != "darwin" || !strings.HasPrefix(db, "/var/") {
		t.Skip("the alias below is a Mac's /private/var")
	}
	if err := os.WriteFile(db, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	alias := filepath.Join("/private", db)
	a, _ := os.Stat(db)
	b, err := os.Stat(alias)
	if err != nil || !os.SameFile(a, b) {
		t.Fatalf("%s is not %s here, so this proves nothing", alias, db)
	}
	cfg := valid()
	cfg.Store.Path, cfg.Log.File = db, alias
	refuses(t, "log.file "+alias+", which the disk says is the outbox", cfg, "log.file")
}

// batch_max_wait had a floor and no ceiling. After a pass that quarantines a
// passing, or has to wait before it may, the drain waits for a new passing or
// for batch_max_wait, so at 1h the passings behind one refused passing waited
// an hour at the end of a race, when nothing new arrives. The longest
// duration Go reads also wrapped the status page's clock negative. The
// ceiling is the spacing between quarantines: waiting longer than that gains
// nothing.
func TestBatchMaxWaitHasACeiling(t *testing.T) {
	cfg := valid()
	cfg.Upload.BatchMaxWait = Duration(30 * time.Second)
	accepts(t, "batch_max_wait 30s", cfg)
	for _, d := range []time.Duration{30*time.Second + time.Nanosecond, time.Hour, 1<<63 - 1} {
		cfg.Upload.BatchMaxWait = Duration(d)
		refuses(t, "batch_max_wait "+d.String(), cfg, "upload.batch_max_wait")
	}
}

// Load hid the reader's detail only when the setting was spelt api_key. Under
// any other name the reader quoted what it found, which is the start of the
// key, or all of it for a key of letters only, on its way to stderr and the
// Event Log. A key pasted on a line of its own is read as a setting named
// after the key. Found by the verifier on 22 Nov 2026.
func TestLoadKeepsTheKeyOutOfErrorsUnderAnyName(t *testing.T) {
	t.Setenv(EnvAPIKey, "")
	for _, tc := range []struct{ key, line string }{
		{"ZqXwKpLmVbNcRtYuQaSd", "ALUMIA_UPLOAD_API_KEY=ZqXwKpLmVbNcRtYuQaSd"},
		{"ZqXwKpLmVbNcRtYuQaSd", "apikey = ZqXwKpLmVbNcRtYuQaSd"},
		{"ZqXwKpLmVbNcRtYuQaSd", "API_KEY = ZqXwKpLmVbNcRtYuQaSd"},
		{"q83vEjRWeJA9s0Pk2LmN", "q83vEjRWeJA9s0Pk2LmN=="},
	} {
		body := strings.Replace(minimalConfig, "api_key = \"sk-PRETEND\"", tc.line, 1)
		_, err := Load(writeConfig(t, body))
		if err == nil {
			t.Errorf("%s: loaded", tc.line)
			continue
		}
		if strings.Contains(err.Error(), tc.key) {
			t.Errorf("%s: the error carries the key: %v", tc.line, err)
		}
		if !strings.Contains(err.Error(), "line 9") {
			t.Errorf("%s: the error does not say which line: %v", tc.line, err)
		}
	}

	// A setting the agent knows, other than the key, keeps the reader's detail.
	_, err := Load(writeConfig(t, minimalConfig+"\n[store]\nretention_days = abc\n"))
	if err == nil || !strings.Contains(err.Error(), "retention_days") || !strings.Contains(err.Error(), "abc") {
		t.Errorf("Load = %v, want the reader's own error about retention_days = abc", err)
	}
}

// shownURL took the user name and password out only when the text had :// in
// it, and only from before the first /. The addresses that fail validation are
// exactly the mistyped ones, and the dump is written before validation.
func TestAnEndpointPasswordStaysHiddenWhenTheURLIsMistyped(t *testing.T) {
	for _, raw := range []string{
		"https:/relay:hunter2@api.alumia.example/v1/passings",
		`https:\\relay:hunter2@api.alumia.example\v1\passings`,
		"relay:hunter2@api.alumia.example/v1/passings",
		"https://relay:hun/ter2@api.alumia.example/v1/passings",
		"https://relay:hunter2@api.alumia.example/v1/passings",
		":hunter2@api.alumia.example/v1/passings",           // no scheme before the colon
		"1https://relay:hunter2@api.alumia.example/v1",      // a scheme cannot start with a digit
		"ht tps://relay:hunter2@api.alumia.example/v1/pass", // nor hold a space
	} {
		cfg := valid()
		cfg.Upload.Endpoint = raw
		dump := dumpLine(cfg.Redacted(), "endpoint")
		if strings.Contains(dump, "ter2") {
			t.Errorf("Redacted() shows the password: %s", dump)
		}
		if !strings.Contains(dump, "api.alumia.example") {
			t.Errorf("Redacted() no longer shows the host: %s", dump)
		}
		if err := cfg.Validate(); err != nil && strings.Contains(err.Error(), "ter2") {
			t.Errorf("Validate shows the password: %v", err)
		}
	}
}

// A key with a line break in it, which a multi-line string gives, passed, and
// Go then refused every request it went in: net/http: invalid header field
// value for "Authorization". A key of one space passed too. Refused without
// showing the key.
func TestAKeyThatCannotGoInAHeaderIsRefused(t *testing.T) {
	for _, key := range []string{"sk-PRETEND\n", " ", " sk-PRETEND", "sk-PRETEND ", "sk-\tPRETEND", "sk-\x00PRETEND"} {
		cfg := valid()
		cfg.Upload.APIKey = Secret(key)
		errs := problems(t, cfg.Validate())
		if !mentions(errs, "upload.api_key") {
			t.Errorf("api_key %q: Validate = %v, want a problem naming upload.api_key", key, errs)
		}
		if strings.TrimSpace(key) != "" && mentions(errs, "PRETEND") {
			t.Errorf("api_key %q: the error shows the key: %v", key, errs)
		}
	}
	cfg := valid()
	cfg.Upload.APIKey = "sk-PRE TEND"
	accepts(t, "a space inside the key, which a header carries", cfg)
}

// keep had a floor and no ceiling, so max_size_mb * (keep + 1), the most disk
// the log takes, had no bound: 10GB a file and a million files passed. The
// total is now at most 10GB, the old ceiling on one file.
func TestTheLogHasABoundInTotal(t *testing.T) {
	for _, tc := range []struct {
		size, keep int
		ok         bool
	}{
		{10, 5, true},
		{5120, 1, true},
		{1024, 9, true},
		{1024, 10, false},
		{maxLogSizeMB, 1, true},
		{maxLogSizeMB, 2, false},
		{10240, 0, false},
		{1, 1 << 62, false},
		{1, int(^uint(0) >> 1), false},
	} {
		cfg := valid()
		cfg.Log.MaxSizeMB, cfg.Log.Keep = tc.size, tc.keep
		what := "max_size_mb " + strconv.Itoa(tc.size) + ", keep " + strconv.Itoa(tc.keep)
		if tc.ok {
			accepts(t, what, cfg)
		} else {
			refuses(t, what, cfg, "log.keep")
		}
	}
}

// The reader matches a key to a setting ignoring case, and the check of 20 Nov
// refused a key only when it had a capital in it. The long s, U+017F, is lower
// case and folds to s, so this file set retention_days twice and the second
// won without a word. Every key must now be spelt exactly as its setting is.
func TestAKeyThatOnlyFoldsToASettingIsRefused(t *testing.T) {
	t.Setenv(EnvAPIKey, "")
	body := minimalConfig + "\n[store]\nretention_days = 30\n\"retention_dayſ\" = 1\n"
	cfg, err := Load(writeConfig(t, body))
	if err == nil {
		t.Errorf("loaded, with retention_days = %d; want the second spelling refused", cfg.Store.RetentionDays)
	} else if !strings.Contains(err.Error(), "retention_dayſ") {
		t.Errorf("Load = %v, want an error naming retention_dayſ", err)
	}
}

// checkHTTPURL asked for u.Host, which https://:443/x has, but no host name.
// Go then dials this machine, with no name to check the certificate against.
func TestAnEndpointWithNoHostNameIsRefused(t *testing.T) {
	for _, raw := range []string{"https://:443/v1/passings", "http://:8080/health"} {
		cfg := valid()
		cfg.Upload.Endpoint = raw
		refuses(t, raw, cfg, "upload.endpoint")
	}
}

// The status page was compared with the sources as sockets, and a host that
// is not an address was compared as text. So the page could still take a
// source's port: on [::1] beside a source on localhost, which an exporter told
// localhost may reach over IPv6, and on 127.0.0.1 beside a source on 0:5000,
// which Go binds as 0.0.0.0:5000. On Windows a more specific address wins the
// connection, so Timing & Scoring on the same PC would reach the page. The
// page has no reason to share a port number with a source at all.
func TestTheStatusPageNeverSharesASourcesPort(t *testing.T) {
	for _, tc := range []struct{ source, status string }{
		{"localhost:5000", "[::1]:5000"},
		{"0:5000", "127.0.0.1:5000"},
		{"192.168.1.10:5000", "127.0.0.1:5000"},
	} {
		cfg := valid()
		cfg.Sources[0].Listen, cfg.Status.Listen = tc.source, tc.status
		refuses(t, "source "+tc.source+", status page "+tc.status, cfg, "status.listen")
	}
	cfg := valid()
	cfg.Sources[0].Listen, cfg.Status.Listen = "localhost:5000", "127.0.0.1:5001"
	accepts(t, "the status page on a port of its own", cfg)
}

// APIKeyReplacedByEnv says the environment's key replaced one in the file:
// the key checked here is then not the one a Windows service will use, since
// a service does not get the environment of whoever installed it.
func TestAPIKeyReplacedByEnvSaysTheShellsKeyWon(t *testing.T) {
	t.Setenv(EnvAPIKey, "")
	cfg, err := Load(writeConfig(t, minimalConfig))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.APIKeyReplacedByEnv() {
		t.Errorf("a key from the file alone reads as replaced")
	}
	t.Setenv(EnvAPIKey, "sk-FROM-SHELL")
	if cfg, err = Load(writeConfig(t, minimalConfig)); err != nil {
		t.Fatal(err)
	}
	if !cfg.APIKeyReplacedByEnv() {
		t.Errorf("a key from the shell over one in the file does not read as replaced")
	}
	body := strings.Replace(minimalConfig, "api_key = \"sk-PRETEND\"\n", "", 1)
	if cfg, err = Load(writeConfig(t, body)); err != nil {
		t.Fatal(err)
	}
	if cfg.APIKeyReplacedByEnv() {
		t.Errorf("a key from the shell alone reads as replacing one in the file")
	}
}
