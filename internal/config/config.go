package config

import (
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/BurntSushi/toml"

	"github.com/lalobeq/alumia-agent-v2/internal/protocol"
)

type Source struct {
	Name   string `toml:"name"`
	Listen string `toml:"listen"`
}

type Store struct {
	Path          string `toml:"path"`
	RetentionDays int    `toml:"retention_days"`
}

type Duration time.Duration

func (d *Duration) UnmarshalText(text []byte) error {
	v, err := time.ParseDuration(string(text))
	if err != nil {
		return fmt.Errorf(`not a valid duration (want e.g. "30s", "5m"): %q`, text)
	}
	*d = Duration(v)
	return nil
}

func (d Duration) Std() time.Duration { return time.Duration(d) }
func (d Duration) String() string     { return time.Duration(d).String() }

// Secret is a string that refuses to print itself. String covers fmt, and
// MarshalText covers the encoders that never consult String — encoding/json and
// both slog handlers — so the key stays out of a log line, a JSON body, or a
// %+v of the whole Config, without anyone having to remember to strip it first.
//
// Reveal is the only route to the real bytes, which makes grep -rn 'Reveal()'
// the complete list of places this process can leak the key. That list should
// stay one entry long.
//
// The redaction is one-way: encoding a Secret and decoding it back yields the
// placeholder, not the key. Nothing writes config back out today, and this type
// is a reason not to start.
type Secret string

func (s Secret) String() string {
	// Absent is not the same fact as hidden. A missing key that prints as
	// [redacted] reads as correctly configured, which is how it stays missing
	// until the first upload is rejected.
	if s == "" {
		return "[not set]"
	}
	return "[redacted]"
}

func (s Secret) MarshalText() ([]byte, error) { return []byte(s.String()), nil }

// Format makes every fmt verb print what String prints. String alone left
// gaps: for a verb that does not suit a string, %d say, fmt reports the
// mistake by printing the value while it is already handling an error, and
// that path does not call String; %#v looks for GoString instead. Found by the
// verifier on 20 Nov 2026, with the key printed under fourteen verbs.
//
// One gap is left, and it is fmt's own: %p is dealt with before any method is
// looked for, so a struct holding a Secret, printed with %p, shows it. go vet
// refuses %p on anything but a pointer when the format is written out.
func (s Secret) Format(f fmt.State, verb rune) { io.WriteString(f, s.String()) }

// Reveal returns the key itself, for the one caller that has to put it on the
// wire.
func (s Secret) Reveal() string { return string(s) }

type Upload struct {
	Endpoint       string   `toml:"endpoint"`
	APIKey         Secret   `toml:"api_key"`
	BatchMaxEvents int      `toml:"batch_max_events"`
	BatchMaxWait   Duration `toml:"batch_max_wait"`
	Timeout        Duration `toml:"timeout"`
	RetryMin       Duration `toml:"retry_min"`
	RetryMax       Duration `toml:"retry_max"`
}

type Feed struct {
	IdleTimeout Duration `toml:"idle_timeout"`
}

type Status struct {
	Listen   string   `toml:"listen"`
	Open     bool     `toml:"open"`
	Endpoint string   `toml:"endpoint"`
	Interval Duration `toml:"interval"`
}

type Log struct {
	Level     string `toml:"level"`
	Format    string `toml:"format"`
	File      string `toml:"file"`
	MaxSizeMB int    `toml:"max_size_mb"`
	Keep      int    `toml:"keep"`
}

type Config struct {
	AgentID string   `toml:"agent_id"`
	Sources []Source `toml:"source"`
	Store   Store    `toml:"store"`
	Upload  Upload   `toml:"upload"`
	Feed    Feed     `toml:"feed"`
	Status  Status   `toml:"status"`
	Log     Log      `toml:"log"`

	// Where this configuration came from, for Redacted to report. Unexported
	// so the TOML decoder cannot see them: a file naming these keys is an
	// unknown key and fails the load, which is what should happen.
	path         string
	apiKeySource keySource
}

// keySource records which of the two places the API key was taken from. The
// override case is kept distinct from plain environment because it is the one
// that misleads: a file carrying a stale key looks identical in every other
// respect to a file carrying none.
type keySource int

const (
	keyUnset keySource = iota
	keyFromFile
	keyFromEnv
	keyFromEnvOverFile
)

func Defaults() Config {
	return Config{
		Store: Store{
			Path:          "alumia-relay-agent.db",
			RetentionDays: 14,
		},
		Upload: Upload{
			BatchMaxEvents: 200,
			BatchMaxWait:   Duration(1 * time.Second),
			Timeout:        Duration(15 * time.Second),
			RetryMin:       Duration(1 * time.Second),
			RetryMax:       Duration(60 * time.Second),
		},
		Feed: Feed{
			// Minutes, not seconds. This reclaims a slot from a half-open
			// socket; it is not failure detection, because a dead exporter's
			// passings are not coming either way. Timing & Scoring's keepalive
			// is opt-in per exporter and its interval is undocumented, so a
			// timeout in seconds drops healthy connections through every lull.
			IdleTimeout: Duration(3 * time.Minute),
		},
		Status: Status{
			Listen:   "127.0.0.1:8090",
			Interval: Duration(30 * time.Second),
		},
		Log: Log{
			Level:     "info",
			Format:    "text",
			MaxSizeMB: 10,
			Keep:      5,
		},
	}
}

const EnvAPIKey = "ALUMIA_UPLOAD_API_KEY"

func Load(path string) (Config, error) {
	cfg := Defaults()

	abs, err := filepath.Abs(path)
	if err != nil {
		return cfg, fmt.Errorf("failed to get absolute path of config file %q: %w", path, err)
	}

	md, err := toml.DecodeFile(abs, &cfg)
	if err != nil {
		return cfg, fmt.Errorf("reading config %s: %w", abs, withoutKey(err))
	}

	if undecoded := md.Undecoded(); len(undecoded) > 0 {
		keys := make([]string, len(undecoded))
		for i, k := range undecoded {
			keys[i] = k.String()
		}
		return cfg, fmt.Errorf("unknown config keys in %s: %s", abs, strings.Join(keys, ", "))
	}
	// Read the file's key before the environment overwrites it, so the dump can
	// tell "the environment supplied it" from "the environment replaced the one
	// in the file" — the second means the file's key is dead weight, and its
	// absence means an intended override never reached this process.
	fromFile := cfg.Upload.APIKey != ""
	if key := os.Getenv(EnvAPIKey); key != "" {
		cfg.Upload.APIKey = Secret(key)
		cfg.apiKeySource = keyFromEnv
		if fromFile {
			cfg.apiKeySource = keyFromEnvOverFile
		}
	} else if fromFile {
		cfg.apiKeySource = keyFromFile
	}

	dir := filepath.Dir(abs)
	cfg.Store.Path = resolve(dir, cfg.Store.Path)
	cfg.Log.File = resolve(dir, cfg.Log.File)
	cfg.path = abs

	return cfg, nil
}

// withoutKey replaces a parse error in upload.api_key with one that does not
// quote the value. When a value cannot be read, the reader says what it found
// instead — `expected value but found "Zq7Xw9Kp3Lm5Vb2Nc8" instead` — and in
// api_key that is the key, on its way to stderr and the Windows Event Log.
// The line number is kept; the reader's own detail is lost, for that one
// setting only.
func withoutKey(err error) error {
	var pe toml.ParseError
	if !errors.As(err, &pe) {
		return err
	}
	last := pe.LastKey
	if i := strings.LastIndexByte(last, '.'); i >= 0 {
		last = last[i+1:]
	}
	if !strings.EqualFold(last, "api_key") {
		return err
	}
	return fmt.Errorf("line %d: upload.api_key could not be read, and what was found there is not "+
		"shown, because it is the key. Write it as a string in single quotes: api_key = 'your-key'",
		pe.Position.Line)
}

func resolve(base, path string) string {
	if path == "" || filepath.IsAbs(path) {
		return path
	}
	return filepath.Join(base, path)
}

// Redacted renders the configuration as it was actually loaded — defaults
// filled in, relative paths already resolved, the API key replaced by a
// placeholder. It is what the agent writes to the log at startup, so that
// "what did it read?" is answered by the log rather than by opening a file on
// a machine nobody can reach.
//
// The endpoints are shown as scheme, host and path, because a password, a
// query string or a fragment can carry a credential, and this is the text that
// gets pasted into an email to support.
//
// The layout deliberately mirrors the TOML file, section headers included, so
// the dump and the file can be read side by side.
//
// Every field is written out by hand rather than reflected over. The cost is
// real: a field added to Config and not added here is simply missing from the
// dump, with nothing to report it. Part 9 pins that with a test.
func (c Config) Redacted() string {
	var b strings.Builder
	line := func(name string, v any) { fmt.Fprintf(&b, "  %-17s %v\n", name, v) }

	if c.path != "" {
		fmt.Fprintf(&b, "config file %s\n", c.path)
	}
	fmt.Fprintf(&b, "agent_id    %s\n", orNone(c.AgentID))

	if len(c.Sources) == 0 {
		b.WriteString("[[source]]  (none)\n")
	}
	for _, src := range c.Sources {
		b.WriteString("[[source]]\n")
		line("name", orNone(src.Name))
		line("listen", orNone(src.Listen))
	}

	b.WriteString("[store]\n")
	line("path", orNone(c.Store.Path))
	line("retention_days", c.Store.RetentionDays)

	b.WriteString("[upload]\n")
	line("endpoint", orNone(shownURL(c.Upload.Endpoint)))
	line("api_key", c.Upload.APIKey.String()+c.apiKeyOrigin())
	line("batch_max_events", c.Upload.BatchMaxEvents)
	line("batch_max_wait", c.Upload.BatchMaxWait)
	line("timeout", c.Upload.Timeout)
	line("retry_min", c.Upload.RetryMin)
	line("retry_max", c.Upload.RetryMax)

	b.WriteString("[feed]\n")
	line("idle_timeout", c.Feed.IdleTimeout)

	b.WriteString("[status]\n")
	line("listen", orNone(c.Status.Listen))
	line("open", c.Status.Open)
	line("endpoint", orNone(shownURL(c.Status.Endpoint)))
	line("interval", c.Status.Interval)

	b.WriteString("[log]\n")
	line("level", orNone(c.Log.Level))
	line("format", orNone(c.Log.Format))
	line("file", orNone(c.Log.File))
	line("max_size_mb", c.Log.MaxSizeMB)
	line("keep", c.Log.Keep)

	return b.String()
}

// apiKeyOrigin annotates the redacted key with where it came from. Empty when
// there is no key: Secret already prints [not set], and "[not set] (from
// nowhere)" says the same thing twice.
func (c Config) apiKeyOrigin() string {
	switch c.apiKeySource {
	case keyFromFile:
		return " (from the config file)"
	case keyFromEnv:
		return " (from " + EnvAPIKey + ")"
	case keyFromEnvOverFile:
		return " (from " + EnvAPIKey + ", overriding the file)"
	}
	return ""
}

// orNone makes an empty value visible. A blank space in a dump reads as a
// field nobody thought about; "(none)" reads as a field that is deliberately
// unset, which for status.endpoint and log.file is a legitimate choice.
func orNone(s string) string {
	if s == "" {
		return "(none)"
	}
	return s
}

// shownURL is an endpoint as the dump and the errors show it: what was written,
// less a user name and password, a query string and a fragment, any of which
// can carry a credential, and saying so when something was taken out. main's
// redactURL and upload's withoutURL make the same choice for their own output;
// this package can import neither.
//
// It works on the text rather than on url.Parse, so that an address that does
// not parse is still shown, and the operator sees their own typo.
func shownURL(raw string) string {
	shown := raw
	if i := strings.IndexAny(shown, "?#"); i >= 0 {
		shown = shown[:i]
	}
	if i := strings.Index(shown, "://"); i >= 0 {
		authority, path, _ := strings.Cut(shown[i+3:], "/")
		if at := strings.LastIndexByte(authority, '@'); at >= 0 {
			rest := authority[at+1:]
			if strings.Contains(shown[i+3:], "/") {
				rest += "/" + path
			}
			shown = shown[:i+3] + rest
		}
	}
	if shown != raw {
		shown += " (user, query and fragment not shown)"
	}
	return shown
}

func (c Config) Validate() error {
	var problems []error

	if c.AgentID == "" {
		problems = append(problems, errors.New(
			"agent_id is required: it identifies this relay in server-side logs"))
	} else if err := protocol.CheckName(c.AgentID); err != nil {
		// agent_id is not only a label for the far end. It is the name this
		// agent puts at the front of every reply it sends Timing & Scoring, and
		// the wire format has no escaping — so one of these characters in it
		// would corrupt every acknowledgement for the life of the process.
		// Refused here, where somebody is standing at a keyboard, rather than
		// at a race.
		problems = append(problems, fmt.Errorf("agent_id %w", err))
	}

	if len(c.Sources) == 0 {
		problems = append(problems, errors.New(
			"at least one [[source]] is required, or the agent listens for nothing"))
	}

	seenName := map[string]int{}
	seenListen := map[string]int{}

	for i, s := range c.Sources {
		where := fmt.Sprintf("source[%d]", i)
		if s.Name != "" {
			where = fmt.Sprintf("source %q", s.Name)
		}

		switch prev, dup := seenName[s.Name]; {
		case s.Name == "":
			problems = append(problems, fmt.Errorf("%s: name is required", where))
		case dup:
			problems = append(problems, fmt.Errorf("%s: duplicate name, already used by source[%d]", where, prev))
		default:
			seenName[s.Name] = i
		}

		if err := checkListenAddr(s.Listen); err != nil {
			problems = append(problems, fmt.Errorf("%s: listen %w", where, err))
		} else if prev, dup := seenListen[s.Listen]; dup {
			problems = append(problems, fmt.Errorf("%s: listen %q is already used by source[%d]", where, s.Listen, prev))
		} else {
			seenListen[s.Listen] = i
		}
	}

	problems = append(problems, c.Store.validate()...)
	problems = append(problems, c.Upload.validate()...)
	problems = append(problems, c.Feed.validate()...)
	problems = append(problems, c.Status.validate()...)
	problems = append(problems, c.Log.validate()...)

	return errors.Join(problems...)
}

func checkListenAddr(addr string) error {
	if addr == "" {
		return errors.New(`is required, e.g. ":5000" for every interface`)
	}
	_, port, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf(`%q is not host:port (want ":5000" or "127.0.0.1:5000")`, addr)
	}
	n, err := strconv.Atoi(port)
	if err != nil || n < 1 || n > 65535 {
		return fmt.Errorf("%q has an invalid port %q (want 1-65535)", addr, port)
	}
	return nil
}

// loopbackAddr reports whether an address serves only this machine.
//
// An empty host is the case worth naming: ":8090" is not shorthand for
// localhost, it is every interface the machine has — and it is exactly what
// somebody types when they mean "port 8090" and are not thinking about
// reachability.
func loopbackAddr(addr string) bool {
	host, _, err := net.SplitHostPort(addr)
	if err != nil || host == "" {
		return false
	}
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

func (s Store) validate() []error {
	var p []error

	if s.Path == "" {
		p = append(p, errors.New("store.path is required"))
	}
	// store.Open refuses this as well, and the reason is written there: the
	// SQLite driver cuts the connection string at its first '?'. It is checked
	// here too so that validate reports it with every other problem, instead
	// of passing a config that run then rejects.
	if strings.ContainsRune(s.Path, '?') {
		p = append(p, fmt.Errorf("store.path %q cannot contain '?'", s.Path))
	}
	// Pruning only ever removes events already delivered, so it cannot lose
	// anything — but a typo'd 0 should not silently mean "keep nothing".
	if s.RetentionDays < 1 {
		p = append(p, fmt.Errorf(
			"store.retention_days must be at least 1, got %d", s.RetentionDays))
	}
	return p
}

func (u Upload) validate() []error {
	var p []error

	if err := checkHTTPURL(u.Endpoint); err != nil {
		p = append(p, fmt.Errorf("upload.endpoint %w", err))
	}
	if u.APIKey == "" {
		p = append(p, fmt.Errorf(
			"upload.api_key is required: set %s in the environment", EnvAPIKey))
	}
	if u.BatchMaxEvents < 1 {
		p = append(p, fmt.Errorf(
			"upload.batch_max_events must be at least 1, got %d", u.BatchMaxEvents))
	}

	// A slice, not a map: Go randomises map iteration order, which would shuffle
	// the error output between runs and make any test on it flaky.
	for _, d := range []struct {
		name string
		val  Duration
	}{
		{"upload.batch_max_wait", u.BatchMaxWait},
		{"upload.timeout", u.Timeout},
		{"upload.retry_min", u.RetryMin},
		{"upload.retry_max", u.RetryMax},
	} {
		if d.val <= 0 {
			p = append(p, fmt.Errorf("%s must be positive, got %s", d.name, d.val))
		}
	}

	if u.RetryMin > u.RetryMax {
		p = append(p, fmt.Errorf(
			"upload.retry_min (%s) must not exceed upload.retry_max (%s)",
			u.RetryMin, u.RetryMax))
	}
	return p
}

func (f Feed) validate() []error {
	var p []error

	// The watchdog measures silence, so a non-positive timeout would mean every
	// connection is instantly dead. There is no sensible "disabled" value here:
	// a half-open socket that is never dropped costs passings that no longer
	// exist anywhere.
	if f.IdleTimeout <= 0 {
		p = append(p, fmt.Errorf(
			"feed.idle_timeout must be positive, got %s", f.IdleTimeout))
	}
	return p
}

func (s Status) validate() []error {
	var p []error

	// Empty disables the local page — a legitimate choice, not an error.
	if s.Listen != "" {
		if err := checkListenAddr(s.Listen); err != nil {
			p = append(p, fmt.Errorf("status.listen %w", err))
		} else if !s.Open && !loopbackAddr(s.Listen) {
			// status.open is permission, not an address. listen says where the
			// page is served; open says the operator knows that address is not
			// loopback and means it.
			//
			// The page shows live race data — chip codes, times, a runner's
			// progress — and the failure worth refusing to prevent is
			// publishing that to the venue's wifi by typing ":8090" without
			// thinking about the colon. Nothing here changes an address on its
			// own: a boolean that silently moved the page somewhere other than
			// the file says would be worse than the mistake it prevented.
			p = append(p, fmt.Errorf(
				"status.listen %q is not loopback, and status.open is not set: the page "+
					"shows live passings, so reaching it from the network has to be asked "+
					"for. Set open = true if that is what you want, or use 127.0.0.1",
				s.Listen))
		}
	}

	// Empty disables the health ping, and Interval only matters when it is on.
	if s.Endpoint != "" {
		if err := checkHTTPURL(s.Endpoint); err != nil {
			p = append(p, fmt.Errorf("status.endpoint %w", err))
		}
		if s.Interval <= 0 {
			p = append(p, fmt.Errorf(
				"status.interval must be positive when status.endpoint is set, got %s",
				s.Interval))
		}
	}
	return p
}

var (
	logLevels  = []string{"debug", "info", "warn", "error"}
	logFormats = []string{"text", "json"}
)

func (l Log) validate() []error {
	var p []error

	if !slices.Contains(logLevels, l.Level) {
		p = append(p, fmt.Errorf("log.level %q is not one of: %s",
			l.Level, strings.Join(logLevels, ", ")))
	}
	if !slices.Contains(logFormats, l.Format) {
		p = append(p, fmt.Errorf("log.format %q is not one of: %s",
			l.Format, strings.Join(logFormats, ", ")))
	}
	// Rotation bounds the log at roughly MaxSizeMB*(Keep+1). Zero would mean
	// rotating on every line.
	if l.MaxSizeMB < 1 {
		p = append(p, fmt.Errorf("log.max_size_mb must be at least 1, got %d", l.MaxSizeMB))
	}
	if l.Keep < 0 {
		p = append(p, fmt.Errorf("log.keep must not be negative, got %d", l.Keep))
	}
	return p
}

// checkHTTPURL accepts an absolute http or https URL. Plain http is allowed only
// against loopback: the API key rides in a request header, and over http that
// header is plaintext on the venue's wifi.
func checkHTTPURL(raw string) error {
	if raw == "" {
		return errors.New("is required")
	}
	// Every message names the address as shownURL shows it, because these go
	// to stderr and the Event Log, and an endpoint can carry a password.
	shown := shownURL(raw)
	u, err := url.Parse(raw)
	if err != nil {
		// url.Error quotes the whole input, so only its reason is kept.
		if ue, ok := errors.AsType[*url.Error](err); ok {
			err = ue.Err
		}
		return fmt.Errorf("%q is not a URL: %v", shown, err)
	}
	if u.Host == "" {
		return fmt.Errorf(
			"%q has no host (want e.g. https://api.example.com/v1/passings)", shown)
	}
	switch u.Scheme {
	case "https":
		return nil
	case "http":
		if u.Hostname() == "localhost" || net.ParseIP(u.Hostname()).IsLoopback() {
			return nil
		}
		return fmt.Errorf(
			"%q uses http, which sends the API key in plaintext; use https", shown)
	default:
		return fmt.Errorf("%q must be http or https, got scheme %q", shown, u.Scheme)
	}
}
