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
	"unicode"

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
	// Every key is lower case, and any other spelling is refused. The reader
	// matches keys to settings ignoring case, so a file setting retention_days
	// = 30 and then Retention_Days = 1 loaded with 1, and nothing said the
	// first had been replaced. A true duplicate the reader refuses itself.
	var shouted []string
	for _, k := range md.Keys() {
		for _, part := range k {
			if part != strings.ToLower(part) {
				shouted = append(shouted, k.String())
				break
			}
		}
	}
	if len(shouted) > 0 {
		return cfg, fmt.Errorf("config keys in %s are written in lower case, and these are not: %s. "+
			"Keys are matched ignoring case, so a second spelling of a setting would replace the first "+
			"without a word", abs, strings.Join(shouted, ", "))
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
// gets pasted into an email to support. A value with a character that does not
// print, a tab in a path say, is shown quoted, so that it can be seen.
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

// APIKeyInFile reports whether the config file itself holds an upload key,
// whatever the environment then did to it. service install asks, because a
// Windows service does not get the environment of whoever installed it: a key
// that came only from there is a key the service will not have.
func (c Config) APIKeyInFile() bool {
	return c.apiKeySource == keyFromFile || c.apiKeySource == keyFromEnvOverFile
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
//
// A value with a character that does not print is quoted, so the character
// shows as \t or \r. Printed raw, a carriage return sent the cursor back and
// the rest of the line overwrote the start of it.
func orNone(s string) string {
	if s == "" {
		return "(none)"
	}
	if strings.IndexFunc(s, func(r rune) bool { return !unicode.IsPrint(r) }) >= 0 {
		return strconv.Quote(s)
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
	} else if hasControl(c.AgentID) {
		problems = append(problems, fmt.Errorf("agent_id %q contains a control character", c.AgentID))
	}

	if len(c.Sources) == 0 {
		problems = append(problems, errors.New(
			"at least one [[source]] is required, or the agent listens for nothing"))
	}

	seenName := map[string]int{}
	var listening []listenAt // the sources whose address passed, in order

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
		case hasControl(s.Name):
			problems = append(problems, fmt.Errorf("%s: name contains a control character", where))
		default:
			seenName[s.Name] = i
		}

		if err := checkListenAddr(s.Listen); err != nil {
			problems = append(problems, fmt.Errorf("%s: listen %w", where, err))
		} else if prev, dup := socketTaken(listening, s.Listen); dup {
			problems = append(problems, fmt.Errorf("%s: listen %q is already used by source[%d] (%q)",
				where, s.Listen, prev, c.Sources[prev].Listen))
		} else {
			listening = append(listening, listenAt{source: i, addr: s.Listen})
		}
	}

	// The status page is a socket like the sources, and was never compared
	// with them. With a source on ":5000" and the page on "127.0.0.1:5000",
	// both bound, and Timing & Scoring on the same PC reached the page: its
	// passings went to an HTTP server and were never acknowledged.
	if c.Status.Listen != "" && checkListenAddr(c.Status.Listen) == nil {
		if prev, dup := socketTaken(listening, c.Status.Listen); dup {
			problems = append(problems, fmt.Errorf(
				"status.listen %q is already used by source[%d] (%q): an exporter connecting "+
					"there could reach the status page instead", c.Status.Listen, prev, c.Sources[prev].Listen))
		}
	}

	problems = append(problems, c.Store.validate()...)
	problems = append(problems, c.Upload.validate()...)
	problems = append(problems, c.Feed.validate()...)
	problems = append(problems, c.Status.validate()...)
	problems = append(problems, c.Log.validate()...)
	problems = append(problems, c.checkFiles()...)

	return errors.Join(problems...)
}

// listenAt is a source whose address passed checkListenAddr.
type listenAt struct {
	source int
	addr   string
}

// hasControl reports whether s contains a control character: a tab, a line
// break, a backspace. None belongs in any setting here, and the commonest way
// to get one is a Windows path in double quotes.
func hasControl(s string) bool { return strings.IndexFunc(s, unicode.IsControl) >= 0 }

// socketTaken reports which of the addresses already accepted, if any, is the
// socket addr would bind. Two addresses are one socket when they share a port
// and one of them is every address, or they are the same address. Compared as
// text, ":5000" and "0.0.0.0:5000" passed, and the second then failed to bind.
// Two different addresses on one port, 127.0.0.1 and 192.168.1.10, the system
// allows, and so does this.
func socketTaken(accepted []listenAt, addr string) (int, bool) {
	host, port := socket(addr)
	for _, a := range accepted {
		h, p := socket(a.addr)
		if p == port && (h == "" || host == "" || h == host) {
			return a.source, true
		}
	}
	return 0, false
}

// socket reads an address checkListenAddr accepted into what it binds: a port
// as a number, so "05000" is 5000, and a host that is "" for every address.
// localhost is read as 127.0.0.1, which is what Go binds for it.
func socket(addr string) (host string, port int) {
	host, p, _ := net.SplitHostPort(addr)
	port, _ = strconv.Atoi(p)
	if host == "localhost" {
		return "127.0.0.1", port
	}
	if ip := net.ParseIP(host); ip != nil {
		if ip.IsUnspecified() {
			return "", port
		}
		return ip.String(), port
	}
	return strings.ToLower(host), port
}

// checkFiles refuses two settings that name one file. Every file the agent
// reads or writes has to be its own: a log file that is the outbox was renamed
// away when the log rotated, and with it every passing not yet uploaded; the
// next start found a text file where the outbox was. Found by the verifier on
// 20 Nov 2026.
func (c Config) checkFiles() []error {
	var p []error
	if c.Log.File != "" {
		// SQLite keeps up to three more files beside the outbox.
		for _, suffix := range []string{"", "-wal", "-shm", "-journal"} {
			if sameFile(c.Log.File, c.Store.Path+suffix) {
				p = append(p, fmt.Errorf("log.file %q is the outbox's own file (store.path %q): "+
					"rotating the log renames it, and with it every passing not yet sent",
					c.Log.File, c.Store.Path))
				break
			}
		}
		if sameFile(c.Log.File, c.path) {
			p = append(p, fmt.Errorf("log.file %q is the config file: rotating the log renames it", c.Log.File))
		}
	}
	if sameFile(c.Store.Path, c.path) {
		p = append(p, fmt.Errorf("store.path %q is the config file", c.Store.Path))
	}
	return p
}

// sameFile reports whether two paths name one file, as far as the text can
// tell. Case is ignored, because Windows ignores it in file names, and so does
// the Mac this is developed on.
func sameFile(a, b string) bool {
	return a != "" && b != "" && strings.EqualFold(filepath.Clean(a), filepath.Clean(b))
}

// checkPath refuses a path that cannot mean on Windows what it appears to. The
// rules are on the text rather than left to path/filepath, so that they hold,
// and can be tested, on the Mac this is developed on too. key is the setting's
// name inside its table, for the example in the message.
//
// A colon is allowed only in a drive letter at the very start, followed by \
// or /. "D:outbox.db" names whatever folder was last current on drive D, and
// Load, seeing a path that is not absolute, joins it to the config file's
// folder as C:\Alumia\D:outbox.db, which is not a legal name. On a Mac, Load
// joins C:\Alumia\outbox.db the same way, so that is refused there too.
func checkPath(field, key, p string) error {
	if hasControl(p) {
		return fmt.Errorf("%s %q contains a control character. In double quotes, TOML reads "+
			`\t, \r, \b and \n in a Windows path as a tab, a carriage return, a backspace and a `+
			`line break: write the path in single quotes instead, as in %s = 'C:\Alumia\%s'`,
			field, p, key, exampleFile[key])
	}
	rest := p
	if len(p) >= 2 && p[1] == ':' && ('a' <= p[0]|0x20 && p[0]|0x20 <= 'z') {
		if len(p) < 3 || (p[2] != '\\' && p[2] != '/') {
			return fmt.Errorf(`%s %q names drive %s with no \ after it, which on Windows means `+
				`whichever folder was last current on that drive. Write the whole path, as in `+
				`%s = '%s\Alumia\%s'`, field, p, p[:2], key, p[:2], exampleFile[key])
		}
		rest = p[2:]
	}
	if strings.Contains(rest, ":") {
		return fmt.Errorf(`%s %q has a ":" that is not a drive letter at the start. On Windows `+
			`a path is written whole and in single quotes, as in %s = 'C:\Alumia\%s'`,
			field, p, key, exampleFile[key])
	}
	return nil
}

var exampleFile = map[string]string{"path": "outbox.db", "file": "relay.log"}

func checkListenAddr(addr string) error {
	if addr == "" {
		return errors.New(`is required, e.g. ":5000" for every interface`)
	}
	// A space is not part of any host, and " :5000" otherwise passed here
	// and failed only when the socket was opened.
	if strings.IndexFunc(addr, func(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) }) >= 0 {
		return fmt.Errorf("%q contains a space or a control character", addr)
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
	// A share rather than a disk in this PC. SQLite's write-ahead log, which
	// the outbox uses, does not work over a network file system. A mapped
	// drive letter is a share too and is not caught: telling one from a disk
	// needs a Windows call that nothing here can test.
	if strings.HasPrefix(s.Path, `\\`) || strings.HasPrefix(s.Path, "//") {
		p = append(p, fmt.Errorf(`store.path %q is a network path: the outbox has to be on a disk `+
			`in this PC, because SQLite's write-ahead log does not work over a network`, s.Path))
	} else if err := checkPath("store.path", "path", s.Path); err != nil {
		p = append(p, err)
	}
	// Pruning only ever removes events already delivered, so it cannot lose
	// anything — but a typo'd 0 should not silently mean "keep nothing". The
	// ceiling is a hundred years: the agent turns days into a time.Duration,
	// and 213504 days wrapped round to 25 minutes.
	if s.RetentionDays < 1 || s.RetentionDays > maxRetentionDays {
		p = append(p, fmt.Errorf(
			"store.retention_days must be from 1 to %d, got %d", maxRetentionDays, s.RetentionDays))
	}
	return p
}

// The limits on numbers. A floor stops a value that keeps a processor busy on
// the timing PC or a server hammered; a ceiling stops one that overflows a
// time.Duration further on, or breaks a promise the server contract makes.
// The drills harness runs inside them, at 50ms, 250ms, 2s and 10s.
const (
	minWait          = Duration(10 * time.Millisecond) // retry_min, retry_max, batch_max_wait
	maxRetryWait     = Duration(10 * time.Minute)      // retry_max; the upload package's cap on Retry-After
	minTimeout       = Duration(time.Second)
	maxTimeout       = Duration(15 * time.Second) // the contract: "a maximum of 15 seconds"
	maxBatchEvents   = 200                        // the contract: "a maximum of 200"
	minIdleTimeout   = Duration(time.Second)
	maxIdleTimeout   = Duration(24 * time.Hour)
	minInterval      = Duration(time.Second)
	maxRetentionDays = 36500
	maxLogSizeMB     = 10240
)

// checkRange refuses a duration below min or, when max is not zero, above it.
func checkRange(name string, d, min, max Duration) error {
	if d < min || (max != 0 && d > max) {
		if max == 0 {
			return fmt.Errorf("%s must be at least %s, got %s", name, min, d)
		}
		return fmt.Errorf("%s must be from %s to %s, got %s", name, min, max, d)
	}
	return nil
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
	// The ceiling is the server contract's: the server is built to expect at
	// most 200 events in one request.
	if u.BatchMaxEvents < 1 || u.BatchMaxEvents > maxBatchEvents {
		p = append(p, fmt.Errorf(
			"upload.batch_max_events must be from 1 to %d, got %d", maxBatchEvents, u.BatchMaxEvents))
	}

	// A slice, not a map: Go randomises map iteration order, which would shuffle
	// the error output between runs and make any test on it flaky.
	//
	// A wait of 1ns passed when only zero was refused, and kept a processor
	// busy: the drain went round its loop as fast as it could. The timeout's
	// ceiling is the contract's again, which promises the server an answer is
	// waited for 15 seconds at most.
	//
	// retry_max is the longest wait between failed upload passes, and new
	// passings do not cut that wait short, so 24h, which passed, let one wait
	// last most of a day. Its ceiling is the longest the agent honours from a
	// server's Retry-After, and upload.New refuses the same. retry_min needs
	// no ceiling of its own: it may not exceed retry_max.
	for _, d := range []struct {
		name     string
		val      Duration
		min, max Duration
	}{
		{"upload.batch_max_wait", u.BatchMaxWait, minWait, 0},
		{"upload.timeout", u.Timeout, minTimeout, maxTimeout},
		{"upload.retry_min", u.RetryMin, minWait, 0},
		{"upload.retry_max", u.RetryMax, minWait, maxRetryWait},
	} {
		if err := checkRange(d.name, d.val, d.min, d.max); err != nil {
			p = append(p, err)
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
	//
	// The ceiling was first set because the listener's message limit is four
	// times this, and 999999h, typed to mean "never", made that negative: every
	// connection was dropped the moment it opened. The listener's ten-minute
	// floor now turns a result like that into ten minutes. The ceiling stays for
	// the reason above: a connection that is never dropped holds its slot for
	// good.
	if err := checkRange("feed.idle_timeout", f.IdleTimeout, minIdleTimeout, maxIdleTimeout); err != nil {
		p = append(p, err)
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
		if s.Interval < minInterval {
			p = append(p, fmt.Errorf(
				"status.interval must be at least %s when status.endpoint is set, got %s",
				minInterval, s.Interval))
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
	if l.File != "" {
		if err := checkPath("log.file", "file", l.File); err != nil {
			p = append(p, err)
		}
	}
	// Rotation bounds the log at roughly MaxSizeMB*(Keep+1). Zero would mean
	// rotating on every line; the ceiling is 10GB, which no timing PC should
	// give to a log.
	if l.MaxSizeMB < 1 || l.MaxSizeMB > maxLogSizeMB {
		p = append(p, fmt.Errorf("log.max_size_mb must be from 1 to %d, got %d", maxLogSizeMB, l.MaxSizeMB))
	}
	// At least one. The rotation library reads 0 as "keep every old file",
	// not "keep none", so 0 passed and the bound above did not hold: the log
	// grew until the disk was full and the outbox could not write. There is
	// no way to ask it to keep none.
	if l.Keep < 1 {
		p = append(p, fmt.Errorf("log.keep must be at least 1, got %d: the log rotation reads 0 as "+
			"keep every old file", l.Keep))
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
