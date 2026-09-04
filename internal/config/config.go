package config

import (
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/BurntSushi/toml"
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

type Upload struct {
	Endpoint       string   `toml:"endpoint"`
	APIKey         string   `toml:"api_key"`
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
}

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
			IdleTimeout: Duration(10 * time.Second),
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
		return cfg, fmt.Errorf("reading config %s: %w", abs, err)
	}

	if undecoded := md.Undecoded(); len(undecoded) > 0 {
		keys := make([]string, len(undecoded))
		for i, k := range undecoded {
			keys[i] = k.String()
		}
		return cfg, fmt.Errorf("unknown config keys in %s: %s", abs, strings.Join(keys, ", "))
	}
	if key := os.Getenv(EnvAPIKey); key != "" {
		cfg.Upload.APIKey = key
	}
	dir := filepath.Dir(abs)
	cfg.Store.Path = resolve(dir, cfg.Store.Path)
	cfg.Log.File = resolve(dir, cfg.Log.File)

	return cfg, nil
}

func resolve(base, path string) string {
	if path == "" || filepath.IsAbs(path) {
		return path
	}
	return filepath.Join(base, path)
}

func (c Config) Validate() error {
	var problems []error

	if c.AgentID == "" {
		problems = append(problems, errors.New(
			"agent_id is required: it identifies this relay in server-side logs"))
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

func (s Store) validate() []error {
	var p []error

	if s.Path == "" {
		p = append(p, errors.New("store.path is required"))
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
	u, err := url.Parse(raw)
	if err != nil {
		return fmt.Errorf("%q is not a URL: %w", raw, err)
	}
	if u.Host == "" {
		return fmt.Errorf(
			"%q has no host (want e.g. https://api.example.com/v1/passings)", raw)
	}
	switch u.Scheme {
	case "https":
		return nil
	case "http":
		if u.Hostname() == "localhost" || net.ParseIP(u.Hostname()).IsLoopback() {
			return nil
		}
		return fmt.Errorf(
			"%q uses http, which sends the API key in plaintext; use https", raw)
	default:
		return fmt.Errorf("%q must be http or https, got scheme %q", raw, u.Scheme)
	}
}
