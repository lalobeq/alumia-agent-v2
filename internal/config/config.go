package config

import (
	"fmt"
	"os"
	"path/filepath"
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
	Sources []Source `toml:"sources"`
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
		return cfg, fmt.Errorf("failed to decode config file %s: %w", abs, err)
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
