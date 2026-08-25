// This package loads and validates the configuration for the relay agent.
package config

import (
	"fmt"
	"time"
)

// Source is one listener. The agent never dials out. MyLaps T&S is
// configured with our address and connects to us.
type Source struct {
	// Name identifies this listener in logs and on the status page
	Name string `toml:"name"`

	// Listen is the bind address in host:port form.
	Listen string `toml:"listen"`
}

// Store is the local durable buffer. Every passing lands here before
// any other thing happens. In case internet connection fails.
type Store struct {
	// Path is the database file
	Path string `toml:"path"`

	// RetentionDays refers to how long events are kept in the
	// local store before being deleted.
	RetentionDays int `toml:"retention_days"`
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
