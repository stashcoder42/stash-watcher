package watcher

import (
	"flag"
	"fmt"
	"time"
)

// Timings control when a changed directory is ready to scan.
type Timings struct {
	// Quiet is how long a directory must go without events.
	Quiet time.Duration
	// Settle is how long every changed file in it must keep the same size and mtime.
	Settle time.Duration
	// MaxWait caps the wait from a directory's first event; past it the
	// directory is ready even if it never settled.
	MaxWait time.Duration
	// Tick is how often pending directories are re-checked.
	Tick time.Duration
}

// DefaultTimings are the epic's defaults: 30s quiet, 15s settle, 30 min cap.
func DefaultTimings() Timings {
	return Timings{
		Quiet:   30 * time.Second,
		Settle:  15 * time.Second,
		MaxWait: 30 * time.Minute,
		Tick:    time.Second,
	}
}

// Validate rejects non-positive durations.
func (t Timings) Validate() error {
	for name, d := range map[string]time.Duration{
		"quiet": t.Quiet, "settle": t.Settle, "max-wait": t.MaxWait, "tick": t.Tick,
	} {
		if d <= 0 {
			return fmt.Errorf("%s must be positive, got %s", name, d)
		}
	}
	return nil
}

// Timing flag names and the environment variables that set their defaults.
const (
	EnvQuiet   = "WATCH_QUIET"
	EnvSettle  = "WATCH_SETTLE"
	EnvMaxWait = "WATCH_MAX_WAIT"
)

// RegisterTimingFlags adds -quiet, -settle and -max-wait to fs. Each flag's
// default is t's value, overridden by its environment variable (a Go
// duration such as "45s") when set; an explicit flag wins over both.
// getenv is os.Getenv in production.
func RegisterTimingFlags(fs *flag.FlagSet, t *Timings, getenv func(string) string) error {
	for _, def := range []struct {
		flag, env, usage string
		dst              *time.Duration
	}{
		{"quiet", EnvQuiet, "time a directory must go without events before it is scanned", &t.Quiet},
		{"settle", EnvSettle, "time changed files must keep the same size and mtime", &t.Settle},
		{"max-wait", EnvMaxWait, "scan a directory after this long even if it never settles", &t.MaxWait},
	} {
		if v := getenv(def.env); v != "" {
			d, err := time.ParseDuration(v)
			if err != nil {
				return fmt.Errorf("%s: %w", def.env, err)
			}
			*def.dst = d
		}
		fs.DurationVar(def.dst, def.flag, *def.dst, def.usage+" (env "+def.env+")")
	}
	return nil
}
