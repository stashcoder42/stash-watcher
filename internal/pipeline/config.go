// Package pipeline connects the watch engine to stash: it feeds the engine
// stash's library paths and excludes, and turns ready directories into one
// scan job at a time, each followed by identify.
package pipeline

import (
	"context"
	"log/slog"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/stashcoder42/stash-watcher/internal/stash"
	"github.com/stashcoder42/stash-watcher/internal/status"
	"github.com/stashcoder42/stash-watcher/internal/watcher"
)

// WatchSpec is what the engine is configured from: the library roots and
// the filter inputs derived from stash's configuration.
type WatchSpec struct {
	Roots []string
	// DirExcludes holds, per library root, the patterns that skip a
	// directory under it.
	DirExcludes map[string][]string
	IgnorePaths []string
}

// SpecFromConfig derives the watch spec from stash's configuration.
//
// Stash skips a whole directory during a scan only when it matches the
// video, audio and image exclude lists of its library at once (an excluded
// media type counts as matching; internal/manager/task_scan.go scanFilter).
// The audio list is not in the GraphQL API, so a directory is skipped only
// in libraries that exclude audio, and only for patterns present in both the
// video and image lists (or in the video list when the library also excludes
// images). This never skips a directory stash would scan; at worst it
// watches a directory stash then ignores. Stash's generated, cache and blobs
// paths are ignored, plus extraIgnore.
func SpecFromConfig(cfg *stash.Config, extraIgnore []string) WatchSpec {
	spec := WatchSpec{DirExcludes: map[string][]string{}}
	for _, lib := range cfg.Libraries {
		if lib.Path == "" {
			continue
		}
		root := filepath.Clean(lib.Path)
		spec.Roots = append(spec.Roots, root)
		var pats []string
		if lib.ExcludeAudio {
			if lib.ExcludeImage {
				pats = slices.Clone(cfg.VideoExcludes)
			} else {
				pats = intersect(cfg.VideoExcludes, cfg.ImageExcludes)
			}
		}
		spec.DirExcludes[root] = pats
	}
	slices.Sort(spec.Roots)
	spec.Roots = slices.Compact(spec.Roots)
	for _, p := range append([]string{cfg.GeneratedPath, cfg.CachePath, cfg.BlobsPath}, extraIgnore...) {
		if p != "" {
			spec.IgnorePaths = append(spec.IgnorePaths, filepath.Clean(p))
		}
	}
	return spec
}

// intersect returns the patterns of a that also appear in b, comparing them
// as stash compiles them (a leading (?i) is implied).
func intersect(a, b []string) []string {
	norm := func(p string) string { return strings.TrimPrefix(p, "(?i)") }
	var out []string
	for _, p := range a {
		if slices.ContainsFunc(b, func(q string) bool { return norm(q) == norm(p) }) {
			out = append(out, p)
		}
	}
	return out
}

// Filter builds the engine filter for spec.
func (s WatchSpec) Filter(ignoreNames []string) (*watcher.Filter, error) {
	f, err := watcher.NewFilter(nil, s.IgnorePaths, ignoreNames)
	if err != nil {
		return nil, err
	}
	for _, root := range s.Roots {
		if err := f.ExcludeDirsUnder(root, s.DirExcludes[root]); err != nil {
			return nil, err
		}
	}
	return f, nil
}

// ConfigSource reads stash's configuration.
type ConfigSource interface {
	Configuration(ctx context.Context) (*stash.Config, error)
}

// Reconfigurer is the part of the engine the poller drives.
type Reconfigurer interface {
	Reconfigure(ctx context.Context, roots []string, filter *watcher.Filter) error
}

// DefaultConfigInterval is how often the configuration is re-read unless
// WATCH_CONFIG_INTERVAL or -config-interval says otherwise.
const DefaultConfigInterval = 10 * time.Minute

// DefaultConfigRetry is how soon a failed configuration read is retried
// when Retry is unset (capped at Interval).
const DefaultConfigRetry = 10 * time.Second

// ConfigPoller keeps the latest stash configuration and reconfigures the
// engine when the watch spec derived from it changes.
type ConfigPoller struct {
	Source ConfigSource
	// Interval is the wait between configuration reads while stash answers.
	Interval time.Duration
	// Retry is the wait after a failed read, so start-up and /healthz
	// recover soon after stash comes back instead of a whole Interval
	// later. Zero means DefaultConfigRetry; it never exceeds Interval.
	Retry       time.Duration
	ExtraIgnore []string
	IgnoreNames []string
	Logger      *slog.Logger
	// Status, if set, records whether each configuration read reached
	// stash, and configuration errors.
	Status *status.Recorder

	current atomic.Pointer[stash.Config]
	spec    WatchSpec
}

// Current returns the last configuration read, or nil before the first.
func (p *ConfigPoller) Current() *stash.Config { return p.current.Load() }

// retry returns the wait after a failed read.
func (p *ConfigPoller) retry() time.Duration {
	r := p.Retry
	if r <= 0 {
		r = DefaultConfigRetry
	}
	return min(r, p.Interval)
}

// Load reads the configuration, retrying every Retry until it succeeds
// or ctx ends, and returns the initial roots and filter.
func (p *ConfigPoller) Load(ctx context.Context) ([]string, *watcher.Filter, error) {
	for {
		cfg, err := p.Source.Configuration(ctx)
		if ctx.Err() == nil {
			p.Status.StashContact(err)
		}
		if err == nil {
			spec := SpecFromConfig(cfg, p.ExtraIgnore)
			f, ferr := spec.Filter(p.IgnoreNames)
			if ferr != nil {
				p.Status.Error("config", ferr)
				return nil, nil, ferr
			}
			p.current.Store(cfg)
			p.spec = spec
			return spec.Roots, f, nil
		}
		p.Logger.Warn("cannot read stash configuration; retrying", "err", err, "in", p.retry())
		select {
		case <-ctx.Done():
			return nil, nil, ctx.Err()
		case <-time.After(p.retry()):
		}
	}
}

// Run re-reads the configuration every Interval until ctx ends, or every
// Retry after a failed read. Call Load first.
func (p *ConfigPoller) Run(ctx context.Context, eng Reconfigurer) {
	t := time.NewTimer(p.Interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		wait := p.Interval
		if err := p.Poll(ctx, eng); err != nil && ctx.Err() == nil {
			wait = p.retry()
			p.Logger.Warn("cannot refresh stash configuration", "err", err, "retryIn", wait)
		}
		t.Reset(wait)
	}
}

// Poll reads the configuration once and reconfigures eng if the watch spec
// changed.
func (p *ConfigPoller) Poll(ctx context.Context, eng Reconfigurer) error {
	cfg, err := p.Source.Configuration(ctx)
	if ctx.Err() == nil {
		p.Status.StashContact(err)
	}
	if err != nil {
		return err
	}
	p.current.Store(cfg)
	spec := SpecFromConfig(cfg, p.ExtraIgnore)
	if reflect.DeepEqual(spec, p.spec) {
		return nil
	}
	f, err := spec.Filter(p.IgnoreNames)
	if err != nil {
		p.Status.Error("config", err)
		return err
	}
	if err := eng.Reconfigure(ctx, spec.Roots, f); err != nil {
		return err
	}
	p.Logger.Info("stash library configuration changed", "roots", spec.Roots)
	p.spec = spec
	return nil
}
