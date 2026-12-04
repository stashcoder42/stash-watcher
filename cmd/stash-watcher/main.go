// Command stash-watcher watches stash library paths and triggers scans over GraphQL.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/stashcoder42/stash-watcher/internal/pipeline"
	"github.com/stashcoder42/stash-watcher/internal/stash"
	"github.com/stashcoder42/stash-watcher/internal/status"
	"github.com/stashcoder42/stash-watcher/internal/version"
	"github.com/stashcoder42/stash-watcher/internal/watcher"
)

// listFlag collects a repeatable string flag.
type listFlag []string

func (l *listFlag) String() string     { return strings.Join(*l, ",") }
func (l *listFlag) Set(v string) error { *l = append(*l, v); return nil }

// Environment variables read at start-up.
const (
	envStashURL       = "STASH_URL"
	envAPIKey         = "STASH_API_KEY"
	envIdentify       = "WATCH_IDENTIFY"
	envDryRun         = "WATCH_DRY_RUN"
	envConfigInterval = "WATCH_CONFIG_INTERVAL"
	envPurgeDays      = "WATCH_PURGE_DAYS"
	envHTTPAddr       = "WATCH_HTTP_ADDR"
	envLogLevel       = "WATCH_LOG_LEVEL"
	envLogFormat      = "WATCH_LOG_FORMAT"
)

func main() {
	if err := run(); err != nil {
		slog.Error("exiting", "err", err)
		os.Exit(1)
	}
}

func run() error {
	fs := flag.NewFlagSet("stash-watcher", flag.ExitOnError)
	showVersion := fs.Bool("version", false, "print version and exit")
	stashURL := fs.String("stash-url", envOr(envStashURL, "http://localhost:9999"), "stash base URL (env "+envStashURL+"); the API key comes from env "+envAPIKey)
	identify, err := envBool(envIdentify, true)
	if err != nil {
		return err
	}
	dryRun, err := envBool(envDryRun, false)
	if err != nil {
		return err
	}
	fs.BoolVar(&identify, "identify", identify, "run identify with stash's saved defaults after each scan (env "+envIdentify+")")
	fs.BoolVar(&dryRun, "dry-run", dryRun, "log scan and identify calls instead of making them (env "+envDryRun+")")
	configInterval, err := registerConfigInterval(fs, os.Getenv)
	if err != nil {
		return err
	}
	purgeDays, err := registerPurgeDays(fs, os.Getenv)
	if err != nil {
		return err
	}
	httpAddr := fs.String("http-addr", envOr(envHTTPAddr, ":9998"), "listen address for /healthz and /status (env "+envHTTPAddr+")")
	logLevel := fs.String("log-level", envOr(envLogLevel, "info"), "log level: debug, info, warn or error (env "+envLogLevel+")")
	logFormat := fs.String("log-format", envOr(envLogFormat, "text"), "log format: text (logfmt) or json (env "+envLogFormat+")")
	var ignorePaths, ignoreNames listFlag
	fs.Var(&ignorePaths, "ignore-path", "directory tree to ignore, besides stash's generated, cache and blobs paths (repeatable)")
	fs.Var(&ignoreNames, "ignore-name", "base-name glob to ignore, added to "+strings.Join(watcher.DefaultIgnoreNames, " ")+" (repeatable)")
	timings := watcher.DefaultTimings()
	if err := watcher.RegisterTimingFlags(fs, &timings, os.Getenv); err != nil {
		return err
	}
	if err := fs.Parse(os.Args[1:]); err != nil {
		return err
	}

	if *showVersion {
		fmt.Println(version.String())
		return nil
	}
	log, err := newLogger(os.Stderr, *logLevel, *logFormat)
	if err != nil {
		return err
	}
	slog.SetDefault(log)
	if *configInterval <= 0 {
		return fmt.Errorf("config-interval must be positive, got %s", *configInterval)
	}
	if *purgeDays < 0 {
		return fmt.Errorf("purge-days must not be negative, got %d", *purgeDays)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// The HTTP server starts first so probes get an answer (503) while
	// stash is still unreachable; the engine's status joins once it exists.
	rec := status.NewRecorder(nil)
	var engine atomic.Pointer[watcher.Engine]
	srv := &status.Server{
		Recorder: rec,
		Version:  version.String(),
		DryRun:   dryRun,
		Engine: func() watcher.Status {
			if e := engine.Load(); e != nil {
				return e.Status()
			}
			return watcher.Status{}
		},
	}
	_, httpDone, err := srv.ListenAndServe(ctx, *httpAddr, log)
	if err != nil {
		return fmt.Errorf("http: %w", err)
	}
	log.Info("starting", "version", version.String(), "stash", *stashURL, "identify", identify, "dryRun", dryRun, "purgeDays", *purgeDays)

	client := stash.NewClient(*stashURL, os.Getenv(envAPIKey), nil)
	poller := &pipeline.ConfigPoller{
		Source:      client,
		Interval:    *configInterval,
		ExtraIgnore: ignorePaths,
		IgnoreNames: slices.Concat(watcher.DefaultIgnoreNames, ignoreNames),
		Logger:      log,
		Status:      rec,
	}
	roots, filter, err := poller.Load(ctx)
	if err != nil {
		if ctx.Err() != nil {
			return <-httpDone
		}
		return err
	}
	eng, err := watcher.New(watcher.Options{Roots: roots, Filter: filter, Timings: timings, Logger: log})
	if err != nil {
		return err
	}
	engine.Store(eng)
	sched := pipeline.NewScheduler(pipeline.SchedulerOptions{
		API:      client,
		Config:   poller.Current,
		Identify: identify,
		DryRun:   dryRun,
		PurgeAge: time.Duration(*purgeDays) * 24 * time.Hour,
		Logger:   log,
		Status:   rec,
	})

	go poller.Run(ctx, eng)
	schedDone := make(chan struct{})
	go func() {
		defer close(schedDone)
		sched.Run(ctx, eng.Batches())
	}()
	err = eng.Run(ctx)
	stop()
	<-schedDone
	return errors.Join(err, <-httpDone)
}

// registerConfigInterval adds -config-interval to fs. Its default is
// pipeline.DefaultConfigInterval, overridden by WATCH_CONFIG_INTERVAL (a Go
// duration) when set; an explicit flag wins over both. getenv is os.Getenv
// in production.
func registerConfigInterval(fs *flag.FlagSet, getenv func(string) string) (*time.Duration, error) {
	d := pipeline.DefaultConfigInterval
	if v := getenv(envConfigInterval); v != "" {
		var err error
		if d, err = time.ParseDuration(v); err != nil {
			return nil, fmt.Errorf("%s: %w", envConfigInterval, err)
		}
	}
	fs.DurationVar(&d, "config-interval", d, "how often stash's configuration is re-read (env "+envConfigInterval+")")
	return &d, nil
}

// defaultPurgeDays is how long a file stays marked missing before the daily
// purge deletes it from stash.
const defaultPurgeDays = 14

// registerPurgeDays adds -purge-days to fs: defaultPurgeDays, overridden by
// WATCH_PURGE_DAYS when set, and by the flag over both. 0 turns the purge
// off. getenv is os.Getenv in production.
func registerPurgeDays(fs *flag.FlagSet, getenv func(string) string) (*int, error) {
	days := defaultPurgeDays
	if v := getenv(envPurgeDays); v != "" {
		var err error
		if days, err = strconv.Atoi(v); err != nil {
			return nil, fmt.Errorf("%s: %w", envPurgeDays, err)
		}
	}
	fs.IntVar(&days, "purge-days", days, "once a day, purge files missing for longer than this many days; 0 turns the purge off (env "+envPurgeDays+")")
	return &days, nil
}

// newLogger returns a slog logger writing to w at level in format (text or
// json).
func newLogger(w io.Writer, level, format string) (*slog.Logger, error) {
	var lv slog.Level
	if err := lv.UnmarshalText([]byte(level)); err != nil {
		return nil, fmt.Errorf("log level: %w", err)
	}
	opts := &slog.HandlerOptions{Level: lv}
	switch strings.ToLower(format) {
	case "text":
		return slog.New(slog.NewTextHandler(w, opts)), nil
	case "json":
		return slog.New(slog.NewJSONHandler(w, opts)), nil
	}
	return nil, fmt.Errorf("log format %q: want text or json", format)
}

func envOr(name, def string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return def
}

func envBool(name string, def bool) (bool, error) {
	v := os.Getenv(name)
	if v == "" {
		return def, nil
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		return false, fmt.Errorf("%s: %w", name, err)
	}
	return b, nil
}
