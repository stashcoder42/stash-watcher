// Command stash-watcher watches stash library paths and triggers scans over GraphQL.
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/stashcoder42/stash-watcher/internal/pipeline"
	"github.com/stashcoder42/stash-watcher/internal/stash"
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
)

func main() {
	if err := run(); err != nil {
		fmt.Println("stash-watcher:", err)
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
	configInterval := 60 * time.Second
	if v := os.Getenv(envConfigInterval); v != "" {
		if configInterval, err = time.ParseDuration(v); err != nil {
			return fmt.Errorf("%s: %w", envConfigInterval, err)
		}
	}
	fs.DurationVar(&configInterval, "config-interval", configInterval, "how often stash's configuration is re-read (env "+envConfigInterval+")")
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

	fmt.Println(version.String())
	if *showVersion {
		return nil
	}
	if configInterval <= 0 {
		return fmt.Errorf("config-interval must be positive, got %s", configInterval)
	}

	log := slog.Default()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	client := stash.NewClient(*stashURL, os.Getenv(envAPIKey), nil)
	poller := &pipeline.ConfigPoller{
		Source:      client,
		Interval:    configInterval,
		ExtraIgnore: ignorePaths,
		IgnoreNames: slices.Concat(watcher.DefaultIgnoreNames, ignoreNames),
		Logger:      log,
	}
	roots, filter, err := poller.Load(ctx)
	if err != nil {
		if ctx.Err() != nil {
			return nil
		}
		return err
	}
	eng, err := watcher.New(watcher.Options{Roots: roots, Filter: filter, Timings: timings, Logger: log})
	if err != nil {
		return err
	}
	sched := pipeline.NewScheduler(pipeline.SchedulerOptions{
		API:      client,
		Config:   poller.Current,
		Identify: identify,
		DryRun:   dryRun,
		Logger:   log,
	})
	log.Info("starting", "stash", *stashURL, "identify", identify, "dryRun", dryRun)

	go poller.Run(ctx, eng)
	schedDone := make(chan struct{})
	go func() {
		defer close(schedDone)
		sched.Run(ctx, eng.Batches())
	}()
	err = eng.Run(ctx)
	stop()
	<-schedDone
	return err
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
