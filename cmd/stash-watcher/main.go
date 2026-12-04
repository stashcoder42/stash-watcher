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
	"strings"
	"syscall"

	"github.com/stashcoder42/stash-watcher/internal/version"
	"github.com/stashcoder42/stash-watcher/internal/watcher"
)

// listFlag collects a repeatable string flag.
type listFlag []string

func (l *listFlag) String() string     { return strings.Join(*l, ",") }
func (l *listFlag) Set(v string) error { *l = append(*l, v); return nil }

func main() {
	if err := run(); err != nil {
		fmt.Println("stash-watcher:", err)
		os.Exit(1)
	}
}

func run() error {
	fs := flag.NewFlagSet("stash-watcher", flag.ExitOnError)
	showVersion := fs.Bool("version", false, "print version and exit")
	var roots, excludes, ignorePaths, ignoreNames listFlag
	fs.Var(&roots, "root", "directory tree to watch (repeatable)")
	fs.Var(&excludes, "exclude", "exclude regex, matched against the full path (repeatable)")
	fs.Var(&ignorePaths, "ignore-path", "directory tree to ignore (repeatable)")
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
	if len(roots) == 0 {
		// Reading roots from stash's configuration lands in a later ticket of epic stash-watcher.
		return nil
	}

	filter, err := watcher.NewFilter(excludes, ignorePaths, slices.Concat(watcher.DefaultIgnoreNames, ignoreNames))
	if err != nil {
		return err
	}
	eng, err := watcher.New(watcher.Options{Roots: roots, Filter: filter, Timings: timings})
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go func() {
		// Until the stash client exists, batches are only logged.
		for b := range eng.Batches() {
			slog.Info("would scan", "ready", b.Ready, "removed", b.Removed)
		}
	}()
	return eng.Run(ctx)
}
