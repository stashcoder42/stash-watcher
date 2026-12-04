package pipeline

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/stashcoder42/stash-watcher/internal/stash"
	"github.com/stashcoder42/stash-watcher/internal/status"
	"github.com/stashcoder42/stash-watcher/internal/watcher"
)

// API is the part of stash the scheduler calls.
type API interface {
	MetadataScan(ctx context.Context, input map[string]any) (string, error)
	MetadataIdentify(ctx context.Context, input map[string]any) (string, error)
	FindJob(ctx context.Context, id string) (*stash.Job, error)
}

// SchedulerOptions configure a Scheduler.
type SchedulerOptions struct {
	API API
	// Config returns the latest stash configuration, for the saved scan and
	// identify defaults. It may return nil.
	Config func() *stash.Config
	// Identify runs metadataIdentify on the scanned paths after each scan
	// job finishes, when the saved identify defaults have sources.
	Identify bool
	// DryRun logs each mutation instead of calling it.
	DryRun bool
	// JobPoll is how often a running job is checked; RetryDelay is how long
	// to wait before retrying a scan stash refused.
	JobPoll, RetryDelay time.Duration
	Logger              *slog.Logger
	// Status, if set, records the queue, the job in flight, how each kind
	// of job last ended, and errors.
	Status *status.Recorder
}

// Scheduler runs one scan job at a time for the ready directories it is
// fed. Directories that become ready while a job runs are merged into the
// next scan.
type Scheduler struct {
	opts SchedulerOptions
}

// NewScheduler returns a Scheduler; zero durations get defaults.
func NewScheduler(opts SchedulerOptions) *Scheduler {
	if opts.JobPoll <= 0 {
		opts.JobPoll = 2 * time.Second
	}
	if opts.RetryDelay <= 0 {
		opts.RetryDelay = 30 * time.Second
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	if opts.Config == nil {
		opts.Config = func() *stash.Config { return nil }
	}
	return &Scheduler{opts: opts}
}

// Run takes batches until the channel closes or ctx ends, and returns once
// the job in flight (if any) has been followed to its end.
func (s *Scheduler) Run(ctx context.Context, batches <-chan watcher.Batch) {
	pending := map[string]struct{}{}
	var (
		busy  bool
		done  = make(chan runResult, 1)
		retry <-chan time.Time
	)
	start := func() {
		if busy || retry != nil || len(pending) == 0 {
			return
		}
		paths := watcher.Collapse(slices.Collect(maps.Keys(pending)))
		clear(pending)
		busy = true
		go func() { done <- s.runOnce(ctx, paths) }()
	}
	for batches != nil || busy {
		select {
		case <-ctx.Done():
			if busy {
				<-done
			}
			return
		case b, ok := <-batches:
			if !ok {
				batches = nil
				continue
			}
			if len(b.Removed) > 0 {
				s.opts.Logger.Info("removed paths seen; not acted on yet", "removed", b.Removed)
			}
			for _, p := range b.Ready {
				pending[p] = struct{}{}
			}
		case r := <-done:
			busy = false
			if r.retry {
				for _, p := range r.paths {
					pending[p] = struct{}{}
				}
				retry = time.After(s.opts.RetryDelay)
			}
		case <-retry:
			retry = nil
		}
		start()
		s.opts.Status.SetQueued(slices.Collect(maps.Keys(pending)))
	}
}

type runResult struct {
	paths []string
	retry bool // the scan was not started and should be tried again
}

// runOnce scans paths, waits for the scan job, then identifies the same
// paths and waits for that job too, so only one job of ours runs at a time.
func (s *Scheduler) runOnce(ctx context.Context, paths []string) runResult {
	log := s.opts.Logger
	rec := s.opts.Status
	cfg := s.opts.Config()

	scanInput := map[string]any{}
	if cfg != nil {
		maps.Copy(scanInput, cfg.ScanDefaults)
	}
	scanInput["paths"] = paths
	if s.opts.DryRun {
		log.Info("dry run: would call metadataScan", "input", scanInput)
		rec.JobEnded(status.KindScan, "", paths, status.DryRun)
	} else {
		id, err := s.opts.API.MetadataScan(ctx, scanInput)
		if err != nil {
			if ctx.Err() == nil {
				log.Error("metadataScan failed; will retry", "paths", paths, "err", err, "in", s.opts.RetryDelay)
				rec.Error(status.KindScan, err)
			}
			return runResult{paths: paths, retry: true}
		}
		log.Info("scan started", "job", id, "paths", paths)
		if !s.wait(ctx, status.KindScan, id, paths) {
			return runResult{paths: paths}
		}
	}

	if !s.opts.Identify {
		return runResult{paths: paths}
	}
	if !cfg.HasIdentifySources() {
		log.Debug("identify skipped: no identify sources saved in stash's defaults", "paths", paths)
		return runResult{paths: paths}
	}
	idInput := map[string]any{}
	maps.Copy(idInput, cfg.IdentifyDefaults)
	idInput["paths"] = paths
	if s.opts.DryRun {
		log.Info("dry run: would call metadataIdentify", "input", idInput)
		rec.JobEnded(status.KindIdentify, "", paths, status.DryRun)
		return runResult{paths: paths}
	}
	id, err := s.opts.API.MetadataIdentify(ctx, idInput)
	if err != nil {
		if ctx.Err() == nil {
			log.Error("metadataIdentify failed", "paths", paths, "err", err)
			rec.Error(status.KindIdentify, err)
		}
		return runResult{paths: paths}
	}
	log.Info("identify started", "job", id, "paths", paths)
	s.wait(ctx, status.KindIdentify, id, paths)
	return runResult{paths: paths}
}

// jobGone is the recorded status of a job that left stash's queue before
// it was seen to end.
const jobGone = "GONE"

// wait follows a job of paths to its end, records it, and reports whether
// the next step should run: false when ctx ended or the job failed or was
// cancelled.
func (s *Scheduler) wait(ctx context.Context, kind, id string, paths []string) bool {
	log := s.opts.Logger
	rec := s.opts.Status
	rec.JobStarted(kind, id, paths)
	find := func(ctx context.Context, id string) (*stash.Job, error) {
		j, err := s.opts.API.FindJob(ctx, id)
		if err != nil && ctx.Err() == nil {
			log.Warn("cannot read job status; retrying", "kind", kind, "job", id, "err", err)
			rec.Error(kind, err)
		}
		return j, err
	}
	j, err := stash.WaitJob(ctx, find, id, s.opts.JobPoll)
	switch {
	case errors.Is(err, stash.ErrJobGone):
		// Stash keeps only its last few finished jobs; assume it ended.
		log.Warn("job left stash's queue before it was seen to end; assuming it finished", "kind", kind, "job", id)
		rec.JobEnded(kind, id, paths, jobGone)
		return true
	case err != nil:
		return false
	case j.Status != stash.JobFinished:
		msg := ""
		if j.Error != nil {
			msg = *j.Error
		}
		log.Warn("job did not finish", "kind", kind, "job", id, "status", j.Status, "error", msg)
		rec.JobEnded(kind, id, paths, j.Status)
		rec.Error(kind, fmt.Errorf("job %s %s: %s", id, strings.ToLower(j.Status), msg))
		return false
	}
	log.Info("job finished", "kind", kind, "job", id)
	rec.JobEnded(kind, id, paths, j.Status)
	return true
}
