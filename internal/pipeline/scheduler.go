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
	VerifyPaths(ctx context.Context, input map[string]any) (string, error)
	PurgeMissing(ctx context.Context, input map[string]any) (string, error)
	FindJob(ctx context.Context, id string) (*stash.Job, error)
	UnorganizedSceneIDs(ctx context.Context, files []string) ([]string, error)
}

// DefaultPurgeEvery is how often the purge of long-missing files runs.
const DefaultPurgeEvery = 24 * time.Hour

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
	// PurgeAge, when positive, turns on the purge: when Run starts and then
	// every PurgeEvery, purgeMissing deletes what stash has had marked
	// missing for longer than PurgeAge.
	PurgeAge, PurgeEvery time.Duration
	// JobPoll is how often a running job is checked; RetryDelay is how long
	// to wait before retrying a job stash refused.
	JobPoll, RetryDelay time.Duration
	// Now is the clock for the purge cutoff; nil means time.Now.
	Now    func() time.Time
	Logger *slog.Logger
	// Status, if set, records the queues, the job in flight, how each kind
	// of job last ended, and errors.
	Status *status.Recorder
}

// Scheduler runs one stash job at a time: verifyPaths for directories that
// lost files, metadataScan (then identify) for ready directories and files,
// and the periodic purgeMissing, in that order of priority. Paths that
// arrive while a job runs are merged into the next job of their kind.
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
	if opts.PurgeEvery <= 0 {
		opts.PurgeEvery = DefaultPurgeEvery
	}
	if opts.Now == nil {
		opts.Now = time.Now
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
	// scans maps each path to scan to whether it is a file.
	scans := map[string]bool{}
	verifies := map[string]struct{}{}
	var (
		busy      bool
		purgeDue  bool
		purgeTick <-chan time.Time
		done      = make(chan runResult, 1)
		retry     <-chan time.Time
	)
	if s.opts.PurgeAge > 0 {
		t := time.NewTicker(s.opts.PurgeEvery)
		defer t.Stop()
		purgeTick, purgeDue = t.C, true
	}
	take := func(set map[string]struct{}) []string {
		paths := watcher.Collapse(slices.Collect(maps.Keys(set)))
		clear(set)
		return paths
	}
	takeScans := func() (dirs, files []string) {
		for p, isFile := range scans {
			if isFile {
				files = append(files, p)
			} else {
				dirs = append(dirs, p)
			}
		}
		clear(scans)
		dirs = watcher.Collapse(dirs)
		return dirs, watcher.DropUnder(watcher.Collapse(files), dirs)
	}
	addScans := func(dirs, files []string) {
		for _, p := range files {
			if _, ok := scans[p]; !ok {
				scans[p] = true
			}
		}
		for _, p := range dirs {
			scans[p] = false
		}
	}
	start := func() {
		if busy || retry != nil {
			return
		}
		var job func() runResult
		switch {
		case len(verifies) > 0:
			paths := take(verifies)
			job = func() runResult { return s.verify(ctx, paths) }
		case len(scans) > 0:
			dirs, files := takeScans()
			job = func() runResult { return s.scan(ctx, dirs, files) }
		case purgeDue:
			purgeDue = false
			job = func() runResult { return s.purge(ctx) }
		default:
			return
		}
		busy = true
		go func() { done <- job() }()
	}
	start() // the first purge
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
			for _, p := range b.Removed {
				verifies[p] = struct{}{}
			}
			addScans(b.Ready, b.Files)
		case r := <-done:
			busy = false
			if r.retry {
				switch r.kind {
				case status.KindVerify:
					for _, p := range r.paths {
						verifies[p] = struct{}{}
					}
				case status.KindScan:
					addScans(r.paths, r.files)
				case status.KindPurge:
					purgeDue = true
				}
				retry = time.After(s.opts.RetryDelay)
			}
		case <-retry:
			retry = nil
		case <-purgeTick:
			purgeDue = true
		}
		start()
		s.opts.Status.SetQueued(slices.Collect(maps.Keys(scans)))
		s.opts.Status.SetQueuedVerify(slices.Collect(maps.Keys(verifies)))
	}
}

type runResult struct {
	kind  string
	paths []string
	files []string // files of a scan, apart from its directories in paths
	retry bool     // the job was not started and should be tried again
}

// submit starts one job with start (the mutation named mutation) and
// follows it to its end, or only logs it in a dry run. finished reports
// whether the next step may run; refused that stash did not take the job.
func (s *Scheduler) submit(ctx context.Context, kind, mutation string, start func(context.Context, map[string]any) (string, error), input map[string]any, paths []string) (finished, refused bool) {
	log := s.opts.Logger
	rec := s.opts.Status
	if s.opts.DryRun {
		log.Info("dry run: would call "+mutation, "paths", paths, "input", input)
		rec.JobEnded(kind, "", paths, status.DryRun)
		return true, false
	}
	id, err := start(ctx, input)
	if err != nil {
		if ctx.Err() == nil {
			log.Error(mutation+" failed", "paths", paths, "err", err)
			rec.Error(kind, err)
		}
		return false, true
	}
	log.Info(kind+" started", "job", id, "paths", paths)
	return s.wait(ctx, kind, id, paths), false
}

// scan scans dirs and files in one job and waits for it, then identifies
// them and waits for that too, so only one job of ours runs at a time.
// Directories are identified by path. Files are identified by the ids of
// their scenes: stash matches identify paths as folders only, and a file
// is named on its own so the rest of its directory is left alone.
func (s *Scheduler) scan(ctx context.Context, dirs, files []string) runResult {
	res := runResult{kind: status.KindScan, paths: dirs, files: files}
	paths := slices.Sorted(slices.Values(slices.Concat(dirs, files)))
	cfg := s.opts.Config()
	scanInput := map[string]any{}
	if cfg != nil {
		maps.Copy(scanInput, cfg.ScanDefaults)
	}
	scanInput["paths"] = paths
	finished, refused := s.submit(ctx, status.KindScan, "metadataScan", s.opts.API.MetadataScan, scanInput, paths)
	if refused && ctx.Err() == nil {
		s.opts.Logger.Info("scan will be retried", "paths", paths, "in", s.opts.RetryDelay)
	}
	if !finished {
		res.retry = refused
		return res
	}

	if !s.opts.Identify {
		return res
	}
	if !cfg.HasIdentifySources() {
		s.opts.Logger.Debug("identify skipped: no identify sources saved in stash's defaults", "paths", paths)
		return res
	}
	// A refused identify is not retried: the files are in stash already.
	if len(dirs) > 0 {
		idInput := map[string]any{}
		maps.Copy(idInput, cfg.IdentifyDefaults)
		idInput["paths"] = dirs
		s.submit(ctx, status.KindIdentify, "metadataIdentify", s.opts.API.MetadataIdentify, idInput, dirs)
	}
	if len(files) > 0 {
		s.identifyFiles(ctx, cfg, files)
	}
	return res
}

// identifyFiles identifies the scenes of files that are not organized, as
// stash's identify by path skips organized scenes.
func (s *Scheduler) identifyFiles(ctx context.Context, cfg *stash.Config, files []string) {
	log := s.opts.Logger
	ids, err := s.opts.API.UnorganizedSceneIDs(ctx, files)
	if err != nil {
		if ctx.Err() == nil {
			log.Error("cannot find the scenes to identify", "files", files, "err", err)
			s.opts.Status.Error(status.KindIdentify, err)
		}
		return
	}
	if len(ids) == 0 && !s.opts.DryRun {
		// Images, galleries and organized scenes are not identified.
		log.Debug("identify skipped: no unorganized scenes for the files", "files", files)
		return
	}
	idInput := map[string]any{}
	maps.Copy(idInput, cfg.IdentifyDefaults)
	idInput["sceneIDs"] = ids
	s.submit(ctx, status.KindIdentify, "metadataIdentify", s.opts.API.MetadataIdentify, idInput, files)
}

// verify asks stash to mark the files under paths that no longer exist as
// missing. It never purges: a moved file is re-linked by the scan of its
// new directory, and the periodic purge deletes what stays missing.
func (s *Scheduler) verify(ctx context.Context, paths []string) runResult {
	input := map[string]any{"paths": paths, "purgeMissing": false}
	_, refused := s.submit(ctx, status.KindVerify, "verifyPaths", s.opts.API.VerifyPaths, input, paths)
	return runResult{kind: status.KindVerify, paths: paths, retry: refused}
}

// purge asks stash to delete the files and folders it has had marked
// missing for longer than PurgeAge.
func (s *Scheduler) purge(ctx context.Context) runResult {
	before := s.opts.Now().Add(-s.opts.PurgeAge).UTC().Truncate(time.Second)
	input := map[string]any{"missingSinceBefore": before.Format(time.RFC3339)}
	_, refused := s.submit(ctx, status.KindPurge, "purgeMissing", s.opts.API.PurgeMissing, input, nil)
	return runResult{kind: status.KindPurge, retry: refused}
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
