// Package watcher watches directory trees and reports, per directory, when
// the files changed in it have finished being written. It knows nothing about
// stash: it takes root paths and a Filter, and emits Batches of ready
// directories, of ready files, and of directories that lost files or
// subdirectories.
//
// A directory is ready when it has had no events for Timings.Quiet and every
// changed file in it has kept the same size and mtime for Timings.Settle, or
// when Timings.MaxWait has passed since its first event. Events inside a
// directory that was itself created while watching count towards that new
// directory, so a copied-in tree is one unit. A directory that existed before
// its changes (a library root, say) is not the unit: its changed files are
// reported one by one, so a loose file dropped into a big directory does not
// make the consumer rescan the whole directory. Removals are reported apart
// from changes and are never turned into scans of anything else.
package watcher

import (
	"context"
	"errors"
	"io/fs"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"

	"github.com/fsnotify/fsnotify"
)

// Clock is the engine's source of time, replaced by a fake in tests.
type Clock interface {
	Now() time.Time
}

type realClock struct{}

func (realClock) Now() time.Time { return time.Now() }

// Batch is one delivery from the engine. Ready, Files and Removed are each
// sorted, with paths under another path in the same list dropped; Files
// also drops files under a Ready directory.
type Batch struct {
	// Ready are directories created while watching whose changes have
	// settled (or hit MaxWait).
	Ready []string
	// Files are changed files that have settled (or hit MaxWait) directly in
	// a directory that existed before them.
	Files []string
	// Removed are the directories to check for deleted files: each
	// directory that was deleted or renamed away, and the directory that
	// held each deleted or renamed-away file. A removed path the engine was
	// not watching as a directory counts as a file.
	Removed []string
}

func (b Batch) empty() bool { return len(b.Ready) == 0 && len(b.Files) == 0 && len(b.Removed) == 0 }

// merge adds ready directories, files and removed directories to b.
func (b *Batch) merge(ready, files, removed []string) {
	b.Ready = collapse(append(b.Ready, ready...))
	b.Files = DropUnder(collapse(append(b.Files, files...)), b.Ready)
	b.Removed = collapse(append(b.Removed, removed...))
}

// Options configure an Engine.
type Options struct {
	Roots   []string
	Filter  *Filter // nil skips nothing
	Timings Timings
	Clock   Clock        // nil means the wall clock
	Logger  *slog.Logger // nil means slog.Default()
	// Watcher is the event source; nil means a new fsnotify watcher.
	Watcher FsWatcher
}

// Status is a snapshot of the engine for health and status reporting.
type Status struct {
	// Watching is true once Run has added the watches for the roots, until
	// Run returns.
	Watching        bool      `json:"watching"`
	Roots           []string  `json:"roots"`
	WatchedDirs     int       `json:"watchedDirs"`
	PendingDirs     int       `json:"pendingDirs"`
	PendingRemovals int       `json:"pendingRemovals"`
	Events          int64     `json:"events"`
	WatchLimitHit   bool      `json:"watchLimitHit"`
	LastError       string    `json:"lastError,omitempty"`
	LastErrorAt     time.Time `json:"lastErrorAt,omitzero"`
}

// Engine turns filesystem events into Batches. Create it with New and drive
// it with Run; all its state belongs to the Run goroutine.
type Engine struct {
	roots   []string
	filter  *Filter
	timings Timings
	clock   Clock
	log     *slog.Logger
	fsw     FsWatcher

	watched map[string]struct{}
	groups  map[string]*group
	removed map[string]struct{}
	// first and last removal event times of the pending removals.
	removedFirst, removedLast time.Time

	// outbox holds batches the consumer has not taken yet; they merge.
	outbox Batch
	out    chan Batch
	reconf chan reconfig

	events      int64
	limitHit    bool
	lastError   string
	lastErrorAt time.Time
	watching    bool

	mu     sync.Mutex
	status Status
}

// group is one directory waiting to settle.
type group struct {
	first, last time.Time
	// newDir marks a directory created while watching: events anywhere
	// under it belong to it, and it is delivered as a directory. Any other
	// group holds only files directly in its directory, and delivers them.
	newDir bool
	files  map[string]*fileState
}

type fileState struct {
	size        int64
	mtime       time.Time
	stableSince time.Time
}

type reconfig struct {
	roots  []string
	filter *Filter
}

// New validates opts and returns an Engine. Call Run to start it.
func New(opts Options) (*Engine, error) {
	if err := opts.Timings.Validate(); err != nil {
		return nil, err
	}
	if opts.Clock == nil {
		opts.Clock = realClock{}
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	if opts.Watcher == nil {
		w, err := NewFsWatcher()
		if err != nil {
			return nil, err
		}
		opts.Watcher = w
	}
	e := &Engine{
		roots:   cleanAll(opts.Roots),
		filter:  opts.Filter,
		timings: opts.Timings,
		clock:   opts.Clock,
		log:     opts.Logger,
		fsw:     opts.Watcher,
		watched: map[string]struct{}{},
		groups:  map[string]*group{},
		removed: map[string]struct{}{},
		out:     make(chan Batch, 1),
		reconf:  make(chan reconfig),
	}
	e.publish()
	return e, nil
}

// Batches delivers ready directories and removed paths. A batch the
// consumer has not taken yet absorbs later ones, so a slow consumer never
// blocks event handling. The channel closes when Run returns.
func (e *Engine) Batches() <-chan Batch { return e.out }

// Status returns a snapshot taken after the last handled event or tick.
func (e *Engine) Status() Status {
	e.mu.Lock()
	defer e.mu.Unlock()
	s := e.status
	s.Roots = slices.Clone(s.Roots)
	return s
}

// Reconfigure swaps the roots and filter of a running engine: watches leave
// directories that are outside the new roots or now filtered, and are added
// for new roots. It blocks until Run picks it up or ctx ends.
func (e *Engine) Reconfigure(ctx context.Context, roots []string, filter *Filter) error {
	select {
	case e.reconf <- reconfig{roots: cleanAll(roots), filter: filter}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Run watches the roots and handles events until ctx ends, then closes the
// watcher and the Batches channel.
func (e *Engine) Run(ctx context.Context) error {
	defer close(e.out)
	defer func() { _ = e.fsw.Close() }()

	defer func() { e.watching = false; e.publish() }()

	e.watchRoots()
	e.watching = true
	e.publish()
	e.log.Info("watching", "roots", e.roots, "dirs", len(e.watched))

	ticker := time.NewTicker(e.timings.Tick)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case ev, ok := <-e.fsw.Events():
			if !ok {
				return errors.New("watcher event channel closed")
			}
			e.handle(ev, e.clock.Now())
		case err, ok := <-e.fsw.Errors():
			if !ok {
				return errors.New("watcher error channel closed")
			}
			e.noteError(err)
		case rc := <-e.reconf:
			e.applyReconfig(rc)
		case <-ticker.C:
			e.tick(e.clock.Now())
		}
		e.publish()
	}
}

func (e *Engine) noteError(err error) {
	e.setError(err)
	if errors.Is(err, fsnotify.ErrEventOverflow) {
		e.log.Warn("event queue overflowed; some changes were missed until the next event in their directory", "err", err)
		return
	}
	e.log.Error("watcher error", "err", err)
}

// handle applies one event at time now.
func (e *Engine) handle(ev fsnotify.Event, now time.Time) {
	e.events++
	path := filepath.Clean(ev.Name)
	switch {
	case ev.Has(fsnotify.Remove) || ev.Has(fsnotify.Rename):
		e.handleRemove(path, now)
	case ev.Has(fsnotify.Create) || ev.Has(fsnotify.Write) || ev.Has(fsnotify.Chmod):
		info, err := os.Lstat(path)
		if err != nil {
			return // already gone; its Remove event follows
		}
		if info.IsDir() {
			if ev.Has(fsnotify.Create) {
				e.handleNewDir(path, now)
			}
			return
		}
		if e.filter.Skip(path, false) {
			return
		}
		e.noteFile(e.groupFor(filepath.Dir(path), now), path, info, now)
	}
}

func (e *Engine) handleRemove(path string, now time.Time) {
	_, wasDir := e.watched[path]
	if _, seen := e.removed[path]; seen && !wasDir {
		// A deleted directory is reported twice (by its own watch and by
		// its parent's); the second time it is no longer watched and would
		// pass for a file.
		return
	}
	e.unwatchTree(path)
	e.dropPending(path)
	if e.filter.Skip(path, wasDir) {
		return
	}
	dir := path
	if !wasDir {
		// Stash finds files to verify by their folder, so a file is
		// checked through the directory that held it.
		dir = filepath.Dir(path)
	}
	if len(e.removed) == 0 {
		e.removedFirst = now
	}
	e.removed[dir] = struct{}{}
	e.removedLast = now
}

// handleNewDir watches a new directory tree and records the files already
// in it, since they may have arrived before the watch did.
func (e *Engine) handleNewDir(dir string, now time.Time) {
	if e.filter.Skip(dir, true) {
		return
	}
	g := e.groupFor(dir, now)
	if _, ok := e.groups[dir]; ok {
		g.newDir = true
	}
	e.walk(dir, func(path string, d fs.DirEntry) {
		if d.IsDir() {
			return
		}
		if info, err := d.Info(); err == nil {
			e.noteFile(g, path, info, now)
		}
	})
}

// groupFor returns the pending group for an event in dir: the enclosing new
// directory's group if there is one, else dir's own, created if needed.
func (e *Engine) groupFor(dir string, now time.Time) *group {
	for key, g := range e.groups {
		if g.newDir && within(dir, key) {
			g.last = now
			return g
		}
	}
	g, ok := e.groups[dir]
	if !ok {
		g = &group{first: now, files: map[string]*fileState{}}
		e.groups[dir] = g
	}
	g.last = now
	return g
}

func (e *Engine) noteFile(g *group, path string, info fs.FileInfo, now time.Time) {
	fsState, ok := g.files[path]
	if !ok || fsState.size != info.Size() || !fsState.mtime.Equal(info.ModTime()) {
		g.files[path] = &fileState{size: info.Size(), mtime: info.ModTime(), stableSince: now}
	}
}

// dropPending forgets pending changes at or under path.
func (e *Engine) dropPending(path string) {
	for key, g := range e.groups {
		if within(key, path) {
			delete(e.groups, key)
			continue
		}
		for f := range g.files {
			if within(f, path) {
				delete(g.files, f)
			}
		}
		if len(g.files) == 0 && !g.newDir {
			delete(e.groups, key)
		}
	}
}

// tick re-checks every pending directory at time now and delivers what is ready.
func (e *Engine) tick(now time.Time) {
	var ready, files []string
	for key, g := range e.groups {
		stable := true
		for path, st := range g.files {
			info, err := os.Lstat(path)
			if err != nil {
				delete(g.files, path)
				continue
			}
			if info.Size() != st.size || !info.ModTime().Equal(st.mtime) {
				st.size, st.mtime, st.stableSince = info.Size(), info.ModTime(), now
			}
			if now.Sub(st.stableSince) < e.timings.Settle {
				stable = false
			}
		}
		if len(g.files) == 0 && !g.newDir {
			delete(e.groups, key)
			continue
		}
		capped := now.Sub(g.first) >= e.timings.MaxWait
		if capped || (stable && now.Sub(g.last) >= e.timings.Quiet) {
			if capped && !stable {
				e.log.Warn("directory never settled; scanning at max wait", "dir", key, "waited", now.Sub(g.first))
			}
			if g.newDir {
				ready = append(ready, key)
			} else {
				files = slices.AppendSeq(files, maps.Keys(g.files))
			}
			delete(e.groups, key)
		}
	}
	var removed []string
	if len(e.removed) > 0 &&
		(now.Sub(e.removedLast) >= e.timings.Quiet || now.Sub(e.removedFirst) >= e.timings.MaxWait) {
		removed = slices.Collect(maps.Keys(e.removed))
		clear(e.removed)
	}
	e.outbox.merge(ready, files, removed)
	e.deliver()
}

// deliver hands the outbox to the consumer if the channel has room.
func (e *Engine) deliver() {
	if e.outbox.empty() {
		return
	}
	select {
	case e.out <- e.outbox:
		e.log.Debug("batch ready", "ready", e.outbox.Ready, "files", e.outbox.Files, "removed", e.outbox.Removed)
		e.outbox = Batch{}
	default:
	}
}

func (e *Engine) watchRoots() {
	for _, r := range e.roots {
		e.walk(r, nil)
	}
}

// walk adds watches to every unfiltered directory under root and calls
// visit (if set) for each unfiltered entry. Filtered directories are not
// descended into.
func (e *Engine) walk(root string, visit func(string, fs.DirEntry)) {
	_ = filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			e.log.Warn("cannot read", "path", path, "err", err)
			if d != nil && d.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		if e.filter.Skip(path, d.IsDir()) {
			if d.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		if d.IsDir() && !e.addWatch(path) {
			return filepath.SkipDir
		}
		if visit != nil && path != root {
			visit(path, d)
		}
		return nil
	})
}

// addWatch watches dir and reports whether it is watched.
func (e *Engine) addWatch(dir string) bool {
	if _, ok := e.watched[dir]; ok {
		return true
	}
	if err := e.fsw.Add(dir); err != nil {
		e.setError(err)
		if IsWatchLimitError(err) {
			if !e.limitHit {
				e.log.Error("watch limit reached; later directories are not watched", "dir", dir, "err", err, "hint", WatchLimitHint)
			}
			e.limitHit = true
		} else {
			e.log.Warn("cannot watch", "dir", dir, "err", err)
		}
		return false
	}
	e.watched[dir] = struct{}{}
	return true
}

func (e *Engine) setError(err error) {
	e.lastError, e.lastErrorAt = err.Error(), e.clock.Now()
}

// unwatchTree drops the watches on path and every directory under it.
func (e *Engine) unwatchTree(path string) {
	for dir := range e.watched {
		if within(dir, path) {
			_ = e.fsw.Remove(dir) // the kernel may have dropped it already
			delete(e.watched, dir)
		}
	}
}

func (e *Engine) applyReconfig(rc reconfig) {
	e.roots, e.filter = rc.roots, rc.filter
	for dir := range e.watched {
		if !e.underRoot(dir) || e.filter.Skip(dir, true) {
			_ = e.fsw.Remove(dir)
			delete(e.watched, dir)
		}
	}
	for key := range e.groups {
		if !e.underRoot(key) || e.filter.Skip(key, true) {
			delete(e.groups, key)
		}
	}
	e.watchRoots()
	e.log.Info("reconfigured", "roots", e.roots, "dirs", len(e.watched))
}

func (e *Engine) underRoot(path string) bool {
	return slices.ContainsFunc(e.roots, func(r string) bool { return within(path, r) })
}

// publish refreshes the Status snapshot.
func (e *Engine) publish() {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.status = Status{
		Watching:        e.watching,
		Roots:           slices.Clone(e.roots),
		WatchedDirs:     len(e.watched),
		PendingDirs:     len(e.groups) + len(e.outbox.Ready) + len(e.outbox.Files),
		PendingRemovals: len(e.removed) + len(e.outbox.Removed),
		Events:          e.events,
		WatchLimitHit:   e.limitHit,
		LastError:       e.lastError,
		LastErrorAt:     e.lastErrorAt,
	}
}

func cleanAll(paths []string) []string {
	out := make([]string, 0, len(paths))
	for _, p := range paths {
		if p != "" {
			out = append(out, filepath.Clean(p))
		}
	}
	return out
}
