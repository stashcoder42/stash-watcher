package watcher

import (
	"io"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"syscall"
	"testing"
	"time"

	"github.com/fsnotify/fsnotify"
)

// fakeWatcher records watches; tests feed events to Engine.handle directly.
type fakeWatcher struct {
	watched map[string]bool
	events  chan fsnotify.Event
	errors  chan error
	failAdd func(string) error
}

func newFakeWatcher() *fakeWatcher {
	return &fakeWatcher{watched: map[string]bool{}, events: make(chan fsnotify.Event), errors: make(chan error)}
}

func (f *fakeWatcher) Add(name string) error {
	if f.failAdd != nil {
		if err := f.failAdd(name); err != nil {
			return err
		}
	}
	f.watched[name] = true
	return nil
}
func (f *fakeWatcher) Remove(name string) error      { delete(f.watched, name); return nil }
func (f *fakeWatcher) Close() error                  { return nil }
func (f *fakeWatcher) Events() <-chan fsnotify.Event { return f.events }
func (f *fakeWatcher) Errors() <-chan error          { return f.errors }

type fakeClock struct{ now time.Time }

func (c *fakeClock) Now() time.Time                    { return c.now }
func (c *fakeClock) advance(d time.Duration) time.Time { c.now = c.now.Add(d); return c.now }

type harness struct {
	t     *testing.T
	root  string
	eng   *Engine
	fw    *fakeWatcher
	clock *fakeClock
}

func newHarness(t *testing.T, filter *Filter) *harness {
	t.Helper()
	root := t.TempDir()
	fw := newFakeWatcher()
	clock := &fakeClock{now: time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC)}
	eng, err := New(Options{
		Roots:   []string{root},
		Filter:  filter,
		Timings: DefaultTimings(),
		Clock:   clock,
		Logger:  slog.New(slog.NewTextHandler(io.Discard, nil)),
		Watcher: fw,
	})
	if err != nil {
		t.Fatal(err)
	}
	eng.watchRoots()
	return &harness{t: t, root: root, eng: eng, fw: fw, clock: clock}
}

func (h *harness) path(rel string) string { return filepath.Join(h.root, rel) }

func (h *harness) mkdir(rel string) string {
	h.t.Helper()
	p := h.path(rel)
	if err := os.MkdirAll(p, 0o755); err != nil {
		h.t.Fatal(err)
	}
	return p
}

// write appends n bytes to rel, creating it, without sending an event.
func (h *harness) write(rel string, n int) string {
	h.t.Helper()
	p := h.path(rel)
	f, err := os.OpenFile(p, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		h.t.Fatal(err)
	}
	if _, err := f.Write(make([]byte, n)); err != nil {
		h.t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		h.t.Fatal(err)
	}
	return p
}

func (h *harness) event(op fsnotify.Op, p string) {
	h.eng.handle(fsnotify.Event{Name: p, Op: op}, h.clock.now)
}

// at advances the clock by d and ticks.
func (h *harness) at(d time.Duration) { h.eng.tick(h.clock.advance(d)) }

// batch returns the delivered batch, or an empty one.
func (h *harness) batch() Batch {
	select {
	case b := <-h.eng.out:
		return b
	default:
		return Batch{}
	}
}

func (h *harness) wantNoBatch(when string) {
	h.t.Helper()
	if b := h.batch(); !b.empty() {
		h.t.Fatalf("%s: unexpected batch %+v", when, b)
	}
}

// wantReady expects a batch of exactly the directories want.
func (h *harness) wantReady(want ...string) {
	h.t.Helper()
	b := h.batch()
	if !slices.Equal(b.Ready, want) || len(b.Files) != 0 || len(b.Removed) != 0 {
		h.t.Fatalf("batch = %+v, want Ready %v and nothing else", b, want)
	}
}

// wantFiles expects a batch of exactly the files want.
func (h *harness) wantFiles(want ...string) {
	h.t.Helper()
	b := h.batch()
	slices.Sort(want)
	if !slices.Equal(b.Files, want) || len(b.Ready) != 0 || len(b.Removed) != 0 {
		h.t.Fatalf("batch = %+v, want Files %v and nothing else", b, want)
	}
}

func TestGrowingFileNotReadyUntilStable(t *testing.T) {
	h := newHarness(t, nil)
	h.mkdir("in")
	f := h.write("in/a.mkv", 10)
	h.event(fsnotify.Create, f)

	// The file keeps growing with no events (e.g. events were coalesced).
	for i := 0; i < 4; i++ {
		h.write("in/a.mkv", 10)
		h.at(10 * time.Second)
		h.wantNoBatch("while growing")
	}
	// 40s since the event: quiet, but the size changed at the last tick.
	h.at(10 * time.Second) // stable for 10s
	h.wantNoBatch("stable 10s")
	h.at(5 * time.Second) // stable for 15s
	h.wantFiles(f)
}

func TestQuietWindowGatesReadiness(t *testing.T) {
	h := newHarness(t, nil)
	h.mkdir("in")
	f := h.write("in/a.mkv", 10)
	h.event(fsnotify.Create, f)
	h.at(20 * time.Second) // stable 20s but only 20s quiet
	h.wantNoBatch("20s quiet")
	h.event(fsnotify.Write, f) // an event with no change resets quiet only
	h.at(29 * time.Second)
	h.wantNoBatch("29s quiet")
	h.at(time.Second)
	h.wantFiles(f)
}

func TestBurstInOneDirGivesOneBatch(t *testing.T) {
	h := newHarness(t, nil)
	h.mkdir("in")
	var files []string
	for i := 0; i < 50; i++ {
		f := h.write(filepath.Join("in", "f"+string(rune('a'+i%26))+string(rune('a'+i/26))+".jpg"), 5)
		h.event(fsnotify.Create, f)
		h.event(fsnotify.Write, f)
		files = append(files, f)
		h.clock.advance(100 * time.Millisecond)
	}
	h.at(30 * time.Second)
	h.wantFiles(files...)
	h.at(time.Minute)
	h.wantNoBatch("after the batch")
}

func TestNewDirTreeIsOneUnit(t *testing.T) {
	h := newHarness(t, nil)
	// A tree moved in whole: the subdirectories and files exist before
	// the Create event for the top directory arrives.
	top := h.mkdir("show")
	h.mkdir("show/s01/extras")
	h.write("show/s01/e01.mkv", 5)
	h.write("show/s01/extras/x.mkv", 5)
	h.event(fsnotify.Create, top)
	// Later activity in a subdirectory belongs to the new top directory.
	f := h.write("show/s01/e02.mkv", 5)
	h.event(fsnotify.Create, f)
	h.at(30 * time.Second)
	h.wantReady(top)
}

func TestCapFiresForNeverSettlingFile(t *testing.T) {
	h := newHarness(t, nil)
	h.mkdir("in")
	f := h.write("in/slow.mkv", 1)
	h.event(fsnotify.Create, f)
	for elapsed := time.Duration(0); elapsed < 30*time.Minute-10*time.Second; elapsed += 10 * time.Second {
		h.write("in/slow.mkv", 1)
		h.event(fsnotify.Write, f)
		h.at(10 * time.Second)
		h.wantNoBatch("before the cap")
	}
	h.write("in/slow.mkv", 1)
	h.at(10 * time.Second) // 30 min since the first event
	h.wantFiles(f)
}

func TestIgnoredNamesProduceNothing(t *testing.T) {
	filter, err := NewFilter([]string{`/excluded/`}, nil, DefaultIgnoreNames)
	if err != nil {
		t.Fatal(err)
	}
	h := newHarness(t, filter)
	filter.ignorePaths = []string{h.path("generated")}
	h.mkdir("in")
	h.mkdir("generated/screenshots")
	h.mkdir("excluded")

	for _, rel := range []string{"in/a.mkv.part", "in/b.!qB", "in/c.tmp", "generated/screenshots/x.jpg", "excluded/y.mkv"} {
		h.event(fsnotify.Create, h.write(rel, 5))
		h.event(fsnotify.Write, h.path(rel))
	}
	unpack := h.mkdir("in/_UNPACK_movie")
	h.event(fsnotify.Create, unpack)
	h.event(fsnotify.Create, h.write("in/_UNPACK_movie/m.mkv", 5))
	if h.fw.watched[unpack] {
		t.Error("watch added for an ignored directory")
	}
	// Removals of ignored paths are dropped too.
	h.event(fsnotify.Rename, h.path("in/a.mkv.part"))
	h.event(fsnotify.Remove, unpack)
	h.event(fsnotify.Remove, h.path("generated/screenshots/x.jpg"))

	h.at(time.Hour)
	h.wantNoBatch("ignored paths")
	if s := h.eng.groups; len(s) != 0 {
		t.Errorf("pending groups = %v", s)
	}
}

func TestIgnoredDirsAreNotWatchedAtStart(t *testing.T) {
	root := t.TempDir()
	for _, d := range []string{"lib/a", "lib/.trash/_UNPACK_x", "lib/gen/thumbs", "lib/skipme"} {
		if err := os.MkdirAll(filepath.Join(root, d), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	filter, err := NewFilter([]string{`/skipme/`}, []string{filepath.Join(root, "lib/gen")}, DefaultIgnoreNames)
	if err != nil {
		t.Fatal(err)
	}
	fw := newFakeWatcher()
	eng, err := New(Options{Roots: []string{filepath.Join(root, "lib")}, Filter: filter, Timings: DefaultTimings(), Watcher: fw,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	if err != nil {
		t.Fatal(err)
	}
	eng.watchRoots()
	want := []string{filepath.Join(root, "lib"), filepath.Join(root, "lib/.trash"), filepath.Join(root, "lib/a")}
	got := slices.Sorted(maps.Keys(fw.watched))
	if !slices.Equal(got, want) {
		t.Fatalf("watched = %v, want %v", got, want)
	}
}

func TestWatchesFollowNewAndRemovedDirs(t *testing.T) {
	h := newHarness(t, nil)
	if !h.fw.watched[h.root] {
		t.Fatal("root not watched")
	}
	top := h.mkdir("new")
	h.mkdir("new/sub/deeper")
	h.event(fsnotify.Create, top)
	for _, d := range []string{"new", "new/sub", "new/sub/deeper"} {
		if !h.fw.watched[h.path(d)] {
			t.Errorf("no watch on %s", d)
		}
	}
	if err := os.RemoveAll(h.path("new/sub")); err != nil {
		t.Fatal(err)
	}
	h.event(fsnotify.Remove, h.path("new/sub"))
	for _, d := range []string{"new/sub", "new/sub/deeper"} {
		if h.fw.watched[h.path(d)] || hasKey(h.eng.watched, h.path(d)) {
			t.Errorf("watch kept on removed %s", d)
		}
	}
	if !h.fw.watched[top] {
		t.Error("watch dropped on surviving parent")
	}
	// A renamed-away directory drops its watches the same way.
	h.event(fsnotify.Rename, top)
	if h.fw.watched[top] || len(h.eng.watched) != 1 {
		t.Errorf("watches after rename = %v", h.eng.watched)
	}
}

func TestRemovalsAreSeparateAndCancelPending(t *testing.T) {
	h := newHarness(t, nil)
	h.mkdir("keep")
	dl := h.mkdir("dl")
	h.event(fsnotify.Create, dl)
	h.event(fsnotify.Create, h.write("dl/a.mkv", 5))
	keep := h.write("keep/b.mkv", 5)
	h.event(fsnotify.Create, keep)

	// The download directory is renamed away before it settles (SABnzbd),
	// and an old file is deleted.
	h.event(fsnotify.Rename, dl)
	if err := os.Remove(keep); err != nil {
		t.Fatal(err)
	}
	h.event(fsnotify.Remove, keep)
	old := h.path("keep/old.mkv")
	h.event(fsnotify.Remove, old)

	h.at(30 * time.Second)
	b := h.batch()
	if len(b.Ready) != 0 {
		t.Errorf("ready = %v, want none (pending work was removed)", b.Ready)
	}
	// The deleted files are reported as the directory that held them.
	want := []string{dl, h.path("keep")}
	slices.Sort(want)
	if !slices.Equal(b.Removed, want) {
		t.Errorf("removed = %v, want %v", b.Removed, want)
	}
}

func TestRemovalsCollapseUnderRemovedDir(t *testing.T) {
	h := newHarness(t, nil)
	gone := h.mkdir("gone")
	h.eng.walk(h.root, nil)
	h.event(fsnotify.Remove, filepath.Join(gone, "a.mkv"))
	h.event(fsnotify.Remove, filepath.Join(gone, "b.mkv"))
	h.event(fsnotify.Remove, gone)
	h.at(30 * time.Second)
	if b := h.batch(); !slices.Equal(b.Removed, []string{gone}) {
		t.Fatalf("removed = %v", b.Removed)
	}
}

func TestRemovedFileThenItsDirectory(t *testing.T) {
	h := newHarness(t, nil)
	sub := h.mkdir("a/sub")
	h.eng.walk(h.root, nil)
	h.event(fsnotify.Remove, sub)
	// A deleted file is recorded as its directory a, which must still be
	// unwatched when a itself is deleted.
	h.event(fsnotify.Remove, h.path("a/x.mkv"))
	h.event(fsnotify.Remove, h.path("a"))
	h.at(30 * time.Second)
	if b := h.batch(); !slices.Equal(b.Removed, []string{h.path("a")}) || len(h.eng.watched) != 1 {
		t.Fatalf("removed = %v, watched = %v", b.Removed, h.eng.watched)
	}
}

func TestRemovedDirNotSeenTwice(t *testing.T) {
	h := newHarness(t, nil)
	h.mkdir("a")
	sub := h.mkdir("a/sub")
	h.eng.walk(h.root, nil)
	h.event(fsnotify.Remove, sub)
	h.event(fsnotify.Remove, sub)
	h.at(30 * time.Second)
	if b := h.batch(); !slices.Equal(b.Removed, []string{sub}) {
		t.Fatalf("removed = %v, want only the directory itself", b.Removed)
	}
}

func TestUndeliveredBatchesMerge(t *testing.T) {
	h := newHarness(t, nil)
	a := h.mkdir("a")
	b := h.mkdir("b")
	h.event(fsnotify.Create, a)
	h.at(30 * time.Second) // fills the channel
	h.event(fsnotify.Create, b)
	loose := h.write("loose.mkv", 5)
	h.event(fsnotify.Create, loose)
	h.at(30 * time.Second) // channel full: held in the outbox
	h.wantReady(a)
	h.at(time.Second)
	if got := h.batch(); !slices.Equal(got.Ready, []string{b}) || !slices.Equal(got.Files, []string{loose}) {
		t.Fatalf("merged batch = %+v, want Ready [%s] and Files [%s]", got, b, loose)
	}
}

// TestLooseFilesInExistingDirAreFiles covers files dropped straight into a
// directory that was there before them (a library root): the batch names
// the files, never the directory, so the rest of it is not rescanned. A
// directory created while watching next to them is still one unit.
func TestLooseFilesInExistingDirAreFiles(t *testing.T) {
	h := newHarness(t, nil)
	h.write("old.mkv", 5) // already there, unchanged
	a := h.write("a.mkv", 5)
	b := h.write("b.mkv", 5)
	h.event(fsnotify.Create, a)
	h.event(fsnotify.Create, b)
	release := h.mkdir("release")
	h.write("release/r.mkv", 5)
	h.event(fsnotify.Create, release)
	h.at(30 * time.Second)
	got := h.batch()
	if !slices.Equal(got.Ready, []string{release}) || !slices.Equal(got.Files, []string{a, b}) || len(got.Removed) != 0 {
		t.Fatalf("batch = %+v, want Ready [%s] and Files [%s %s]", got, release, a, b)
	}

	// Later loose files in the directory created above are files too,
	// once it has been delivered.
	c := h.write("release/c.mkv", 5)
	h.event(fsnotify.Create, c)
	h.at(30 * time.Second)
	h.wantFiles(c)

	// A loose file that vanishes before it settles is dropped.
	gone := h.write("gone.mkv", 5)
	h.event(fsnotify.Create, gone)
	if err := os.Remove(gone); err != nil {
		t.Fatal(err)
	}
	h.at(30 * time.Second)
	h.wantNoBatch("vanished loose file")
}

func TestBatchMergeDropsFilesUnderReadyDirs(t *testing.T) {
	var b Batch
	b.merge(nil, []string{"/lib/new/a.mkv", "/lib/x.mkv"}, nil)
	b.merge([]string{"/lib/new"}, []string{"/lib/new2.mkv"}, nil)
	if !slices.Equal(b.Ready, []string{"/lib/new"}) || !slices.Equal(b.Files, []string{"/lib/new2.mkv", "/lib/x.mkv"}) {
		t.Fatalf("batch = %+v", b)
	}
}

func TestWatchLimitIsReported(t *testing.T) {
	root := t.TempDir()
	for _, d := range []string{"a", "b"} {
		if err := os.Mkdir(filepath.Join(root, d), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	fw := newFakeWatcher()
	fw.failAdd = func(name string) error {
		if name != root {
			return &os.PathError{Op: "inotify_add_watch", Path: name, Err: errNoSpace}
		}
		return nil
	}
	eng, err := New(Options{Roots: []string{root}, Timings: DefaultTimings(), Watcher: fw,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	if err != nil {
		t.Fatal(err)
	}
	eng.watchRoots()
	eng.publish()
	s := eng.Status()
	if !s.WatchLimitHit || s.WatchedDirs != 1 || s.LastError == "" || s.LastErrorAt.IsZero() {
		t.Fatalf("status = %+v", s)
	}
}

var errNoSpace = syscall.ENOSPC

func hasKey(m map[string]struct{}, k string) bool { _, ok := m[k]; return ok }
