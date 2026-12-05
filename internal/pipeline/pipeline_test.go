package pipeline

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"reflect"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stashcoder42/stash-watcher/internal/stash"
	"github.com/stashcoder42/stash-watcher/internal/status"
	"github.com/stashcoder42/stash-watcher/internal/watcher"
)

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

func TestSpecFromConfig(t *testing.T) {
	cfg := &stash.Config{
		Libraries: []stash.Library{
			{Path: "/lib/plain/"},
			{Path: "/lib/noaudio", ExcludeAudio: true},
			{Path: "/lib/videoonly", ExcludeAudio: true, ExcludeImage: true},
		},
		VideoExcludes: []string{`/extras/`, `(?i)/samples/`, `/trailers/`},
		ImageExcludes: []string{`/samples/`, `/extras/`, `\.gif$`},
		GeneratedPath: "/data/generated",
		CachePath:     "/data/cache",
	}
	spec := SpecFromConfig(cfg, []string{"/lib/plain/tmp"})
	want := WatchSpec{
		Roots: []string{"/lib/noaudio", "/lib/plain", "/lib/videoonly"},
		DirExcludes: map[string][]string{
			"/lib/plain":     nil,
			"/lib/noaudio":   {`/extras/`, `(?i)/samples/`},
			"/lib/videoonly": {`/extras/`, `(?i)/samples/`, `/trailers/`},
		},
		IgnorePaths: []string{"/data/generated", "/data/cache", "/lib/plain/tmp"},
	}
	if !reflect.DeepEqual(spec, want) {
		t.Fatalf("spec = %+v\nwant %+v", spec, want)
	}
	f, err := spec.Filter(watcher.DefaultIgnoreNames)
	if err != nil {
		t.Fatal(err)
	}
	for path, skip := range map[string]bool{
		"/lib/plain/extras":       false, // stash still scans it for audio
		"/lib/noaudio/extras":     true,
		"/lib/noaudio/x.gif/":     false, // image-only pattern
		"/lib/plain/tmp/a":        true,
		"/data/generated/x":       true,
		"/lib/noaudio/trailers":   false, // video-only pattern, images still scanned
		"/lib/videoonly/trailers": true,
	} {
		if got := f.Skip(path, true); got != skip {
			t.Errorf("Skip(%q) = %v, want %v", path, got, skip)
		}
	}
}

type fakeEngine struct {
	calls [][]string
}

func (f *fakeEngine) Reconfigure(_ context.Context, roots []string, _ *watcher.Filter) error {
	f.calls = append(f.calls, roots)
	return nil
}

type fakeSource struct {
	cfg *stash.Config
	mu  sync.Mutex
	err error
}

func (f *fakeSource) setErr(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.err = err
}

func (f *fakeSource) Configuration(context.Context) (*stash.Config, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return nil, f.err
	}
	c := *f.cfg
	return &c, nil
}

func TestConfigPollerReconfiguresOnChange(t *testing.T) {
	src := &fakeSource{cfg: &stash.Config{Libraries: []stash.Library{{Path: "/a"}}}}
	p := &ConfigPoller{Source: src, Interval: time.Millisecond, Logger: quiet}
	ctx := context.Background()
	roots, f, err := p.Load(ctx)
	if err != nil || !slices.Equal(roots, []string{"/a"}) || f == nil {
		t.Fatalf("Load = %v, %v, %v", roots, f, err)
	}
	eng := &fakeEngine{}
	if err := p.Poll(ctx, eng); err != nil || len(eng.calls) != 0 {
		t.Fatalf("unchanged config reconfigured: %v %v", eng.calls, err)
	}
	src.cfg = &stash.Config{Libraries: []stash.Library{{Path: "/a"}, {Path: "/b"}}, ScanDefaults: map[string]any{"rescan": true}}
	if err := p.Poll(ctx, eng); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(eng.calls, [][]string{{"/a", "/b"}}) {
		t.Fatalf("reconfigure calls = %v", eng.calls)
	}
	if p.Current().ScanDefaults["rescan"] != true {
		t.Error("Current did not pick up the new defaults")
	}
	// Only defaults changing does not touch the engine.
	src.cfg = &stash.Config{Libraries: []stash.Library{{Path: "/a"}, {Path: "/b"}}}
	if err := p.Poll(ctx, eng); err != nil || len(eng.calls) != 1 {
		t.Fatalf("defaults-only change reconfigured: %v %v", eng.calls, err)
	}
}

// call is one API call the fake stash saw.
type call struct {
	op    string
	input map[string]any
	// scanState is the status of the last scan job when the call was made.
	scanState string
}

// fakeAPI runs jobs that end when the test releases them.
type fakeAPI struct {
	mu        sync.Mutex
	calls     []call
	jobs      map[string]string // id -> status
	lastScan  string
	scanErr   error
	verifyErr error
	release   chan string // job id to finish
	started   chan string // op names, as calls arrive
	// sceneIDs answers UnorganizedSceneIDs per file.
	sceneIDs map[string][]string
	lookups  [][]string
}

func newFakeAPI() *fakeAPI {
	return &fakeAPI{jobs: map[string]string{}, release: make(chan string, 16), started: make(chan string, 16)}
}

func (f *fakeAPI) record(op string, input map[string]any) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, call{op: op, input: input, scanState: f.jobs[f.lastScan]})
	id := strconv.Itoa(len(f.calls))
	f.jobs[id] = "RUNNING"
	if op == "scan" {
		f.lastScan = id
	}
	return id
}

func (f *fakeAPI) MetadataScan(_ context.Context, input map[string]any) (string, error) {
	f.mu.Lock()
	err := f.scanErr
	f.scanErr = nil
	f.mu.Unlock()
	defer func() { f.started <- "scan" }()
	if err != nil {
		return "", err
	}
	return f.record("scan", input), nil
}

func (f *fakeAPI) MetadataIdentify(_ context.Context, input map[string]any) (string, error) {
	defer func() { f.started <- "identify" }()
	return f.record("identify", input), nil
}

func (f *fakeAPI) VerifyPaths(_ context.Context, input map[string]any) (string, error) {
	f.mu.Lock()
	err := f.verifyErr
	f.verifyErr = nil
	f.mu.Unlock()
	defer func() { f.started <- "verify" }()
	if err != nil {
		return "", err
	}
	return f.record("verify", input), nil
}

func (f *fakeAPI) PurgeMissing(_ context.Context, input map[string]any) (string, error) {
	defer func() { f.started <- "purge" }()
	return f.record("purge", input), nil
}

func (f *fakeAPI) FindJob(_ context.Context, id string) (*stash.Job, error) {
	for {
		select {
		case done := <-f.release:
			f.mu.Lock()
			f.jobs[done] = stash.JobFinished
			f.mu.Unlock()
			continue
		default:
		}
		break
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return &stash.Job{ID: id, Status: f.jobs[id]}, nil
}

func (f *fakeAPI) UnorganizedSceneIDs(_ context.Context, files []string) ([]string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lookups = append(f.lookups, files)
	var ids []string
	for _, file := range files {
		ids = append(ids, f.sceneIDs[file]...)
	}
	return ids, nil
}

func (f *fakeAPI) snapshot() []call {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.calls)
}

func expectStart(t *testing.T, api *fakeAPI, op string) {
	t.Helper()
	select {
	case got := <-api.started:
		if got != op {
			t.Fatalf("started %s, want %s", got, op)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("%s never started", op)
	}
}

func expectNoStart(t *testing.T, api *fakeAPI) {
	t.Helper()
	select {
	case got := <-api.started:
		t.Fatalf("unexpected %s", got)
	case <-time.After(50 * time.Millisecond):
	}
}

var withIdentify = &stash.Config{
	ScanDefaults: map[string]any{"scanGenerateCovers": true},
	IdentifyDefaults: map[string]any{
		"sources": []any{map[string]any{"source": map[string]any{"scraper_id": "builtin_autotag"}}},
		"options": map[string]any{"setOrganized": false},
	},
}

func startScheduler(t *testing.T, api *fakeAPI, opts SchedulerOptions) (chan watcher.Batch, func()) {
	t.Helper()
	opts.API = api
	opts.JobPoll = time.Millisecond
	opts.Logger = quiet
	s := NewScheduler(opts)
	batches := make(chan watcher.Batch)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { s.Run(ctx, batches); close(done) }()
	return batches, func() { cancel(); <-done }
}

func TestSchedulerOneJobAtATimeThenIdentify(t *testing.T) {
	api := newFakeAPI()
	batches, stop := startScheduler(t, api, SchedulerOptions{Config: func() *stash.Config { return withIdentify }, Identify: true})
	defer stop()

	batches <- watcher.Batch{Ready: []string{"/lib/a"}}
	expectStart(t, api, "scan")
	// While the scan runs, two more batches arrive; nothing new starts.
	batches <- watcher.Batch{Ready: []string{"/lib/b"}}
	batches <- watcher.Batch{Ready: []string{"/lib/b/c", "/lib/d"}}
	expectNoStart(t, api)
	api.release <- "1"
	expectStart(t, api, "identify")
	expectNoStart(t, api) // the next scan waits for identify
	api.release <- "2"
	expectStart(t, api, "scan")
	api.release <- "3"
	expectStart(t, api, "identify")
	api.release <- "4"

	calls := api.snapshot()
	want := []struct {
		op    string
		paths []string
		state string
	}{
		{"scan", []string{"/lib/a"}, ""},
		{"identify", []string{"/lib/a"}, stash.JobFinished},
		{"scan", []string{"/lib/b", "/lib/d"}, stash.JobFinished},
		{"identify", []string{"/lib/b", "/lib/d"}, stash.JobFinished},
	}
	if len(calls) != len(want) {
		t.Fatalf("calls = %+v", calls)
	}
	for i, w := range want {
		c := calls[i]
		if c.op != w.op || !reflect.DeepEqual(c.input["paths"], w.paths) || c.scanState != w.state {
			t.Errorf("call %d = %s %v (scan %q), want %s %v (scan %q)", i, c.op, c.input["paths"], c.scanState, w.op, w.paths, w.state)
		}
	}
	if calls[0].input["scanGenerateCovers"] != true {
		t.Errorf("scan input %v lacks the saved defaults", calls[0].input)
	}
	if _, ok := calls[1].input["sources"]; !ok || calls[1].input["options"] == nil {
		t.Errorf("identify input %v lacks the saved defaults", calls[1].input)
	}
	if _, ok := withIdentify.ScanDefaults["paths"]; ok {
		t.Error("scheduler wrote into the shared defaults")
	}
}

// TestSchedulerIdentifiesFilesByScene covers loose files: they are scanned
// with the directories in one job, but identified by their scenes' ids,
// since stash matches identify paths as folders only.
func TestSchedulerIdentifiesFilesByScene(t *testing.T) {
	api := newFakeAPI()
	api.sceneIDs = map[string][]string{"/lib/x.mp4": {"7"}, "/lib/y.mp4": {"8"}}
	batches, stop := startScheduler(t, api, SchedulerOptions{Config: func() *stash.Config { return withIdentify }, Identify: true})
	defer stop()

	batches <- watcher.Batch{Ready: []string{"/lib/new"}, Files: []string{"/lib/x.mp4"}}
	expectStart(t, api, "scan")
	// Arriving while the scan runs: a file under a queued directory is
	// absorbed by it.
	batches <- watcher.Batch{Ready: []string{"/lib/new2"}, Files: []string{"/lib/new2/z.mp4", "/lib/y.mp4", "/lib/img.jpg"}}
	api.release <- "1"
	expectStart(t, api, "identify")
	api.release <- "2"
	expectStart(t, api, "identify")
	api.release <- "3"
	expectStart(t, api, "scan")
	api.release <- "4"
	expectStart(t, api, "identify")
	api.release <- "5"
	expectStart(t, api, "identify")
	api.release <- "6"

	calls := api.snapshot()
	want := []struct {
		op, key string
		value   []string
	}{
		{"scan", "paths", []string{"/lib/new", "/lib/x.mp4"}},
		{"identify", "paths", []string{"/lib/new"}},
		{"identify", "sceneIDs", []string{"7"}},
		{"scan", "paths", []string{"/lib/img.jpg", "/lib/new2", "/lib/y.mp4"}},
		{"identify", "paths", []string{"/lib/new2"}},
		{"identify", "sceneIDs", []string{"8"}},
	}
	if len(calls) != len(want) {
		t.Fatalf("calls = %+v", calls)
	}
	for i, w := range want {
		c := calls[i]
		if c.op != w.op || !reflect.DeepEqual(c.input[w.key], w.value) {
			t.Errorf("call %d = %s %v, want %s %s %v", i, c.op, c.input, w.op, w.key, w.value)
		}
		if c.op == "identify" && w.key == "sceneIDs" {
			if _, ok := c.input["paths"]; ok {
				t.Errorf("call %d identifies by scene but names paths too (stash would ignore them): %v", i, c.input)
			}
			if c.input["sources"] == nil {
				t.Errorf("call %d lacks the saved identify defaults: %v", i, c.input)
			}
		}
	}
	if want := [][]string{{"/lib/x.mp4"}, {"/lib/img.jpg", "/lib/y.mp4"}}; !reflect.DeepEqual(api.lookups, want) {
		t.Errorf("scene lookups = %v, want %v", api.lookups, want)
	}
}

func TestSchedulerSkipsIdentifyOfFilesWithoutScenes(t *testing.T) {
	api := newFakeAPI()
	batches, stop := startScheduler(t, api, SchedulerOptions{Config: func() *stash.Config { return withIdentify }, Identify: true})
	defer stop()
	batches <- watcher.Batch{Files: []string{"/lib/img.jpg"}}
	expectStart(t, api, "scan")
	api.release <- "1"
	batches <- watcher.Batch{Files: []string{"/lib/b.jpg"}}
	expectStart(t, api, "scan")
	if calls := api.snapshot(); len(calls) != 2 || calls[1].op != "scan" {
		t.Fatalf("calls = %+v, want two scans and no identify", calls)
	}
}

func TestSchedulerRetriesRefusedScanOfFiles(t *testing.T) {
	api := newFakeAPI()
	api.scanErr = errors.New("connection refused")
	api.sceneIDs = map[string][]string{"/lib/x.mp4": {"7"}}
	s := NewScheduler(SchedulerOptions{API: api, Config: func() *stash.Config { return withIdentify }, Identify: true,
		JobPoll: time.Millisecond, RetryDelay: 20 * time.Millisecond, Logger: quiet})
	batches := make(chan watcher.Batch)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { s.Run(ctx, batches); close(done) }()
	defer func() { cancel(); <-done }()

	batches <- watcher.Batch{Files: []string{"/lib/x.mp4"}}
	expectStart(t, api, "scan") // refused
	expectStart(t, api, "scan") // retried, still a file
	api.release <- "1"
	expectStart(t, api, "identify")
	if calls := api.snapshot(); len(calls) != 2 || !reflect.DeepEqual(calls[1].input["sceneIDs"], []string{"7"}) {
		t.Fatalf("calls = %+v", calls)
	}
}

func TestSchedulerSkipsIdentify(t *testing.T) {
	for name, opts := range map[string]SchedulerOptions{
		"disabled":   {Config: func() *stash.Config { return withIdentify }, Identify: false},
		"no sources": {Config: func() *stash.Config { return &stash.Config{} }, Identify: true},
		"no config":  {Identify: true},
	} {
		t.Run(name, func(t *testing.T) {
			api := newFakeAPI()
			batches, stop := startScheduler(t, api, opts)
			defer stop()
			batches <- watcher.Batch{Ready: []string{"/lib/a"}}
			expectStart(t, api, "scan")
			api.release <- "1"
			batches <- watcher.Batch{Ready: []string{"/lib/b"}}
			expectStart(t, api, "scan")
			if calls := api.snapshot(); calls[1].scanState != stash.JobFinished {
				t.Errorf("second scan started before the first finished: %+v", calls)
			}
		})
	}
}

func TestSchedulerNoIdentifyAfterFailedScan(t *testing.T) {
	api := newFakeAPI()
	batches, stop := startScheduler(t, api, SchedulerOptions{Config: func() *stash.Config { return withIdentify }, Identify: true})
	defer stop()
	batches <- watcher.Batch{Ready: []string{"/lib/a"}}
	expectStart(t, api, "scan")
	api.mu.Lock()
	api.jobs["1"] = stash.JobFailed
	api.mu.Unlock()
	expectNoStart(t, api)
	if calls := api.snapshot(); len(calls) != 1 {
		t.Fatalf("calls = %+v", calls)
	}
}

func TestSchedulerRetriesRefusedScan(t *testing.T) {
	api := newFakeAPI()
	api.scanErr = errors.New("connection refused")
	s := NewScheduler(SchedulerOptions{API: api, JobPoll: time.Millisecond, RetryDelay: 20 * time.Millisecond, Logger: quiet})
	batches := make(chan watcher.Batch)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { s.Run(ctx, batches); close(done) }()
	defer func() { cancel(); <-done }()

	batches <- watcher.Batch{Ready: []string{"/lib/a"}}
	expectStart(t, api, "scan") // refused
	batches <- watcher.Batch{Ready: []string{"/lib/b"}}
	expectStart(t, api, "scan") // retried with the merged paths
	calls := api.snapshot()
	if len(calls) != 1 || !reflect.DeepEqual(calls[0].input["paths"], []string{"/lib/a", "/lib/b"}) {
		t.Fatalf("calls = %+v", calls)
	}
}

func TestSchedulerDryRunCallsNothing(t *testing.T) {
	api := newFakeAPI()
	api.sceneIDs = map[string][]string{"/lib/x.mp4": {"7"}}
	batches, stop := startScheduler(t, api, SchedulerOptions{Config: func() *stash.Config { return withIdentify }, Identify: true, DryRun: true})
	batches <- watcher.Batch{Ready: []string{"/lib/a"}}
	batches <- watcher.Batch{Ready: []string{"/lib/b"}, Files: []string{"/lib/x.mp4", "/lib/new.mp4"}}
	close(batches)
	stop()
	if calls := api.snapshot(); len(calls) != 0 {
		t.Fatalf("dry run called stash: %+v", calls)
	}
}

func TestSchedulerReturnsWhenBatchesClose(t *testing.T) {
	api := newFakeAPI()
	s := NewScheduler(SchedulerOptions{API: api, JobPoll: time.Millisecond, Logger: quiet})
	batches := make(chan watcher.Batch, 1)
	batches <- watcher.Batch{Ready: []string{"/lib/a"}}
	close(batches)
	done := make(chan struct{})
	go func() { s.Run(context.Background(), batches); close(done) }()
	expectStart(t, api, "scan")
	api.release <- "1"
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not return after the last job")
	}
}

func TestConfigPollerRecordsStashContact(t *testing.T) {
	rec := status.NewRecorder(nil)
	src := &fakeSource{cfg: &stash.Config{Libraries: []stash.Library{{Path: "/a"}}}, err: errors.New("refused")}
	p := &ConfigPoller{Source: src, Interval: time.Millisecond, Logger: quiet, Status: rec}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	loaded := make(chan error, 1)
	go func() { _, _, err := p.Load(ctx); loaded <- err }()
	deadline := time.Now().Add(5 * time.Second)
	for rec.Snapshot().Stash.LastError == "" {
		if time.Now().After(deadline) {
			t.Fatal("failed read not recorded")
		}
		time.Sleep(time.Millisecond)
	}
	if s := rec.Snapshot(); s.Stash.Reachable || s.LastError == nil || s.LastError.Source != "stash" {
		t.Fatalf("while refused: %+v", s)
	}
	src.setErr(nil)
	if err := <-loaded; err != nil {
		t.Fatal(err)
	}
	if s := rec.Snapshot(); !s.Stash.Reachable || s.Stash.LastContact.IsZero() {
		t.Fatalf("after load: %+v", s.Stash)
	}
	src.setErr(errors.New("gone"))
	if err := p.Poll(ctx, &fakeEngine{}); err == nil {
		t.Fatal("Poll hid the error")
	}
	if s := rec.Snapshot(); s.Stash.Reachable || s.Stash.LastError != "gone" {
		t.Fatalf("after failed poll: %+v", s.Stash)
	}
}

func TestSchedulerRecordsStatus(t *testing.T) {
	api := newFakeAPI()
	rec := status.NewRecorder(nil)
	batches, stop := startScheduler(t, api, SchedulerOptions{Config: func() *stash.Config { return withIdentify }, Identify: true, Status: rec})
	defer stop()

	waitSnap := func(what string, ok func(status.Snapshot) bool) status.Snapshot {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for {
			s := rec.Snapshot()
			if ok(s) {
				return s
			}
			if time.Now().After(deadline) {
				t.Fatalf("%s: snapshot = %+v", what, s)
			}
			time.Sleep(time.Millisecond)
		}
	}

	batches <- watcher.Batch{Ready: []string{"/lib/a"}}
	expectStart(t, api, "scan")
	waitSnap("scan in flight", func(s status.Snapshot) bool {
		return s.InFlight != nil && s.InFlight.Kind == status.KindScan && s.InFlight.ID == "1" &&
			slices.Equal(s.InFlight.Paths, []string{"/lib/a"})
	})
	batches <- watcher.Batch{Ready: []string{"/lib/b"}}
	waitSnap("queued while scanning", func(s status.Snapshot) bool { return slices.Equal(s.QueuedPaths, []string{"/lib/b"}) })
	api.release <- "1"
	expectStart(t, api, "identify")
	s := waitSnap("identify in flight", func(s status.Snapshot) bool { return s.InFlight != nil && s.InFlight.Kind == status.KindIdentify })
	if s.LastScan == nil || s.LastScan.Job != "1" || s.LastScan.Status != stash.JobFinished || !slices.Equal(s.LastScan.Paths, []string{"/lib/a"}) {
		t.Fatalf("last scan = %+v", s.LastScan)
	}
	api.release <- "2"
	expectStart(t, api, "scan")
	s = waitSnap("second scan", func(s status.Snapshot) bool { return s.InFlight != nil && s.InFlight.ID == "3" })
	if s.LastIdentify == nil || s.LastIdentify.Job != "2" || len(s.QueuedPaths) != 0 {
		t.Fatalf("after identify: %+v", s)
	}
	api.mu.Lock()
	api.jobs["3"] = stash.JobFailed
	api.mu.Unlock()
	s = waitSnap("failed scan", func(s status.Snapshot) bool { return s.InFlight == nil })
	if s.LastScan.Status != stash.JobFailed || s.LastError == nil || s.LastError.Source != status.KindScan {
		t.Fatalf("after failed scan: %+v", s)
	}
}

func TestSchedulerRecordsDryRunAndRefusal(t *testing.T) {
	rec := status.NewRecorder(nil)
	api := newFakeAPI()
	batches, stop := startScheduler(t, api, SchedulerOptions{Config: func() *stash.Config { return withIdentify }, Identify: true, DryRun: true, Status: rec})
	batches <- watcher.Batch{Ready: []string{"/lib/a"}}
	close(batches)
	stop()
	s := rec.Snapshot()
	if s.LastScan == nil || s.LastScan.Status != status.DryRun || s.LastIdentify == nil || s.LastIdentify.Status != status.DryRun || s.InFlight != nil {
		t.Fatalf("dry run: %+v", s)
	}

	rec = status.NewRecorder(nil)
	api = newFakeAPI()
	api.scanErr = errors.New("connection refused")
	batches, stop = startScheduler(t, api, SchedulerOptions{Status: rec})
	defer stop()
	batches <- watcher.Batch{Ready: []string{"/lib/a"}}
	expectStart(t, api, "scan")
	deadline := time.Now().Add(5 * time.Second)
	for {
		s = rec.Snapshot()
		if s.LastError != nil && slices.Equal(s.QueuedPaths, []string{"/lib/a"}) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("refused scan: %+v", s)
		}
		time.Sleep(time.Millisecond)
	}
	if s.LastScan != nil || s.LastError.Message != "connection refused" {
		t.Fatalf("refused scan: %+v", s)
	}
}

func TestConfigPollerRetriesSoonAfterFailure(t *testing.T) {
	if got := (&ConfigPoller{Interval: DefaultConfigInterval}).retry(); got != DefaultConfigRetry {
		t.Errorf("default retry = %s, want %s", got, DefaultConfigRetry)
	}
	if got := (&ConfigPoller{Interval: time.Second, Retry: time.Minute}).retry(); got != time.Second {
		t.Errorf("retry not capped at interval: %s", got)
	}

	// Start-up waits Retry, not Interval, between failed reads.
	rec := status.NewRecorder(nil)
	src := &fakeSource{cfg: &stash.Config{Libraries: []stash.Library{{Path: "/a"}}}, err: errors.New("refused")}
	p := &ConfigPoller{Source: src, Interval: time.Hour, Retry: time.Millisecond, Logger: quiet, Status: rec}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { time.Sleep(20 * time.Millisecond); src.setErr(nil) }()
	loadCtx, loadCancel := context.WithTimeout(ctx, 5*time.Second)
	defer loadCancel()
	if _, _, err := p.Load(loadCtx); err != nil {
		t.Fatalf("Load did not retry soon: %v", err)
	}

	// After a failed periodic read, Run retries every Retry, so /healthz
	// recovers well before the next Interval.
	p.Interval = time.Second
	src.setErr(errors.New("gone"))
	go p.Run(ctx, &fakeEngine{})
	deadline := time.Now().Add(5 * time.Second)
	for rec.Snapshot().Stash.Reachable {
		if time.Now().After(deadline) {
			t.Fatal("failed poll not recorded")
		}
		time.Sleep(time.Millisecond)
	}
	src.setErr(nil)
	cleared := time.Now()
	for !rec.Snapshot().Stash.Reachable {
		if time.Since(cleared) > 500*time.Millisecond {
			t.Fatal("Run waited a full interval after a failed read")
		}
		time.Sleep(time.Millisecond)
	}
}

func TestSchedulerVerifiesRemovalsFirstWithoutPurging(t *testing.T) {
	api := newFakeAPI()
	rec := status.NewRecorder(nil)
	batches, stop := startScheduler(t, api, SchedulerOptions{Status: rec})
	defer stop()

	batches <- watcher.Batch{Ready: []string{"/lib/new"}, Removed: []string{"/lib/old"}}
	expectStart(t, api, "verify")
	// More removals and a ready directory arrive while the verify runs.
	batches <- watcher.Batch{Removed: []string{"/lib/x", "/lib/x/y"}}
	batches <- watcher.Batch{Ready: []string{"/lib/more"}}
	expectNoStart(t, api)
	if s := rec.Snapshot(); !slices.Equal(s.QueuedVerify, []string{"/lib/x", "/lib/x/y"}) {
		t.Errorf("queued verify = %v", s.QueuedVerify)
	}
	api.release <- "1"
	expectStart(t, api, "verify") // removals still go before the waiting scan
	api.release <- "2"
	expectStart(t, api, "scan")
	api.release <- "3"
	expectNoStart(t, api)

	calls := api.snapshot()
	want := []struct {
		op    string
		paths []string
	}{
		{"verify", []string{"/lib/old"}},
		{"verify", []string{"/lib/x"}},
		{"scan", []string{"/lib/more", "/lib/new"}},
	}
	if len(calls) != len(want) {
		t.Fatalf("calls = %+v", calls)
	}
	for i, w := range want {
		c := calls[i]
		if c.op != w.op || !reflect.DeepEqual(c.input["paths"], w.paths) {
			t.Errorf("call %d = %s %v, want %s %v", i, c.op, c.input["paths"], w.op, w.paths)
		}
		if c.op == "verify" && c.input["purgeMissing"] != false {
			t.Errorf("verify input %v does not turn purging off", c.input)
		}
	}
	if s := rec.Snapshot(); s.LastVerify == nil || s.LastVerify.Status != stash.JobFinished || !slices.Equal(s.LastVerify.Paths, []string{"/lib/x"}) {
		t.Errorf("last verify = %+v", s.LastVerify)
	}
}

func TestSchedulerRetriesRefusedVerify(t *testing.T) {
	api := newFakeAPI()
	api.verifyErr = errors.New("connection refused")
	s := NewScheduler(SchedulerOptions{API: api, JobPoll: time.Millisecond, RetryDelay: 20 * time.Millisecond, Logger: quiet})
	batches := make(chan watcher.Batch)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { s.Run(ctx, batches); close(done) }()
	defer func() { cancel(); <-done }()

	batches <- watcher.Batch{Removed: []string{"/lib/a"}}
	expectStart(t, api, "verify") // refused
	batches <- watcher.Batch{Removed: []string{"/lib/b"}}
	expectStart(t, api, "verify") // retried with the merged paths
	calls := api.snapshot()
	if len(calls) != 1 || !reflect.DeepEqual(calls[0].input["paths"], []string{"/lib/a", "/lib/b"}) {
		t.Fatalf("calls = %+v", calls)
	}
}

func TestSchedulerPurgesAtStartAndPeriodically(t *testing.T) {
	api := newFakeAPI()
	now := time.Date(2026, 12, 4, 12, 30, 45, 500, time.FixedZone("x", 3600))
	batches, stop := startScheduler(t, api, SchedulerOptions{
		PurgeAge: 14 * 24 * time.Hour, PurgeEvery: 100 * time.Millisecond,
		Now: func() time.Time { return now },
	})
	defer stop()

	expectStart(t, api, "purge")
	// Work that arrives during the purge goes first once it ends, even if
	// the next purge is due by then.
	batches <- watcher.Batch{Ready: []string{"/lib/a"}, Removed: []string{"/lib/b"}}
	time.Sleep(150 * time.Millisecond)
	api.release <- "1"
	expectStart(t, api, "verify")
	api.release <- "2"
	expectStart(t, api, "scan")
	api.release <- "3"
	expectStart(t, api, "purge")
	api.release <- "4"

	calls := api.snapshot()
	for _, i := range []int{0, 3} {
		if calls[i].op != "purge" || !reflect.DeepEqual(calls[i].input, map[string]any{"missingSinceBefore": "2026-11-20T11:30:45Z"}) {
			t.Errorf("call %d = %s %v, want a purge of what was missing before 14 days ago", i, calls[i].op, calls[i].input)
		}
	}
}

func TestSchedulerNoPurgeWhenAgeIsZero(t *testing.T) {
	api := newFakeAPI()
	batches, stop := startScheduler(t, api, SchedulerOptions{PurgeEvery: time.Millisecond})
	defer stop()
	expectNoStart(t, api)
	batches <- watcher.Batch{Removed: []string{"/lib/a"}}
	expectStart(t, api, "verify")
	api.release <- "1"
	expectNoStart(t, api)
}

func TestSchedulerDryRunVerifyAndPurge(t *testing.T) {
	api := newFakeAPI()
	rec := status.NewRecorder(nil)
	s := NewScheduler(SchedulerOptions{API: api, DryRun: true, PurgeAge: time.Hour, Status: rec, Logger: quiet})
	batches := make(chan watcher.Batch, 1)
	batches <- watcher.Batch{Removed: []string{"/lib/a"}}
	close(batches)
	// Run returns by itself once the batches are closed and handled.
	s.Run(context.Background(), batches)
	if calls := api.snapshot(); len(calls) != 0 {
		t.Fatalf("dry run called stash: %+v", calls)
	}
	snap := rec.Snapshot()
	if snap.LastVerify == nil || snap.LastVerify.Status != status.DryRun || !slices.Equal(snap.LastVerify.Paths, []string{"/lib/a"}) ||
		snap.LastPurge == nil || snap.LastPurge.Status != status.DryRun {
		t.Fatalf("dry run: %+v", snap)
	}
}
