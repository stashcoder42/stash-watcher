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

type fakeSource struct{ cfg *stash.Config }

func (f *fakeSource) Configuration(context.Context) (*stash.Config, error) {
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
	mu       sync.Mutex
	calls    []call
	jobs     map[string]string // id -> status
	lastScan string
	scanErr  error
	release  chan string // job id to finish
	started  chan string // op names, as calls arrive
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

	batches <- watcher.Batch{Ready: []string{"/lib/a"}, Removed: []string{"/lib/gone"}}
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
	batches, stop := startScheduler(t, api, SchedulerOptions{Config: func() *stash.Config { return withIdentify }, Identify: true, DryRun: true})
	batches <- watcher.Batch{Ready: []string{"/lib/a"}}
	batches <- watcher.Batch{Ready: []string{"/lib/b"}}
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
