//go:build integration

// Package it holds the integration tests, run by scripts/it.sh against a
// scratch stash built from stashcoder42-main.
package it

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stashcoder42/stash-watcher/internal/pipeline"
	"github.com/stashcoder42/stash-watcher/internal/stash"
	"github.com/stashcoder42/stash-watcher/internal/status"
	"github.com/stashcoder42/stash-watcher/internal/watcher"
)

func env(t *testing.T, name string) string {
	t.Helper()
	v := os.Getenv(name)
	if v == "" {
		t.Skipf("%s not set; run scripts/it.sh", name)
	}
	return v
}

// mutationCounter is an http.RoundTripper that counts GraphQL mutations.
type mutationCounter struct {
	mu        sync.Mutex
	mutations []string
}

func (m *mutationCounter) RoundTrip(req *http.Request) (*http.Response, error) {
	body, err := io.ReadAll(req.Body)
	if err != nil {
		return nil, err
	}
	if strings.Contains(string(body), `"query":"mutation`) {
		m.mu.Lock()
		m.mutations = append(m.mutations, string(body))
		m.mu.Unlock()
	}
	req.Body = io.NopCloser(bytes.NewReader(body))
	return http.DefaultTransport.RoundTrip(req)
}

func (m *mutationCounter) count() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.mutations)
}

// call is one scan or identify the pipeline made, with the status the last
// scan job had in stash at that moment.
type call struct {
	op        string
	paths     []string
	id        string
	scanState string
}

// recordingAPI forwards to stash and records the scheduler's calls.
type recordingAPI struct {
	*stash.Client
	probe *stash.Client

	mu       sync.Mutex
	calls    []call
	lastScan string
}

func (r *recordingAPI) note(ctx context.Context, op string, input map[string]any) call {
	c := call{op: op, paths: input["paths"].([]string)}
	r.mu.Lock()
	last := r.lastScan
	r.mu.Unlock()
	if last != "" {
		if j, err := r.probe.FindJob(ctx, last); err == nil && j != nil {
			c.scanState = j.Status
		}
	}
	return c
}

func (r *recordingAPI) add(c call) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls = append(r.calls, c)
	if c.op == "scan" {
		r.lastScan = c.id
	}
}

func (r *recordingAPI) MetadataScan(ctx context.Context, input map[string]any) (string, error) {
	c := r.note(ctx, "scan", input)
	id, err := r.Client.MetadataScan(ctx, input)
	c.id = id
	if err == nil {
		r.add(c)
	}
	return id, err
}

func (r *recordingAPI) MetadataIdentify(ctx context.Context, input map[string]any) (string, error) {
	c := r.note(ctx, "identify", input)
	id, err := r.Client.MetadataIdentify(ctx, input)
	c.id = id
	if err == nil {
		r.add(c)
	}
	return id, err
}

func (r *recordingAPI) snapshot() []call {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.calls)
}

// logBuffer is a concurrency-safe log sink.
type logBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *logBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

func (l *logBuffer) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.String()
}

// startPipeline wires config poller, engine, scheduler and the status
// server as main does, with short timings, and returns the status server's
// base URL and a stop function.
func startPipeline(t *testing.T, api pipeline.API, src pipeline.ConfigSource, dryRun bool, logs io.Writer) (string, func()) {
	t.Helper()
	log := slog.New(slog.NewTextHandler(io.MultiWriter(logs, testWriter{t}), &slog.HandlerOptions{Level: slog.LevelDebug}))
	ctx, cancel := context.WithCancel(context.Background())
	rec := status.NewRecorder(nil)
	poller := &pipeline.ConfigPoller{Source: src, Interval: time.Second, IgnoreNames: watcher.DefaultIgnoreNames, Logger: log, Status: rec}
	roots, filter, err := poller.Load(ctx)
	if err != nil {
		t.Fatal(err)
	}
	eng, err := watcher.New(watcher.Options{
		Roots:   roots,
		Filter:  filter,
		Timings: watcher.Timings{Quiet: time.Second, Settle: 500 * time.Millisecond, MaxWait: 30 * time.Second, Tick: 100 * time.Millisecond},
		Logger:  log,
	})
	if err != nil {
		t.Fatal(err)
	}
	sched := pipeline.NewScheduler(pipeline.SchedulerOptions{
		API: api, Config: poller.Current, Identify: true, DryRun: dryRun,
		JobPoll: 200 * time.Millisecond, Logger: log, Status: rec,
	})
	srv := &status.Server{Recorder: rec, Engine: eng.Status, DryRun: dryRun}
	addr, httpDone, err := srv.ListenAndServe(ctx, "127.0.0.1:0", log)
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	wg.Add(3)
	go func() { defer wg.Done(); poller.Run(ctx, eng) }()
	go func() { defer wg.Done(); sched.Run(ctx, eng.Batches()) }()
	go func() {
		defer wg.Done()
		if err := eng.Run(ctx); err != nil {
			t.Error(err)
		}
	}()
	base := "http://" + addr.String()
	waitFor(t, 5*time.Second, func() bool { return eng.Status().WatchedDirs >= 1 })
	return base, func() {
		cancel()
		wg.Wait()
		if err := <-httpDone; err != nil {
			t.Error(err)
		}
	}
}

// getStatus fetches /healthz's code and the /status report.
func getStatus(t *testing.T, base string) (int, status.Report) {
	t.Helper()
	get := func(path string) *http.Response {
		req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, base+path, nil)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		return resp
	}
	hz := get("/healthz")
	_ = hz.Body.Close()
	resp := get("/status")
	defer func() { _ = resp.Body.Close() }()
	var r status.Report
	if err := json.NewDecoder(resp.Body).Decode(&r); err != nil {
		t.Fatal(err)
	}
	return hz.StatusCode, r
}

type testWriter struct{ t *testing.T }

func (w testWriter) Write(p []byte) (int, error) {
	w.t.Log(strings.TrimSpace(string(p)))
	return len(p), nil
}

func waitFor(t *testing.T, d time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(d)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("condition not met within %s", d)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// dropFile copies the sample video into a new directory under the library.
func dropFile(t *testing.T, library, dir string) (string, string) {
	t.Helper()
	data, err := os.ReadFile(env(t, "STASH_IT_MEDIA"))
	if err != nil {
		t.Fatal(err)
	}
	d := filepath.Join(library, dir)
	if err := os.Mkdir(d, 0o755); err != nil {
		t.Fatal(err)
	}
	f := filepath.Join(d, "clip.mp4")
	if err := os.WriteFile(f, data, 0o644); err != nil {
		t.Fatal(err)
	}
	return d, f
}

func scenePaths(t *testing.T, c *stash.Client) []string {
	t.Helper()
	var out struct {
		FindScenes struct {
			Scenes []struct {
				Files []struct {
					Path string `json:"path"`
				} `json:"files"`
			} `json:"scenes"`
		} `json:"findScenes"`
	}
	if err := c.Do(context.Background(), `{ findScenes(filter: {per_page: -1}) { scenes { files { path } } } }`, nil, &out); err != nil {
		t.Fatal(err)
	}
	var paths []string
	for _, s := range out.FindScenes.Scenes {
		for _, f := range s.Files {
			paths = append(paths, f.Path)
		}
	}
	return paths
}

func activeJobs(t *testing.T, c *stash.Client) int {
	t.Helper()
	var out struct {
		JobQueue []struct{ ID string } `json:"jobQueue"`
	}
	if err := c.Do(context.Background(), `{ jobQueue { id } }`, nil, &out); err != nil {
		t.Fatal(err)
	}
	return len(out.JobQueue)
}

// scanJobs counts the scan jobs stash still knows (it keeps its last ten
// finished jobs, more than this test starts).
func scanJobs(t *testing.T, c *stash.Client) int {
	t.Helper()
	n := 0
	for id := 1; id <= 20; id++ {
		var out struct {
			Job *struct {
				Description string `json:"description"`
			} `json:"findJob"`
		}
		if err := c.Do(context.Background(), `query($id: ID!) { findJob(input: {id: $id}) { description } }`,
			map[string]any{"id": strconv.Itoa(id)}, &out); err != nil {
			t.Fatal(err)
		}
		if out.Job != nil && out.Job.Description == "Scanning..." {
			n++
		}
	}
	return n
}

// TestPipeline runs the dry run first, then the real pipeline, against the
// same scratch stash.
func TestPipeline(t *testing.T) {
	url := env(t, "STASH_IT_URL")
	library := env(t, "STASH_IT_LIBRARY")
	probe := stash.NewClient(url, "", nil)

	// Saved defaults: a scan option and an identify source that needs no
	// network, so the pipeline forwards both against the real schema.
	if err := probe.Do(context.Background(), `mutation { configureDefaults(input: {
		scan: {scanGenerateCovers: true}
		identify: {sources: [{source: {scraper_id: "builtin_autotag"}}], options: {setOrganized: false}}
	}) { scan { scanGenerateCovers } } }`, nil, nil); err != nil {
		t.Fatal(err)
	}

	t.Run("dry run makes no mutations", func(t *testing.T) {
		counter := &mutationCounter{}
		client := stash.NewClient(url, "", &http.Client{Transport: counter, Timeout: time.Minute})
		var logs logBuffer
		base, stop := startPipeline(t, client, client, true, &logs)
		dir, file := dropFile(t, library, "dry")
		waitFor(t, 30*time.Second, func() bool {
			s := logs.String()
			return strings.Contains(s, "would call metadataIdentify") && strings.Contains(s, dir)
		})
		code, rep := getStatus(t, base)
		stop()
		if code != http.StatusOK || !rep.Healthy || !rep.DryRun || rep.LastScan == nil || rep.LastScan.Status != status.DryRun ||
			!reflect.DeepEqual(rep.LastScan.Paths, []string{dir}) {
			t.Errorf("dry-run status: healthz %d, report %+v", code, rep)
		}
		if n := counter.count(); n != 0 {
			t.Fatalf("dry run sent %d mutations: %v", n, counter.mutations)
		}
		if slices.Contains(scenePaths(t, probe), file) {
			t.Fatal("dry run imported the file")
		}
		if n := activeJobs(t, probe); n != 0 {
			t.Fatalf("dry run left %d jobs in stash's queue", n)
		}
		// Clear the dry-run directory so the next subtest sees only its own.
		if err := os.RemoveAll(dir); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("one scan for the new directory, then identify", func(t *testing.T) {
		client := stash.NewClient(url, "", nil)
		api := &recordingAPI{Client: client, probe: probe}
		var logs logBuffer
		base, stop := startPipeline(t, api, client, false, &logs)
		if code, rep := getStatus(t, base); code != http.StatusOK || !rep.Healthy || rep.WatchedDirs < 1 || !rep.Stash.Reachable {
			t.Errorf("before the drop: healthz %d, report %+v", code, rep)
		}
		dir, file := dropFile(t, library, "new")
		waitFor(t, 60*time.Second, func() bool {
			return strings.Contains(logs.String(), `msg="job finished" kind=identify`)
		})
		// Give the engine time to report anything else it would scan.
		time.Sleep(3 * time.Second)
		code, rep := getStatus(t, base)
		stop()
		if code != http.StatusOK || rep.InFlight != nil || rep.PendingBatches != 0 ||
			rep.LastScan == nil || rep.LastScan.Status != stash.JobFinished || !reflect.DeepEqual(rep.LastScan.Paths, []string{dir}) ||
			rep.LastIdentify == nil || rep.LastIdentify.Status != stash.JobFinished || !reflect.DeepEqual(rep.LastIdentify.Paths, []string{dir}) ||
			rep.LastError != nil {
			t.Errorf("after the run: healthz %d, report %+v", code, rep)
		}

		calls := api.snapshot()
		if len(calls) != 2 {
			t.Fatalf("calls = %+v, want one scan then one identify", calls)
		}
		scan, ident := calls[0], calls[1]
		if scan.op != "scan" || !reflect.DeepEqual(scan.paths, []string{dir}) {
			t.Errorf("first call = %+v, want a scan of [%s]", scan, dir)
		}
		if ident.op != "identify" || !reflect.DeepEqual(ident.paths, []string{dir}) {
			t.Errorf("second call = %+v, want an identify of [%s]", ident, dir)
		}
		if ident.scanState != stash.JobFinished {
			t.Errorf("identify started while the scan job was %q", ident.scanState)
		}
		if j, err := probe.FindJob(context.Background(), scan.id); err != nil || j == nil || j.Status != stash.JobFinished {
			t.Errorf("scan job = %+v, %v", j, err)
		}
		// Stash itself ran exactly one scan job (its scan also starts a
		// "Generating for scanned files..." job, which is not a scan).
		if n := scanJobs(t, probe); n != 1 {
			t.Errorf("stash ran %d scan jobs, want 1", n)
		}
		if got := scenePaths(t, probe); !reflect.DeepEqual(got, []string{file}) {
			t.Errorf("scenes = %v, want only %s", got, file)
		}
	})
}
