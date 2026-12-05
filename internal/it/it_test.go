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
	sceneIDs  []string
	input     map[string]any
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
	paths, _ := input["paths"].([]string)
	ids, _ := input["sceneIDs"].([]string)
	c := call{op: op, paths: paths, sceneIDs: ids}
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

func (r *recordingAPI) VerifyPaths(ctx context.Context, input map[string]any) (string, error) {
	c := r.note(ctx, "verify", input)
	c.input = input
	id, err := r.Client.VerifyPaths(ctx, input)
	c.id = id
	if err == nil {
		r.add(c)
	}
	return id, err
}

func (r *recordingAPI) PurgeMissing(ctx context.Context, input map[string]any) (string, error) {
	c := call{op: "purge", input: input}
	id, err := r.Client.PurgeMissing(ctx, input)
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
func startPipeline(t *testing.T, api pipeline.API, src pipeline.ConfigSource, dryRun bool, purgeAge time.Duration, logs io.Writer) (string, func()) {
	t.Helper()
	log := slog.New(slog.NewTextHandler(io.MultiWriter(logs, testWriter{t}), &slog.HandlerOptions{Level: slog.LevelDebug}))
	ctx, cancel := context.WithCancel(context.Background())
	rec := status.NewRecorder(nil)
	poller := &pipeline.ConfigPoller{Source: src, Interval: time.Second, IgnoreNames: watcher.DefaultIgnoreNames, Logger: log, Status: rec}
	// Load retries forever, as main wants; bound it here so a schema break
	// (a field stash no longer has) fails the test instead of hanging it.
	loadCtx, loadCancel := context.WithTimeout(ctx, 20*time.Second)
	roots, filter, err := poller.Load(loadCtx)
	loadCancel()
	if err != nil {
		cancel()
		t.Fatalf("load stash configuration: %v", err)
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
		PurgeAge: purgeAge, PurgeEvery: time.Hour,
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
	return dropMedia(t, env(t, "STASH_IT_MEDIA"), library, dir)
}

// dropMedia copies src into a new directory dir under the library, as
// clip.mp4.
func dropMedia(t *testing.T, src, library, dir string) (string, string) {
	t.Helper()
	data, err := os.ReadFile(src)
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

// sceneFile is one scene's file as stash has it.
type sceneFile struct {
	scene        string
	missingSince *string
}

// sceneFiles maps each scene file path stash has to its scene.
func sceneFiles(t *testing.T, c *stash.Client) map[string]sceneFile {
	t.Helper()
	var out struct {
		FindScenes struct {
			Scenes []struct {
				ID    string `json:"id"`
				Files []struct {
					Path         string  `json:"path"`
					MissingSince *string `json:"missing_since"`
				} `json:"files"`
			} `json:"scenes"`
		} `json:"findScenes"`
	}
	if err := c.Do(context.Background(), `{ findScenes(filter: {per_page: -1}) { scenes { id files { path missing_since } } } }`, nil, &out); err != nil {
		t.Fatal(err)
	}
	files := map[string]sceneFile{}
	for _, s := range out.FindScenes.Scenes {
		for _, f := range s.Files {
			files[f.Path] = sceneFile{scene: s.ID, missingSince: f.MissingSince}
		}
	}
	return files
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
		base, stop := startPipeline(t, client, client, true, time.Hour, &logs)
		dir, file := dropFile(t, library, "dry")
		waitFor(t, 30*time.Second, func() bool {
			s := logs.String()
			return strings.Contains(s, "would call metadataIdentify") && strings.Contains(s, dir)
		})
		if err := os.Remove(file); err != nil {
			t.Fatal(err)
		}
		waitFor(t, 30*time.Second, func() bool { return strings.Contains(logs.String(), "would call verifyPaths") })
		code, rep := getStatus(t, base)
		stop()
		if code != http.StatusOK || !rep.Healthy || !rep.DryRun || rep.LastScan == nil || rep.LastScan.Status != status.DryRun ||
			!reflect.DeepEqual(rep.LastScan.Paths, []string{dir}) ||
			rep.LastVerify == nil || rep.LastVerify.Status != status.DryRun || !reflect.DeepEqual(rep.LastVerify.Paths, []string{dir}) ||
			rep.LastPurge == nil || rep.LastPurge.Status != status.DryRun {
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
		base, stop := startPipeline(t, api, client, false, 0, &logs)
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

// TestRemovals covers deletes and moves: a deleted file is marked missing
// and keeps its scene, a file moved into another watched directory is
// re-linked by the scan of that directory, and the purge deletes only what
// has been missing longer than its threshold.
func TestRemovals(t *testing.T) {
	url := env(t, "STASH_IT_URL")
	library := env(t, "STASH_IT_LIBRARY")
	media := env(t, "STASH_IT_MEDIA_DIR")
	probe := stash.NewClient(url, "", nil)
	client := stash.NewClient(url, "", nil)
	api := &recordingAPI{Client: client, probe: probe}
	var logs logBuffer
	finished := func(logs *logBuffer, kind string) int {
		return strings.Count(logs.String(), `msg="job finished" kind=`+kind)
	}

	_, stop := startPipeline(t, api, client, false, 0, &logs)
	goneDir, goneFile := dropMedia(t, filepath.Join(media, "sample-b.mp4"), library, "rm-gone")
	fromDir, fromFile := dropMedia(t, filepath.Join(media, "sample-c.mp4"), library, "rm-from")
	toDir := filepath.Join(library, "rm-to")
	if err := os.Mkdir(toDir, 0o755); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 60*time.Second, func() bool {
		f := sceneFiles(t, probe)
		_, gone := f[goneFile]
		_, from := f[fromFile]
		return gone && from && activeJobs(t, probe) == 0
	})
	time.Sleep(3 * time.Second) // let the new rm-to directory settle too
	waitFor(t, 30*time.Second, func() bool { return activeJobs(t, probe) == 0 })
	before := sceneFiles(t, probe)
	calls0 := len(api.snapshot())

	// Delete one file and move the other into a watched directory.
	toFile := filepath.Join(toDir, "clip.mp4")
	if err := os.Remove(goneFile); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(fromFile, toFile); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 60*time.Second, func() bool {
		f := sceneFiles(t, probe)
		_, moved := f[toFile]
		return f[goneFile].missingSince != nil && moved && activeJobs(t, probe) == 0
	})
	time.Sleep(3 * time.Second) // anything else the engine would send
	waitFor(t, 30*time.Second, func() bool { return activeJobs(t, probe) == 0 })
	stop()

	var verifies []string
	for _, c := range api.snapshot()[calls0:] {
		switch c.op {
		case "verify":
			if c.input["purgeMissing"] != false {
				t.Errorf("verify input %v does not turn purging off", c.input)
			}
			verifies = append(verifies, c.paths...)
		case "purge":
			t.Errorf("purge called with the purge off: %v", c.input)
		}
	}
	slices.Sort(verifies)
	if want := []string{fromDir, goneDir}; !reflect.DeepEqual(verifies, want) {
		t.Errorf("verified %v, want the directories that lost a file %v", verifies, want)
	}
	after := sceneFiles(t, probe)
	if g, ok := after[goneFile]; !ok || g.scene != before[goneFile].scene || g.missingSince == nil {
		t.Errorf("deleted file = %+v (present %v), want its scene kept and the file marked missing", g, ok)
	}
	if m, ok := after[toFile]; !ok || m.scene != before[fromFile].scene || m.missingSince != nil {
		t.Errorf("moved file = %+v (present %v), want scene %s re-linked and not missing", m, ok, before[fromFile].scene)
	}
	if _, ok := after[fromFile]; ok {
		t.Errorf("old path of the moved file still in stash")
	}

	// The purge removes only what has been missing longer than its
	// threshold: the deleted file above, not one that just went missing.
	time.Sleep(5 * time.Second)
	recentDir, recentFile := dropMedia(t, filepath.Join(media, "sample-d.mp4"), library, "rm-recent")
	if _, err := probe.MetadataScan(context.Background(), map[string]any{"paths": []string{recentDir}}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 60*time.Second, func() bool { _, ok := sceneFiles(t, probe)[recentFile]; return ok && activeJobs(t, probe) == 0 })
	if err := os.Remove(recentFile); err != nil {
		t.Fatal(err)
	}
	id, err := probe.VerifyPaths(context.Background(), map[string]any{"paths": []string{recentDir}, "purgeMissing": false})
	if err != nil {
		t.Fatal(err)
	}
	if j, err := stash.WaitJob(context.Background(), probe.FindJob, id, 200*time.Millisecond); err != nil || j.Status != stash.JobFinished {
		t.Fatalf("verify of the recent file = %+v, %v", j, err)
	}
	if r := sceneFiles(t, probe)[recentFile]; r.missingSince == nil {
		t.Fatal("recent file not marked missing")
	}

	api = &recordingAPI{Client: client, probe: probe}
	var purgeLogs logBuffer
	_, stop = startPipeline(t, api, client, false, 3*time.Second, &purgeLogs)
	waitFor(t, 60*time.Second, func() bool { return finished(&purgeLogs, "purge") > 0 })
	stop()
	if calls := api.snapshot(); len(calls) != 1 || calls[0].op != "purge" {
		t.Errorf("calls = %+v, want one purge", calls)
	}
	final := sceneFiles(t, probe)
	if _, ok := final[goneFile]; ok {
		t.Errorf("file missing for longer than the threshold was not purged")
	}
	if r, ok := final[recentFile]; !ok || r.missingSince == nil {
		t.Errorf("recently missing file = %+v (present %v), want it kept", r, ok)
	}
	if _, ok := final[toFile]; !ok {
		t.Errorf("moved file was purged")
	}
}

// sceneState is what the loose-file test checks on a scene.
type sceneState struct {
	ID        string
	UpdatedAt string
	Tags      []string
}

// sceneByFile returns the scene that has file, or nil.
func sceneByFile(t *testing.T, c *stash.Client, file string) *sceneState {
	t.Helper()
	var out struct {
		FindScenes struct {
			Scenes []struct {
				ID        string `json:"id"`
				UpdatedAt string `json:"updated_at"`
				Tags      []struct {
					Name string `json:"name"`
				} `json:"tags"`
				Files []struct {
					Path string `json:"path"`
				} `json:"files"`
			} `json:"scenes"`
		} `json:"findScenes"`
	}
	if err := c.Do(context.Background(), `{ findScenes(filter: {per_page: -1}) { scenes { id updated_at tags { name } files { path } } } }`, nil, &out); err != nil {
		t.Fatal(err)
	}
	for _, s := range out.FindScenes.Scenes {
		for _, f := range s.Files {
			if f.Path == file {
				st := &sceneState{ID: s.ID, UpdatedAt: s.UpdatedAt}
				for _, tag := range s.Tags {
					st.Tags = append(st.Tags, tag.Name)
				}
				return st
			}
		}
	}
	return nil
}

// runJob starts a job with start and waits for it to finish.
func runJob(t *testing.T, c *stash.Client, start func(context.Context, map[string]any) (string, error), input map[string]any) {
	t.Helper()
	id, err := start(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}
	if j, err := stash.WaitJob(context.Background(), c.FindJob, id, 200*time.Millisecond); err != nil || j.Status != stash.JobFinished {
		t.Fatalf("job %s = %+v, %v", id, j, err)
	}
}

// TestLooseFileInExistingDir drops a file into a directory that already
// holds an identified scene. Only the new file is scanned and identified:
// a tag that the auto-tagger would now give both files lands only on the
// new scene, and the old scene is not touched.
func TestLooseFileInExistingDir(t *testing.T) {
	url := env(t, "STASH_IT_URL")
	library := env(t, "STASH_IT_LIBRARY")
	media := env(t, "STASH_IT_MEDIA_DIR")
	probe := stash.NewClient(url, "", nil)
	ctx := context.Background()

	// The existing directory and its scene, scanned and identified before
	// the watcher starts.
	dir := filepath.Join(library, "loose")
	if err := os.Mkdir(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	copyFile := func(src, dst string) {
		t.Helper()
		data, err := os.ReadFile(src)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(dst, data, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	oldFile := filepath.Join(dir, "looseclip-old.mp4")
	copyFile(filepath.Join(media, "sample-e.mp4"), oldFile)
	runJob(t, probe, probe.MetadataScan, map[string]any{"paths": []string{dir}})
	waitFor(t, 30*time.Second, func() bool { return activeJobs(t, probe) == 0 })
	runJob(t, probe, probe.MetadataIdentify, map[string]any{
		"sources": []any{map[string]any{"source": map[string]any{"scraper_id": "builtin_autotag"}}},
		"paths":   []string{dir},
	})
	before := sceneByFile(t, probe, oldFile)
	if before == nil || len(before.Tags) != 0 {
		t.Fatalf("old scene = %+v, want one with no tags", before)
	}
	// From now on the auto-tagger tags any scene whose path has "looseclip".
	if err := probe.Do(ctx, `mutation { tagCreate(input: {name: "looseclip"}) { id } }`, nil, nil); err != nil {
		t.Fatal(err)
	}
	time.Sleep(1100 * time.Millisecond) // so a touched scene would get a new updated_at

	client := stash.NewClient(url, "", nil)
	api := &recordingAPI{Client: client, probe: probe}
	var logs logBuffer
	base, stop := startPipeline(t, api, client, false, 0, &logs)
	newFile := filepath.Join(dir, "looseclip-new.mp4")
	copyFile(filepath.Join(media, "sample-f.mp4"), newFile)
	waitFor(t, 60*time.Second, func() bool {
		return strings.Contains(logs.String(), `msg="job finished" kind=identify`)
	})
	time.Sleep(3 * time.Second) // anything else the engine would send
	waitFor(t, 30*time.Second, func() bool { return activeJobs(t, probe) == 0 })
	_, rep := getStatus(t, base)
	stop()

	created := sceneByFile(t, probe, newFile)
	if created == nil {
		t.Fatal("new file not imported")
	}
	calls := api.snapshot()
	if len(calls) != 2 {
		t.Fatalf("calls = %+v, want one scan then one identify", calls)
	}
	if scan := calls[0]; scan.op != "scan" || !reflect.DeepEqual(scan.paths, []string{newFile}) {
		t.Errorf("first call = %+v, want a scan of [%s] alone", scan, newFile)
	}
	if ident := calls[1]; ident.op != "identify" || ident.paths != nil || !reflect.DeepEqual(ident.sceneIDs, []string{created.ID}) {
		t.Errorf("second call = %+v, want an identify of scene %s alone", ident, created.ID)
	}
	if rep.LastIdentify == nil || rep.LastIdentify.Status != stash.JobFinished || !reflect.DeepEqual(rep.LastIdentify.Paths, []string{newFile}) {
		t.Errorf("last identify = %+v", rep.LastIdentify)
	}
	if !reflect.DeepEqual(created.Tags, []string{"looseclip"}) {
		t.Errorf("new scene tags = %v, want [looseclip] (identify did not run on it)", created.Tags)
	}
	after := sceneByFile(t, probe, oldFile)
	if after == nil || !reflect.DeepEqual(after, before) {
		t.Errorf("old scene = %+v, want it untouched: %+v", after, before)
	}
}
