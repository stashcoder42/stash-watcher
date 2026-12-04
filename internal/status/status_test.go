package status

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/stashcoder42/stash-watcher/internal/watcher"
)

// fakeClock returns t0 and moves on a second per call.
func fakeClock() (func() time.Time, time.Time) {
	t0 := time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC)
	n := 0
	return func() time.Time { n++; return t0.Add(time.Duration(n) * time.Second) }, t0
}

func get(t *testing.T, h http.Handler, path string) (int, string) {
	t.Helper()
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, httptest.NewRequestWithContext(context.Background(), http.MethodGet, path, nil))
	return rr.Code, rr.Body.String()
}

func TestHealthz(t *testing.T) {
	rec := NewRecorder(nil)
	ws := watcher.Status{}
	srv := &Server{Recorder: rec, Engine: func() watcher.Status { return ws }}
	h := srv.Handler()

	if code, body := get(t, h, "/healthz"); code != http.StatusServiceUnavailable || !strings.Contains(body, "watches not added") {
		t.Fatalf("before start: %d %q", code, body)
	}
	ws = watcher.Status{Watching: true, WatchedDirs: 3}
	if code, body := get(t, h, "/healthz"); code != http.StatusServiceUnavailable || !strings.Contains(body, "stash not reachable") {
		t.Fatalf("watching, stash never answered: %d %q", code, body)
	}
	rec.StashContact(nil)
	if code, body := get(t, h, "/healthz"); code != http.StatusOK || body != "ok\n" {
		t.Fatalf("healthy: %d %q", code, body)
	}
	rec.StashContact(errors.New("connection refused"))
	if code, _ := get(t, h, "/healthz"); code != http.StatusServiceUnavailable {
		t.Fatalf("stash lost: %d", code)
	}
	rec.StashContact(nil)
	ws.Watching = false // engine stopped
	if code, _ := get(t, h, "/healthz"); code != http.StatusServiceUnavailable {
		t.Fatalf("engine stopped: %d", code)
	}
	// No engine at all yet (main before the first configuration read).
	if code, _ := get(t, (&Server{Recorder: rec}).Handler(), "/healthz"); code != http.StatusServiceUnavailable {
		t.Fatalf("no engine: %d", code)
	}
	if code, _ := get(t, h, "/nope"); code != http.StatusNotFound {
		t.Fatalf("unknown path: %d", code)
	}
}

func TestStatusJSON(t *testing.T) {
	now, t0 := fakeClock()
	at := func(s int) time.Time { return t0.Add(time.Duration(s) * time.Second) }
	rec := NewRecorder(now)
	ws := watcher.Status{Watching: true, Roots: []string{"/lib"}, WatchedDirs: 42, PendingDirs: 2}
	srv := &Server{Recorder: rec, Engine: func() watcher.Status { return ws }, Version: "v1 (abc1234)", DryRun: true}

	rec.StashContact(nil)                                       // 1
	rec.JobStarted(KindScan, "7", []string{"/lib/a"})           // 2
	rec.JobEnded(KindScan, "7", []string{"/lib/a"}, "FINISHED") // 3
	rec.JobStarted(KindIdentify, "8", []string{"/lib/a"})       // 4
	rec.JobEnded(KindPurge, "9", nil, "FINISHED")               // 5, leaves identify in flight
	rec.Error(KindScan, errors.New("boom"))                     // 6
	rec.JobEnded(KindVerify, "10", []string{"/lib/x"}, "FINISHED")
	rec.SetQueued([]string{"/lib/c", "/lib/b"})
	rec.SetQueuedVerify([]string{"/lib/z", "/lib/y"})

	code, body := get(t, srv.Handler(), "/status")
	if code != http.StatusOK {
		t.Fatalf("code %d", code)
	}
	var got Report
	if err := json.Unmarshal([]byte(body), &got); err != nil {
		t.Fatalf("%v in %s", err, body)
	}
	want := Report{
		Version: "v1 (abc1234)", Healthy: true, DryRun: true,
		WatchedDirs: 42, PendingBatches: 4,
		Snapshot: Snapshot{
			Stash:        Stash{Reachable: true, LastContact: at(1)},
			QueuedPaths:  []string{"/lib/b", "/lib/c"},
			QueuedVerify: []string{"/lib/y", "/lib/z"},
			InFlight:     &Job{Kind: KindIdentify, ID: "8", Paths: []string{"/lib/a"}, Started: at(4)},
			LastScan:     &Run{At: at(3), Job: "7", Paths: []string{"/lib/a"}, Status: "FINISHED"},
			LastVerify:   &Run{At: at(7), Job: "10", Paths: []string{"/lib/x"}, Status: "FINISHED"},
			LastPurge:    &Run{At: at(5), Job: "9", Status: "FINISHED"},
			LastError:    &Error{At: at(6), Source: KindScan, Message: "boom"},
			LastIdentify: nil,
		},
		Watch: ws,
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("status =\n%+v\nwant\n%+v\nbody %s", got, want, body)
	}
	for _, key := range []string{`"watchedDirs": 42`, `"pendingBatches": 4`, `"inFlight": {`, `"lastScan": {`, `"lastIdentify": null`, `"lastVerify": {`, `"queuedVerify": [`, `"lastPurge": {`, `"lastError": {`, `"watching": true`} {
		if !strings.Contains(body, key) {
			t.Errorf("body lacks %s:\n%s", key, body)
		}
	}

	// A newer engine error wins as the last error; an older one does not.
	ws.LastError, ws.LastErrorAt = "inotify: no space", at(100)
	if r := srv.Report(); r.LastError == nil || r.LastError.Source != "watch" || r.LastError.Message != "inotify: no space" {
		t.Errorf("newer engine error: %+v", r.LastError)
	}
	ws.LastErrorAt = at(0)
	if r := srv.Report(); r.LastError == nil || r.LastError.Source != KindScan {
		t.Errorf("older engine error: %+v", r.LastError)
	}
}

func TestStatusEmpty(t *testing.T) {
	_, body := get(t, (&Server{}).Handler(), "/status")
	for _, key := range []string{`"healthy": false`, `"queuedPaths": []`, `"inFlight": null`, `"lastScan": null`, `"lastError": null`, `"reachable": false`} {
		if !strings.Contains(body, key) {
			t.Errorf("body lacks %s:\n%s", key, body)
		}
	}
	if strings.Contains(body, "lastContact") || strings.Contains(body, "lastErrorAt") {
		t.Errorf("zero times should be omitted:\n%s", body)
	}
}

func TestRecorderJobEndedOnlyClearsItsJob(t *testing.T) {
	rec := NewRecorder(nil)
	rec.JobStarted(KindIdentify, "2", nil)
	rec.JobEnded(KindScan, "", []string{"/a"}, DryRun)
	if s := rec.Snapshot(); s.InFlight == nil || s.InFlight.ID != "2" || s.LastScan.Status != DryRun {
		t.Fatalf("snapshot = %+v", s)
	}
	rec.JobEnded(KindIdentify, "2", nil, "FAILED")
	if s := rec.Snapshot(); s.InFlight != nil {
		t.Fatalf("in flight = %+v", s.InFlight)
	}
}

func TestNilRecorder(t *testing.T) {
	var rec *Recorder
	rec.SetQueued([]string{"/a"})
	rec.JobStarted(KindScan, "1", nil)
	rec.JobEnded(KindScan, "1", nil, "FINISHED")
	rec.Error("x", errors.New("y"))
	rec.StashContact(nil)
	if s := rec.Snapshot(); s.InFlight != nil || s.LastScan != nil || len(s.QueuedPaths) != 0 {
		t.Fatalf("snapshot = %+v", s)
	}
}

func TestListenAndServe(t *testing.T) {
	rec := NewRecorder(nil)
	rec.StashContact(nil)
	srv := &Server{Recorder: rec, Engine: func() watcher.Status { return watcher.Status{Watching: true} }}
	ctx, cancel := context.WithCancel(context.Background())
	addr, done, err := srv.ListenAndServe(ctx, "127.0.0.1:0", slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+addr.String()+"/healthz", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("healthz = %d", resp.StatusCode)
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("serve: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("server did not stop")
	}
	if _, _, err := srv.ListenAndServe(context.Background(), addr.String()+"x", slog.Default()); err == nil {
		t.Fatal("bad address accepted")
	}
}
