package watcher

import (
	"context"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"
)

// TestRunWithFsnotify drives the real fsnotify backend with short timings,
// to check the wiring that the fake-clock tests bypass.
func TestRunWithFsnotify(t *testing.T) {
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	filter, err := NewFilter(nil, nil, DefaultIgnoreNames)
	if err != nil {
		t.Fatal(err)
	}
	eng, err := New(Options{
		Roots:   []string{root},
		Filter:  filter,
		Timings: Timings{Quiet: 200 * time.Millisecond, Settle: 100 * time.Millisecond, MaxWait: 10 * time.Second, Tick: 20 * time.Millisecond},
		Logger:  slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatal(err)
	}
	if eng.Status().Watching {
		t.Fatal("Watching before Run")
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- eng.Run(ctx) }()
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
		if eng.Status().Watching {
			t.Error("Watching after Run returned")
		}
	}()

	waitFor(t, func() bool { s := eng.Status(); return s.Watching && s.WatchedDirs == 1 })

	dir := filepath.Join(root, "new")
	if err := os.MkdirAll(filepath.Join(dir, "sub"), 0o755); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { return eng.Status().WatchedDirs == 3 })
	for _, name := range []string{"a.mkv", "sub/b.mkv", "c.mkv.part"} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte("data"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	b := nextBatch(t, eng)
	if !slices.Equal(b.Ready, []string{dir}) || len(b.Removed) != 0 {
		t.Fatalf("batch = %+v, want Ready [%s]", b, dir)
	}

	if err := os.RemoveAll(filepath.Join(dir, "sub")); err != nil {
		t.Fatal(err)
	}
	b = nextBatch(t, eng)
	if len(b.Ready) != 0 || !slices.Contains(b.Removed, filepath.Join(dir, "sub")) {
		t.Fatalf("batch = %+v, want the removed sub directory", b)
	}
	waitFor(t, func() bool { return eng.Status().WatchedDirs == 2 })
}

func nextBatch(t *testing.T, eng *Engine) Batch {
	t.Helper()
	select {
	case b := <-eng.Batches():
		return b
	case <-time.After(5 * time.Second):
		t.Fatal("no batch within 5s")
		return Batch{}
	}
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("condition not met within 5s")
		}
		time.Sleep(10 * time.Millisecond)
	}
}
