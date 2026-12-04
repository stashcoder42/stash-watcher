package status

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"time"

	"github.com/stashcoder42/stash-watcher/internal/watcher"
)

// Report is the /status document.
type Report struct {
	Version string `json:"version"`
	Healthy bool   `json:"healthy"`
	DryRun  bool   `json:"dryRun"`
	// WatchedDirs is the number of directories with a watch.
	WatchedDirs int `json:"watchedDirs"`
	// PendingBatches is the number of directories waiting: still settling
	// in the engine, or ready and queued for the next scan.
	PendingBatches int `json:"pendingBatches"`
	Snapshot
	Watch watcher.Status `json:"watch"`
}

// Server serves /healthz and /status.
type Server struct {
	Recorder *Recorder
	// Engine returns the watch engine's status; nil means not started.
	Engine  func() watcher.Status
	Version string
	DryRun  bool
}

// Report builds the current report.
func (s *Server) Report() Report {
	var ws watcher.Status
	if s.Engine != nil {
		ws = s.Engine()
	}
	snap := s.Recorder.Snapshot()
	r := Report{
		Version:        s.Version,
		DryRun:         s.DryRun,
		WatchedDirs:    ws.WatchedDirs,
		PendingBatches: ws.PendingDirs + len(snap.QueuedPaths),
		Snapshot:       snap,
		Watch:          ws,
	}
	if ws.LastError != "" && (r.LastError == nil || ws.LastErrorAt.After(r.LastError.At)) {
		r.LastError = &Error{At: ws.LastErrorAt, Source: "watch", Message: ws.LastError}
	}
	r.Healthy = healthProblem(ws, snap) == ""
	return r
}

// healthProblem says why the watcher is not healthy, or "" when it is: it
// is healthy once its watches are added and stash answered the last
// configuration read.
func healthProblem(ws watcher.Status, snap Snapshot) string {
	switch {
	case !ws.Watching:
		return "watches not added yet"
	case !snap.Stash.Reachable:
		return "stash not reachable"
	}
	return ""
}

// Handler returns the HTTP handler for /healthz and /status.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		var ws watcher.Status
		if s.Engine != nil {
			ws = s.Engine()
		}
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		if p := healthProblem(ws, s.Recorder.Snapshot()); p != "" {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(p + "\n"))
			return
		}
		_, _ = w.Write([]byte("ok\n"))
	})
	mux.HandleFunc("GET /status", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		enc := json.NewEncoder(w)
		enc.SetIndent("", "  ")
		_ = enc.Encode(s.Report())
	})
	return mux
}

// ListenAndServe serves the handler on addr until ctx ends. It returns once
// the listener is bound or failed, and serves in the background; the
// returned channel yields the server's final error (nil after a clean
// shutdown).
func (s *Server) ListenAndServe(ctx context.Context, addr string, log *slog.Logger) (net.Addr, <-chan error, error) {
	ln, err := (&net.ListenConfig{}).Listen(ctx, "tcp", addr)
	if err != nil {
		return nil, nil, err
	}
	srv := &http.Server{Handler: s.Handler(), ReadHeaderTimeout: 10 * time.Second}
	done := make(chan error, 1)
	go func() {
		err := srv.Serve(ln)
		if errors.Is(err, http.ErrServerClosed) {
			err = nil
		}
		done <- err
	}()
	go func() {
		<-ctx.Done()
		sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := srv.Shutdown(sctx); err != nil {
			log.Warn("http shutdown", "err", err)
		}
	}()
	log.Info("http listening", "addr", ln.Addr().String())
	return ln.Addr(), done, nil
}
