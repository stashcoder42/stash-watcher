// Package status keeps what the watcher reports about itself and serves it
// as /healthz and /status.
package status

import (
	"slices"
	"sync"
	"time"
)

// Job kinds, as recorded by Recorder.JobStarted and JobEnded.
const (
	KindScan     = "scan"
	KindIdentify = "identify"
	KindVerify   = "verify"
	KindPurge    = "purge"
)

// DryRun is the status of a run that was only logged.
const DryRun = "DRY_RUN"

// Job is the job of ours stash is running.
type Job struct {
	Kind    string    `json:"kind"`
	ID      string    `json:"id"`
	Paths   []string  `json:"paths,omitempty"`
	Started time.Time `json:"started"`
}

// Run is how the last job of one kind ended.
type Run struct {
	At     time.Time `json:"at"`
	Job    string    `json:"job,omitempty"`
	Paths  []string  `json:"paths,omitempty"`
	Status string    `json:"status"`
}

// Error is the last error seen, with where it came from.
type Error struct {
	At      time.Time `json:"at"`
	Source  string    `json:"source"`
	Message string    `json:"message"`
}

// Stash is what the watcher last saw of stash.
type Stash struct {
	// Reachable is whether the last configuration read succeeded.
	Reachable   bool      `json:"reachable"`
	LastContact time.Time `json:"lastContact,omitzero"`
	LastError   string    `json:"lastError,omitempty"`
}

// Snapshot is a copy of a Recorder's state.
type Snapshot struct {
	Stash Stash `json:"stash"`
	// QueuedPaths are ready directories waiting for the next scan.
	QueuedPaths []string `json:"queuedPaths"`
	// QueuedVerify are directories waiting to be checked for deleted files.
	QueuedVerify []string `json:"queuedVerify"`
	InFlight     *Job     `json:"inFlight"`
	LastScan     *Run     `json:"lastScan"`
	LastIdentify *Run     `json:"lastIdentify"`
	LastVerify   *Run     `json:"lastVerify"`
	LastPurge    *Run     `json:"lastPurge"`
	LastError    *Error   `json:"lastError"`
}

// Recorder collects status from the config poller and the scheduler. It is
// safe for concurrent use, and every method is a no-op on a nil Recorder.
type Recorder struct {
	now func() time.Time

	mu       sync.Mutex
	stash    Stash
	queued   []string
	verify   []string
	inFlight *Job
	last     map[string]Run
	lastErr  *Error
}

// NewRecorder returns a Recorder on the wall clock; now may be nil.
func NewRecorder(now func() time.Time) *Recorder {
	if now == nil {
		now = time.Now
	}
	return &Recorder{now: now, last: map[string]Run{}}
}

// SetQueued records the directories waiting for the next scan.
func (r *Recorder) SetQueued(paths []string) {
	if r == nil {
		return
	}
	paths = slices.Clone(paths)
	slices.Sort(paths)
	r.mu.Lock()
	defer r.mu.Unlock()
	r.queued = paths
}

// SetQueuedVerify records the directories waiting to be checked for
// deleted files.
func (r *Recorder) SetQueuedVerify(paths []string) {
	if r == nil {
		return
	}
	paths = slices.Clone(paths)
	slices.Sort(paths)
	r.mu.Lock()
	defer r.mu.Unlock()
	r.verify = paths
}

// JobStarted records the job now in flight.
func (r *Recorder) JobStarted(kind, id string, paths []string) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.inFlight = &Job{Kind: kind, ID: id, Paths: slices.Clone(paths), Started: r.now()}
}

// JobEnded records how a job of kind ended (id is empty for a dry run) and
// clears it from flight.
func (r *Recorder) JobEnded(kind, id string, paths []string, status string) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.inFlight != nil && r.inFlight.Kind == kind && r.inFlight.ID == id {
		r.inFlight = nil
	}
	r.last[kind] = Run{At: r.now(), Job: id, Paths: slices.Clone(paths), Status: status}
}

// Error records err as the last error, from source.
func (r *Recorder) Error(source string, err error) {
	if r == nil || err == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.lastErr = &Error{At: r.now(), Source: source, Message: err.Error()}
}

// StashContact records the outcome of a configuration read: err nil means
// stash answered. A failure is also recorded as the last error.
func (r *Recorder) StashContact(err error) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if err == nil {
		r.stash = Stash{Reachable: true, LastContact: r.now()}
		return
	}
	r.stash.Reachable = false
	r.stash.LastError = err.Error()
	r.lastErr = &Error{At: r.now(), Source: "stash", Message: err.Error()}
}

// Snapshot returns a copy of the recorded state.
func (r *Recorder) Snapshot() Snapshot {
	if r == nil {
		return Snapshot{QueuedPaths: []string{}, QueuedVerify: []string{}}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	s := Snapshot{Stash: r.stash, QueuedPaths: slices.Clone(r.queued), QueuedVerify: slices.Clone(r.verify)}
	if s.QueuedPaths == nil {
		s.QueuedPaths = []string{}
	}
	if s.QueuedVerify == nil {
		s.QueuedVerify = []string{}
	}
	if r.inFlight != nil {
		j := *r.inFlight
		s.InFlight = &j
	}
	run := func(kind string) *Run {
		if v, ok := r.last[kind]; ok {
			return &v
		}
		return nil
	}
	s.LastScan, s.LastIdentify, s.LastVerify, s.LastPurge = run(KindScan), run(KindIdentify), run(KindVerify), run(KindPurge)
	if r.lastErr != nil {
		e := *r.lastErr
		s.LastError = &e
	}
	return s
}
