// Package job carries the structured run status that the CLI writes to the
// progress directory. It is deliberately independent of the sync and API
// packages so the same DTO can back the worker control protocol later.
package job

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// State is the overall outcome of a run.
type State string

// Run states.
const (
	StateRunning   State = "running"
	StateSuccess   State = "success"
	StatePartial   State = "partial_success"
	StateError     State = "error"
	StateCancelled State = "cancelled"
)

// Stage is the pipeline phase a run is currently in.
type Stage string

// Pipeline stages, in execution order.
const (
	StageValidateCredentials Stage = "validate_credentials"
	StageDiscover            Stage = "discover"
	StageFetchChannels       Stage = "fetch_channels"
	StageFetchMessages       Stage = "fetch_messages"
	StageBackfillThreads     Stage = "backfill_threads"
	StageFinalize            Stage = "finalize"
)

// Coverage statuses.
const (
	CoverageOK      = "ok"
	CoverageError   = "error"
	CoveragePageCap = "page_cap_reached"
	CoverageDeleted = "deleted"
	CoverageSkipped = "skipped"
)

// Counters are the run totals.
type Counters struct {
	Teams    int `json:"teams"`
	Users    int `json:"users"`
	Channels int `json:"channels"`
	Posts    int `json:"posts"`
	Threads  int `json:"threads"`
}

// Coverage records the outcome for one team, channel or thread.
type Coverage struct {
	Scope     string `json:"scope"` // team, channel or thread
	ID        string `json:"id"`
	Name      string `json:"name,omitempty"`
	Status    string `json:"status"`
	ErrorCode string `json:"error_code,omitempty"`
	Error     string `json:"error,omitempty"`
	Posts     int    `json:"posts,omitempty"`
	Threads   int    `json:"threads,omitempty"`
}

// Status is the persisted run status. It never contains credentials.
type Status struct {
	JobID         string     `json:"job_id"`
	State         State      `json:"state"`
	Stage         Stage      `json:"stage"`
	Counters      Counters   `json:"counters"`
	Coverage      []Coverage `json:"coverage"`
	LastError     string     `json:"last_error,omitempty"`
	ErrorCode     string     `json:"error_code,omitempty"`
	StartedAt     time.Time  `json:"started_at"`
	FinishedAt    *time.Time `json:"finished_at,omitempty"`
	WorkerVersion string     `json:"worker_version,omitempty"`
}

// Tracker owns a Status and rewrites its JSON file at each stage change.
type Tracker struct {
	mu   sync.Mutex
	path string
	st   Status
}

// NewTracker builds a tracker whose file is <dir>/<jobID>.json.
func NewTracker(dir, jobID string) *Tracker {
	return &Tracker{
		path: filepath.Join(dir, jobID+".json"),
		st: Status{
			JobID:    jobID,
			State:    StateRunning,
			Stage:    StageValidateCredentials,
			Coverage: []Coverage{},
		},
	}
}

// NewMemoryTracker keeps detailed coverage and errors in memory. A worker
// projects a separate, bounded and sanitized status for its API and disk.
func NewMemoryTracker(jobID string) *Tracker {
	t := NewTracker("", jobID)
	t.path = ""
	return t
}

// Path is the status file location.
func (t *Tracker) Path() string { return t.path }

// Begin stamps the start time.
func (t *Tracker) Begin() {
	t.mu.Lock()
	t.st.StartedAt = time.Now().UTC()
	t.mu.Unlock()
}

// SetStage moves the run to the next stage and persists.
func (t *Tracker) SetStage(s Stage) error {
	t.mu.Lock()
	t.st.Stage = s
	t.mu.Unlock()
	return t.Flush()
}

// SetCounters replaces the counters snapshot.
func (t *Tracker) SetCounters(c Counters) error {
	t.mu.Lock()
	t.st.Counters = c
	t.mu.Unlock()
	return t.Flush()
}

// ApplyCounters mutates the counters without persisting, so callers can batch
// counter updates and flush at page/channel boundaries.
func (t *Tracker) ApplyCounters(f func(*Counters)) {
	t.mu.Lock()
	f(&t.st.Counters)
	t.mu.Unlock()
}

// AddPosts and AddThreads accumulate counters.
func (t *Tracker) AddPosts(n int) error {
	t.mu.Lock()
	t.st.Counters.Posts += n
	t.mu.Unlock()
	return t.Flush()
}

// AddThreads accumulates the thread counter.
func (t *Tracker) AddThreads(n int) error {
	t.mu.Lock()
	t.st.Counters.Threads += n
	t.mu.Unlock()
	return t.Flush()
}

// AddCoverage appends one coverage entry and persists.
func (t *Tracker) AddCoverage(c Coverage) error {
	if err := t.AppendCoverage(c); err != nil {
		return err
	}
	return t.Flush()
}

// AppendCoverage appends one coverage entry without persisting, for callers
// that batch many entries (thread backfill) and flush periodically.
func (t *Tracker) AppendCoverage(c Coverage) error {
	t.mu.Lock()
	t.st.Coverage = append(t.st.Coverage, c)
	t.mu.Unlock()
	return nil
}

// CoverageHasProblem reports whether any entry failed or hit a page cap.
func (t *Tracker) CoverageHasProblem() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, c := range t.st.Coverage {
		if c.Status == CoverageError || c.Status == CoveragePageCap {
			return true
		}
	}
	return false
}

// Snapshot returns a copy of the current status. Coverage is always a non-nil
// slice so early failures serialize as [] like normal runs.
func (t *Tracker) Snapshot() Status {
	t.mu.Lock()
	defer t.mu.Unlock()
	cp := t.st
	cp.Coverage = make([]Coverage, len(t.st.Coverage))
	copy(cp.Coverage, t.st.Coverage)
	return cp
}

// Finish records the final state and error, persists and returns the status.
func (t *Tracker) Finish(state State, err error) (*Status, error) {
	now := time.Now().UTC()
	t.mu.Lock()
	t.st.State = state
	t.st.Stage = StageFinalize
	t.st.FinishedAt = &now
	if err != nil {
		t.st.LastError = err.Error()
	}
	t.mu.Unlock()
	flushErr := t.Flush()
	st := t.Snapshot()
	return &st, flushErr
}

// FinishCode is Finish with an explicit stable error code and message.
func (t *Tracker) FinishCode(state State, code, msg string) (*Status, error) {
	now := time.Now().UTC()
	t.mu.Lock()
	t.st.State = state
	t.st.Stage = StageFinalize
	t.st.FinishedAt = &now
	t.st.ErrorCode = code
	if msg != "" {
		t.st.LastError = msg
	}
	t.mu.Unlock()
	flushErr := t.Flush()
	st := t.Snapshot()
	return &st, flushErr
}

// Flush writes the status file (temp file + rename on the same directory).
// The mutex is held across marshal/write/rename so concurrent updates cannot
// share or clobber the temporary file. On Windows os.Rename replaces the
// destination via MoveFileEx(REPLACE_EXISTING), which is atomic on NTFS for
// files on one volume.
func (t *Tracker) Flush() error {
	if t.path == "" {
		return nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	data, err := json.MarshalIndent(t.st, "", "  ")
	if err != nil {
		return err
	}
	path := t.path
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		os.Remove(tmp)
		return err
	}
	return nil
}

// NewID returns a job identifier safe for filenames and logs.
func NewID() string {
	var b [6]byte
	if _, err := rand.Read(b[:]); err != nil {
		return fmt.Sprintf("job-%d", time.Now().UnixNano())
	}
	return fmt.Sprintf("job-%d-%s", time.Now().Unix(), hex.EncodeToString(b[:]))
}
