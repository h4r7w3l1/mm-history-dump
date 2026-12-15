package main

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"regexp"
	"strings"
	"sync"
	"time"

	"mm-history-dump-go/internal/job"
)

const protocol = "mm-sync-worker/v1"

var identity = regexp.MustCompile("^[a-zA-Z0-9][a-zA-Z0-9_.:-]{0,127}$")
var reference = regexp.MustCompile("^cred_[a-f0-9]{48}$")

type startRequest struct {
	Connection string `json:"connection_id"`
	Mode       string `json:"mode"`
	Host       string `json:"host"`
	Ref        string `json:"credential_ref"`
}

// Only this projection goes over IPC or into durable job history. No upstream
// names, errors, bodies, URLs, credentials or credential references.
type status struct {
	ID         string         `json:"job_id"`
	State      string         `json:"state"`
	Stage      string         `json:"stage"`
	Connection string         `json:"connection_id"`
	Mode       string         `json:"mode"`
	Started    time.Time      `json:"started_at"`
	Finished   *time.Time     `json:"finished_at,omitempty"`
	Version    string         `json:"worker_version"`
	Complete   bool           `json:"fetch_complete"`
	Channels   int            `json:"channels_total"`
	Fetched    int            `json:"channels_fetched"`
	Posts      int            `json:"messages_fetched"`
	Threads    int            `json:"threads_fetched"`
	Coverage   map[string]int `json:"coverage,omitempty"`
	Code       string         `json:"error_code,omitempty"`
}

func (st *status) progress(t *job.Tracker) {
	j := t.Snapshot()
	st.Stage = string(j.Stage)
	st.Channels, st.Posts, st.Threads = j.Counters.Channels, j.Counters.Posts, j.Counters.Threads
	st.Fetched = 0
	st.Coverage = map[string]int{}
	for _, c := range j.Coverage {
		st.Coverage[c.Scope+"_"+c.Status]++
		if c.Scope == "channel" && c.Status == job.CoverageOK {
			st.Fetched++
		}
	}
}

type server struct {
	cfg     settings
	ctx     context.Context
	control *http.Client
	run     func(context.Context, startRequest, *job.Tracker) result
	mu      sync.Mutex
	wg      sync.WaitGroup
	cancel  context.CancelFunc
	tracker *job.Tracker
	history []status
}
type result struct {
	state, code string
	publish     func() error
}

func newServer(ctx context.Context, cfg settings) (*server, error) {
	s := &server{cfg: cfg, ctx: ctx, control: &http.Client{Timeout: 10 * time.Second, Transport: &http.Transport{}, CheckRedirect: noRedirect}}
	s.run = s.fetch
	b, err := os.ReadFile(cfg.path + ".worker.json")
	if errors.Is(err, os.ErrNotExist) {
		return s, nil
	}
	if err != nil {
		return nil, err
	}
	if err := json.Unmarshal(b, &s.history); err != nil {
		return nil, err
	}
	for i := range s.history {
		st := &s.history[i]
		if st.State == "running" || st.State == "queued" {
			now := time.Now().UTC()
			st.State, st.Stage, st.Code, st.Finished, st.Complete = "failed", "finalize", "interrupted", &now, false
		}
	}
	return s, s.persist()
}
func (s *server) persist() error { return writeJSON(s.cfg.path+".worker.json", s.history) }

func respond(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
func problem(w http.ResponseWriter, code int, reason string) {
	respond(w, code, map[string]string{"code": reason})
}
func (s *server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/healthz" && r.Method == http.MethodGet {
		respond(w, 200, map[string]string{"status": "ok"})
		return
	}
	if subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), []byte("Bearer "+s.cfg.token)) != 1 {
		problem(w, 401, "unauthorized")
		return
	}
	if r.Header.Get("X-Protocol-Version") != protocol {
		problem(w, 400, "protocol_mismatch")
		return
	}
	if r.URL.Path == "/v1/jobs" && r.Method == http.MethodPost {
		s.start(w, r)
		return
	}
	id, found := strings.CutPrefix(r.URL.Path, "/v1/jobs/")
	id, cancel := strings.CutSuffix(id, "/cancel")
	if !found || !identity.MatchString(id) || cancel && r.Method != http.MethodPost || !cancel && r.Method != http.MethodGet {
		problem(w, 404, "not_found")
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for i, st := range s.history {
		if st.ID != id {
			continue
		}
		active := i == len(s.history)-1 && s.cancel != nil
		if cancel {
			if !active {
				problem(w, 409, "nothing_to_cancel")
				return
			}
			s.cancel()
			respond(w, 202, map[string]string{"job_id": id})
			return
		}
		if active {
			st.progress(s.tracker)
		}
		respond(w, 200, st)
		return
	}
	problem(w, 404, "not_found")
}

func (s *server) start(w http.ResponseWriter, r *http.Request) {
	var req startRequest
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 8192))
	dec.DisallowUnknownFields()
	if dec.Decode(&req) != nil || dec.Decode(new(any)) != io.EOF || req.Connection != s.cfg.connection ||
		(req.Mode != "full" && req.Mode != "incremental") || !reference.MatchString(req.Ref) {
		problem(w, 400, "invalid_request")
		return
	}
	origin, err := s.cfg.policy.origin(req.Host)
	if err != nil {
		problem(w, 400, "invalid_host")
		return
	}
	req.Host = origin
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.cancel != nil {
		problem(w, 409, "sync_already_in_progress")
		return
	}
	if s.ctx.Err() != nil {
		problem(w, 503, "shutting_down")
		return
	}
	st := status{ID: job.NewID(), State: "running", Stage: "validate_credentials", Connection: req.Connection, Mode: req.Mode,
		Started: time.Now().UTC(), Version: version}
	previous := s.history
	s.history = append(s.history, st)
	if len(s.history) > 32 {
		s.history = s.history[1:]
	}
	if err := s.persist(); err != nil {
		s.history = previous
		problem(w, 503, "storage_unavailable")
		return
	}
	ctx, cancel := context.WithTimeout(s.ctx, s.cfg.timeout)
	t := job.NewMemoryTracker(st.ID)
	s.cancel, s.tracker = cancel, t
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		defer cancel()
		res := s.run(ctx, req, t)
		s.mu.Lock()
		defer s.mu.Unlock()
		now := time.Now().UTC()
		st.progress(t)
		st.State, st.Code, st.Stage, st.Finished = res.state, res.code, "finalize", &now
		// Publication and cancellation share the same commit point. Never replace
		// the active DB on partial coverage, shutdown, cancellation, or a timeout.
		switch {
		case ctx.Err() == context.DeadlineExceeded:
			st.State, st.Code = "failed", "timeout"
		case ctx.Err() != nil:
			st.State, st.Code = "cancelled", "cancelled"
		case st.State == "succeeded":
			if st.Channels == 0 || st.Fetched != st.Channels || t.CoverageHasProblem() {
				st.State, st.Code = "partial_success", "incomplete_coverage"
			} else if res.publish == nil || res.publish() != nil {
				st.State, st.Code = "failed", "publish_failed"
			} else {
				st.Complete = true
			}
		}
		s.history[len(s.history)-1] = st
		if s.persist() != nil {
			st.State, st.Code, st.Complete = "failed", "status_write_failed", false
			s.history[len(s.history)-1] = st
		}
		s.cancel, s.tracker = nil, nil
	}()
	respond(w, 202, st)
}
