package main

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"

	"mm-history-dump-go/internal/config"
	"mm-history-dump-go/internal/job"
	"mm-history-dump-go/internal/mm"
	"mm-history-dump-go/internal/store"
	mmsync "mm-history-dump-go/internal/sync"
)

func writeJSON(path string, v any) error {
	f, err := os.CreateTemp(filepath.Dir(path), ".status-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if err = json.NewEncoder(f).Encode(v); err == nil {
		err = f.Sync()
	}
	closeErr := f.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	return os.Rename(f.Name(), path)
}

// The mount is dedicated to this worker; no concurrent or legacy writers.
// Only the unpublished candidate can use WAL. Never delete an active DB's
// sidecars, and never rename another database on top of them.
func cleanTarget(path string) error {
	for _, suffix := range []string{"-wal", "-shm", "-journal"} {
		if _, err := os.Lstat(path + suffix); !errors.Is(err, os.ErrNotExist) {
			return errors.New("active replica has sidecars")
		}
	}
	return nil
}

// A source binding is not proof that a pre-existing replica belongs to
// this tenant. Allow incremental seeding only from bytes published by us.
func fingerprint(ctx context.Context, path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	for {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		_, err := io.CopyN(h, f, 1<<20)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return "", err
		}
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func candidate(ctx context.Context, path, origin, connection string) (string, error) {
	if err := cleanTarget(path); err != nil {
		return "", err
	}
	dir := path + ".worker"
	if err := os.MkdirAll(dir, 0700); err != nil {
		return "", err
	}
	// The same persistent DB cannot silently switch tenants or servers.
	binding := struct{ Origin, Connection string }{origin, connection}
	infoPath := filepath.Join(dir, "source.json")
	next := filepath.Join(dir, "candidate.db")
	marker := filepath.Join(dir, "published.json")
	raw, err := os.ReadFile(infoPath)
	if errors.Is(err, os.ErrNotExist) {
		for _, managed := range []string{next, marker} {
			if _, err := os.Lstat(managed); !errors.Is(err, os.ErrNotExist) {
				return "", errors.New("orphaned worker state")
			}
		}
		if err := writeJSON(infoPath, binding); err != nil {
			return "", err
		}
	} else {
		var saved struct{ Origin, Connection string }
		if err != nil || json.Unmarshal(raw, &saved) != nil || saved != binding {
			return "", errors.New("source changed")
		}
	}
	if _, err := os.Stat(next); err == nil {
		return next, nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return "", err
	}
	if _, err := os.Stat(path); errors.Is(err, os.ErrNotExist) {
		return next, nil
	} else if err != nil {
		return "", err
	}
	raw, err = os.ReadFile(marker)
	if errors.Is(err, os.ErrNotExist) {
		return next, nil
	}
	var digest string
	if err != nil || json.Unmarshal(raw, &digest) != nil {
		return "", errors.New("invalid ownership marker")
	}
	actual, err := fingerprint(ctx, path)
	if err != nil || actual != digest {
		return "", errors.New("replica changed outside worker")
	}
	// An interrupted initial copy cannot become a resumable checkpoint.
	temp := filepath.Join(dir, "seed.db")
	if err := os.Remove(temp); err != nil && !errors.Is(err, os.ErrNotExist) {
		return "", err
	}
	source := url.URL{Scheme: "file", Path: path, RawQuery: "mode=ro&immutable=1"}
	db, err := sql.Open("sqlite", source.String())
	if err != nil {
		return "", err
	}
	defer db.Close()
	if _, err = db.ExecContext(ctx, "VACUUM INTO ?", temp); err != nil {
		return "", err
	}
	if err = os.Rename(temp, next); err != nil {
		return "", err
	}
	return next, nil
}

func seal(ctx context.Context, next string) error {
	db, err := sql.Open("sqlite", next)
	if err != nil {
		return err
	}
	var mode string
	err = db.QueryRowContext(ctx, "PRAGMA journal_mode=DELETE").Scan(&mode)
	closeErr := db.Close()
	if err != nil || mode != "delete" || closeErr != nil {
		return errors.New("cannot seal candidate")
	}
	if err := cleanTarget(next); err != nil {
		return err
	}
	return os.Chmod(next, 0640)
}

func (s *server) fetch(ctx context.Context, req startRequest, t *job.Tracker) result {
	cookie, err := s.redeem(ctx, req)
	if err != nil {
		return result{state: "failed", code: "credential_redeem_failed"}
	}
	cl := s.cfg.policy.apiClient()
	defer cl.CloseIdleConnections()
	return s.syncReplica(ctx, req, t, cookie, cl)
}

func (s *server) syncReplica(ctx context.Context, req startRequest, t *job.Tracker, cookie string, cl *http.Client) result {
	storageFailure := result{state: "failed", code: "storage_error"}
	next, err := candidate(ctx, s.cfg.path, req.Host, req.Connection)
	if err != nil {
		return storageFailure
	}
	db, err := store.Open(next)
	if err != nil {
		return storageFailure
	}
	api := mm.NewClientWithHTTP(req.Host+"/api/v4/", cookie, cl)
	syncer := mmsync.NewWithClient(&config.Config{SQLitePath: next}, db, api).SQLiteOnly().WithTracker(t)
	st, err := syncer.FetchAll(ctx, mmsync.Options{Full: req.Mode == "full"})
	if db.Close() != nil {
		return storageFailure
	}
	if err != nil {
		return result{state: "failed", code: mm.CodeOf(err)}
	}
	if st == nil || st.State != job.StateSuccess {
		return result{state: "partial_success", code: "incomplete_coverage"}
	}
	if seal(ctx, next) != nil {
		return storageFailure
	}
	digest, err := fingerprint(ctx, next)
	if err != nil {
		return storageFailure
	}
	return result{state: "succeeded", publish: func() error {
		if err := cleanTarget(s.cfg.path); err != nil {
			return err
		}
		// Marker first: a crash here leaves both the old public DB and a
		// resumable private candidate, never an unbound legacy seed.
		if err := writeJSON(filepath.Join(filepath.Dir(next), "published.json"), digest); err != nil {
			return err
		}
		return os.Rename(next, s.cfg.path)
	}}
}
