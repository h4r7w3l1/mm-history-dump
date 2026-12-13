package sync

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"mm-history-dump-go/internal/job"
	"mm-history-dump-go/internal/mm"
)

func fastClient(srv *httptest.Server) *mm.Client {
	return mm.NewClientWithOptions(srv.URL+"/api/v4/", "tok", mm.ClientOptions{
		Timeout: 2 * time.Second, MaxAttempts: 2,
		BaseDelay: time.Millisecond, MaxDelay: 5 * time.Millisecond,
	})
}

func post(id, root string, create int64, msg string, rc int64) map[string]any {
	return map[string]any{
		"id": id, "create_at": create, "update_at": create, "user_id": "u1",
		"channel_id": "ch1", "root_id": root, "message": msg, "type": "",
		"reply_count": rc,
	}
}

// baseMux serves teams/users/channels/me and the channel post pages supplied by
// postsFor(page, before).
func baseMux(t *testing.T, postsFor func(page int, before string) (map[string]any, []any), threadHits *int32) *httptest.Server {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc("/api/v4/users/me/teams", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, []any{map[string]any{"id": "t1", "display_name": "Team", "name": "team"}})
	})
	mux.HandleFunc("/api/v4/users/me/channels", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, []any{map[string]any{"id": "ch1", "display_name": "General", "name": "general", "type": "O", "team_id": "t1"}})
	})
	mux.HandleFunc("/api/v4/users/me", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, map[string]any{"id": "u1", "username": "alice"})
	})
	mux.HandleFunc("/api/v4/users", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("page") != "0" {
			writeJSON(w, []any{})
			return
		}
		writeJSON(w, []any{
			map[string]any{"id": "u1", "username": "alice"},
			map[string]any{"id": "u2", "username": "bob"},
		})
	})
	mux.HandleFunc("/api/v4/channels/ch1/members", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("page") != "0" {
			writeJSON(w, []any{})
			return
		}
		writeJSON(w, []any{map[string]any{"channel_id": "ch1", "user_id": "u1"}})
	})
	mux.HandleFunc("/api/v4/users/u1/teams/t1/threads", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, map[string]any{"threads": []any{}})
	})
	mux.HandleFunc("/api/v4/channels/ch1/posts", func(w http.ResponseWriter, r *http.Request) {
		page := 0
		if p := r.URL.Query().Get("page"); p != "" {
			page = 0
		} else if r.URL.Query().Get("before") != "" {
			page = 1
		}
		posts, order := postsFor(page, r.URL.Query().Get("before"))
		writeJSON(w, map[string]any{"posts": posts, "order": order})
	})
	if threadHits != nil {
		mux.HandleFunc("/api/v4/posts/root1/thread", func(w http.ResponseWriter, r *http.Request) {
			atomic.AddInt32(threadHits, 1)
			writeJSON(w, map[string]any{
				"posts": map[string]any{
					"root1":  post("root1", "", 1700000000000, "root", 2),
					"reply1": post("reply1", "root1", 1700000001000, "r1", 0),
					"reply2": post("reply2", "root1", 1700000002000, "r2", 0),
				},
				"order": []any{"root1", "reply1", "reply2"},
			})
		})
	}
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv
}

func twoPostPage() (map[string]any, []any) {
	return map[string]any{
		"root1":  post("root1", "", 1700000000000, "root", 2),
		"reply1": post("reply1", "root1", 1700000001000, "r1", 0),
	}, []any{"reply1", "root1"}
}

func emptyPage() (map[string]any, []any) { return map[string]any{}, []any{} }

func readStatus(t *testing.T, path string) job.Status {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var st job.Status
	if err := json.Unmarshal(raw, &st); err != nil {
		t.Fatal(err)
	}
	return st
}

func TestFetchAllStatusSuccess(t *testing.T) {
	hits := int32(0)
	srv := baseMux(t, func(page int, before string) (map[string]any, []any) {
		if page > 0 {
			return emptyPage()
		}
		return twoPostPage()
	}, &hits)
	cfg := testConfig(t.TempDir())
	db := testDB(t, cfg)
	defer db.Close()

	tracker := job.NewTracker(cfg.ProgressDir, job.NewID())
	st, err := NewWithClient(cfg, db, fastClient(srv)).WithTracker(tracker).
		FetchAll(context.Background(), Options{})
	if err != nil {
		t.Fatal(err)
	}
	if st == nil || st.State != job.StateSuccess {
		t.Fatalf("status = %+v, err %v", st, err)
	}
	if st.Counters.Teams != 1 || st.Counters.Users != 2 || st.Counters.Channels != 1 ||
		st.Counters.Posts != 2 || st.Counters.Threads != 1 {
		t.Fatalf("counters = %+v", st.Counters)
	}
	persisted := readStatus(t, tracker.Path())
	if persisted.State != job.StateSuccess || persisted.Stage != job.StageFinalize || persisted.FinishedAt == nil {
		t.Fatalf("persisted = %+v", persisted)
	}
	if persisted.StartedAt.IsZero() {
		t.Fatal("started_at missing")
	}
	var channelOK bool
	for _, c := range persisted.Coverage {
		if c.Scope == "channel" && c.Status == job.CoverageOK {
			channelOK = true
		}
	}
	if !channelOK {
		t.Fatalf("channel coverage missing: %+v", persisted.Coverage)
	}
	if strings.Contains(string(mustRead(t, tracker.Path())), "tok") {
		t.Fatal("status leaked the api token")
	}
}

func mustRead(t *testing.T, p string) []byte {
	t.Helper()
	b, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestFetchAllPartialOnChannelError(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/api/v4/users/me/teams", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, []any{map[string]any{"id": "t1", "name": "team"}})
	})
	mux.HandleFunc("/api/v4/users/me/channels", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, []any{map[string]any{"id": "ch1", "name": "general", "team_id": "t1"}})
	})
	mux.HandleFunc("/api/v4/users/me", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, map[string]any{"id": "u1"})
	})
	mux.HandleFunc("/api/v4/users", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, []any{})
	})
	mux.HandleFunc("/api/v4/channels/ch1/members", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, []any{})
	})
	mux.HandleFunc("/api/v4/channels/ch1/posts", func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "boom", http.StatusBadGateway)
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	cfg := testConfig(t.TempDir())
	db := testDB(t, cfg)
	defer db.Close()
	tracker := job.NewTracker(cfg.ProgressDir, job.NewID())
	st, err := NewWithClient(cfg, db, fastClient(srv)).WithTracker(tracker).
		FetchAll(context.Background(), Options{SkipThreads: true})
	if err != nil {
		t.Fatalf("partial run must not return an error: %v", err)
	}
	if st.State != job.StatePartial {
		t.Fatalf("state = %s, want partial", st.State)
	}
	var ok bool
	for _, c := range st.Coverage {
		if c.Scope == "channel" && c.Status == job.CoverageError && c.ErrorCode == string(mm.KindServer) {
			ok = true
		}
	}
	if !ok {
		t.Fatalf("channel error coverage missing: %+v", st.Coverage)
	}
}

func TestFetchAllPageCapIsPartial(t *testing.T) {
	srv := baseMux(t, func(page int, before string) (map[string]any, []any) {
		if page > 0 {
			return emptyPage()
		}
		return twoPostPage()
	}, nil)
	cfg := testConfig(t.TempDir())
	cfg.MaxPagesPerChannel = 1
	db := testDB(t, cfg)
	defer db.Close()
	tracker := job.NewTracker(cfg.ProgressDir, job.NewID())
	st, err := NewWithClient(cfg, db, fastClient(srv)).WithTracker(tracker).
		FetchAll(context.Background(), Options{SkipThreads: true})
	if err != nil {
		t.Fatal(err)
	}
	if st.State != job.StatePartial {
		t.Fatalf("state = %s, want partial", st.State)
	}
	var capped bool
	for _, c := range st.Coverage {
		if c.Status == job.CoveragePageCap {
			capped = true
		}
	}
	if !capped {
		t.Fatalf("page cap coverage missing: %+v", st.Coverage)
	}
}

func TestFetchAllAuthAbort(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/api/v4/users/me", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, map[string]any{"id": "u1"})
	})
	mux.HandleFunc("/api/v4/users/me/teams", func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	cfg := testConfig(t.TempDir())
	db := testDB(t, cfg)
	defer db.Close()
	tracker := job.NewTracker(cfg.ProgressDir, job.NewID())
	st, err := NewWithClient(cfg, db, fastClient(srv)).WithTracker(tracker).
		FetchAll(context.Background(), Options{})
	if err == nil {
		t.Fatal("expected auth error")
	}
	if st == nil || st.State != job.StateError || st.ErrorCode != string(mm.KindAuth) {
		t.Fatalf("status = %+v", st)
	}
}

func TestFetchAllCancelled(t *testing.T) {
	srv := baseMux(t, func(page int, before string) (map[string]any, []any) {
		return twoPostPage()
	}, nil)
	cfg := testConfig(t.TempDir())
	db := testDB(t, cfg)
	defer db.Close()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	tracker := job.NewTracker(cfg.ProgressDir, job.NewID())
	st, err := NewWithClient(cfg, db, fastClient(srv)).WithTracker(tracker).
		FetchAll(ctx, Options{})
	if err == nil || !mm.IsCancelled(err) {
		t.Fatalf("want cancelled error, got %v", err)
	}
	if st == nil || st.State != job.StateCancelled {
		t.Fatalf("status = %+v", st)
	}
}

func TestThreadBackfillStampedOnce(t *testing.T) {
	var hits int32
	srv := baseMux(t, func(page int, before string) (map[string]any, []any) {
		if page > 0 {
			return emptyPage()
		}
		return twoPostPage()
	}, &hits)
	cfg := testConfig(t.TempDir())
	db := testDB(t, cfg)
	defer db.Close()

	s := NewWithClient(cfg, db, fastClient(srv))
	if _, err := s.FetchAll(context.Background(), Options{}); err != nil {
		t.Fatal(err)
	}
	if atomic.LoadInt32(&hits) != 1 {
		t.Fatalf("thread fetched %d times on first run, want 1", hits)
	}
	if _, err := s.FetchAll(context.Background(), Options{}); err != nil {
		t.Fatal(err)
	}
	if atomic.LoadInt32(&hits) != 1 {
		t.Fatalf("thread refetched on second run: %d", hits)
	}
	var reply2 int
	if err := qdb(t, cfg.SQLitePath).QueryRow("SELECT COUNT(*) FROM messages WHERE id='reply2'").Scan(&reply2); err != nil {
		t.Fatal(err)
	}
	if reply2 != 1 {
		t.Fatalf("reply2 rows = %d", reply2)
	}
}

func TestIncrementalFetchesOnlyNewPosts(t *testing.T) {
	var withNewPost int32
	srv := baseMux(t, func(page int, before string) (map[string]any, []any) {
		if page > 0 {
			return emptyPage()
		}
		posts, order := twoPostPage()
		if atomic.LoadInt32(&withNewPost) == 1 {
			posts["reply3"] = post("reply3", "root1", 1700000003000, "r3", 0)
			order = []any{"reply3", "reply1", "root1"}
		}
		return posts, order
	}, nil)
	cfg := testConfig(t.TempDir())
	db := testDB(t, cfg)
	defer db.Close()

	s := NewWithClient(cfg, db, fastClient(srv))
	if _, err := s.FetchAll(context.Background(), Options{SkipThreads: true}); err != nil {
		t.Fatal(err)
	}
	atomic.StoreInt32(&withNewPost, 1)
	if _, err := s.FetchAll(context.Background(), Options{SkipThreads: true}); err != nil {
		t.Fatal(err)
	}
	var n int
	if err := qdb(t, cfg.SQLitePath).QueryRow("SELECT COUNT(*) FROM messages").Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != 3 {
		t.Fatalf("messages = %d, want 3", n)
	}
	cp, _, err := db.GetCheckpoint("ch1")
	if err != nil {
		t.Fatal(err)
	}
	if cp != 1700000003000 {
		t.Fatalf("checkpoint = %d, want newest post", cp)
	}
}

func TestFullRescanIgnoresCheckpoint(t *testing.T) {
	var postPages int32
	srv := baseMux(t, func(page int, before string) (map[string]any, []any) {
		if page > 0 {
			return emptyPage()
		}
		atomic.AddInt32(&postPages, 1)
		return twoPostPage()
	}, nil)
	cfg := testConfig(t.TempDir())
	db := testDB(t, cfg)
	defer db.Close()

	s := NewWithClient(cfg, db, fastClient(srv))
	if _, err := s.FetchAll(context.Background(), Options{SkipThreads: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.FetchAll(context.Background(), Options{SkipThreads: true, Full: true}); err != nil {
		t.Fatal(err)
	}
	// Incremental run stops at the first empty page; the full run must request
	// the same data again instead of short-circuiting on the checkpoint.
	if got := atomic.LoadInt32(&postPages); got != 2 {
		t.Fatalf("post page requests = %d, want 2", got)
	}
	if _, err := os.Stat(filepath.Join(cfg.OutputDir, "channel_general.json")); err != nil {
		t.Fatal(err)
	}
}
