package sync

import (
	"context"
	"database/sql"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"mm-history-dump-go/internal/config"
	"mm-history-dump-go/internal/store"

	_ "modernc.org/sqlite"
)

func qdb(t *testing.T, path string) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}

func testConfig(dir string) *config.Config {
	return &config.Config{
		DataDir:     filepath.Join(dir, "data"),
		OutputDir:   filepath.Join(dir, "output"),
		ProgressDir: filepath.Join(dir, "output", "progress"),
		SQLitePath:  filepath.Join(dir, "data", "messages.db"),
	}
}

func testDB(t *testing.T, cfg *config.Config) *store.DB {
	t.Helper()
	db, err := store.Open(cfg.SQLitePath)
	if err != nil {
		t.Fatal(err)
	}
	return db
}

// mockServer serves a fixed Mattermost dataset: one team, two users, one
// channel with a root post (reply_count=2) plus one reply; the second reply
// only exists on the thread endpoint, exercising missing-thread backfill.
func mockServer(t *testing.T) *httptest.Server {
	t.Helper()
	post := func(id, root string, create int64, msg string, rc int64) map[string]any {
		return map[string]any{
			"id": id, "create_at": create, "update_at": create, "user_id": "u1",
			"channel_id": "ch1", "root_id": root, "message": msg, "type": "",
			"reply_count": rc,
		}
	}
	root := post("root1", "", 1700000000000, "root post", 2)
	reply1 := post("reply1", "root1", 1700000001000, "reply one", 0)
	reply2 := post("reply2", "root1", 1700000002000, "reply two", 0)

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
		writeJSON(w, []any{map[string]any{"channel_id": "ch1", "user_id": "u1", "roles": "channel_user"}})
	})
	mux.HandleFunc("/api/v4/channels/ch1/posts", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("before") != "" {
			writeJSON(w, map[string]any{"posts": map[string]any{}, "order": []any{}})
			return
		}
		writeJSON(w, map[string]any{
			"posts": map[string]any{"root1": root, "reply1": reply1},
			"order": []any{"reply1", "root1"},
		})
	})
	mux.HandleFunc("/api/v4/posts/root1/thread", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, map[string]any{
			"posts":    map[string]any{"root1": root, "reply1": reply1, "reply2": reply2},
			"order":    []any{"root1", "reply1", "reply2"},
			"has_next": false,
		})
	})
	mux.HandleFunc("/api/v4/users/u1/teams/t1/threads", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, map[string]any{"threads": []any{}})
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(v)
}

func TestFetchAllEndToEnd(t *testing.T) {
	srv := mockServer(t)
	dir := t.TempDir()
	cfg := testConfig(dir)
	cfg.APIURL = srv.URL + "/api/v4/"
	cfg.APIToken = "MMAUTHTOKEN=tok123; MMCSRF=csrf456"
	db := testDB(t, cfg)
	defer db.Close()

	s := New(cfg, db)
	if _, err := s.FetchAll(context.Background(), Options{}); err != nil {
		t.Fatal(err)
	}

	// DB: root + both replies
	var count int
	if err := qdb(t, cfg.SQLitePath).QueryRow("SELECT COUNT(*) FROM messages").Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 3 {
		t.Errorf("got %d messages, want 3", count)
	}
	var msg string
	if err := qdb(t, cfg.SQLitePath).QueryRow("SELECT message FROM messages WHERE id='reply2'").Scan(&msg); err != nil {
		t.Fatalf("reply2 missing: %v", err)
	}
	if msg != "reply two" {
		t.Errorf("reply2 = %q", msg)
	}
	var uname string
	if err := qdb(t, cfg.SQLitePath).QueryRow("SELECT username FROM messages WHERE id='root1'").Scan(&uname); err != nil {
		t.Fatal(err)
	}
	if uname != "alice" {
		t.Errorf("username = %q", uname)
	}
	var users, members int
	if err := qdb(t, cfg.SQLitePath).QueryRow("SELECT COUNT(*) FROM users").Scan(&users); err != nil {
		t.Fatal(err)
	}
	if err := qdb(t, cfg.SQLitePath).QueryRow("SELECT COUNT(*) FROM channel_members").Scan(&members); err != nil {
		t.Fatal(err)
	}
	if users != 2 || members != 1 {
		t.Errorf("users=%d members=%d", users, members)
	}
	ts, pid, err := db.GetCheckpoint("ch1")
	if err != nil {
		t.Fatal(err)
	}
	// checkpoint and files reflect channel posts only (reply1 is freshest);
	// thread backfill touches the DB afterwards, mirroring Python.
	if ts != 1700000001000 || pid != "reply1" {
		t.Errorf("checkpoint = %d %q", ts, pid)
	}

	// Files
	out, err := os.ReadFile(filepath.Join(cfg.OutputDir, "channel_general.json"))
	if err != nil {
		t.Fatal(err)
	}
	var recs []map[string]any
	if err := json.Unmarshal(out, &recs); err != nil {
		t.Fatal(err)
	}
	if len(recs) != 2 {
		t.Fatalf("want 2 channel-post records in file, got %d", len(recs))
	}
	// key order of first record matches _post_to_record
	raw := string(out)
	idxID := strings.Index(raw, `"id"`)
	idxCreate := strings.Index(raw, `"create_at"`)
	idxMsgID := strings.Index(raw, `"message_id"`)
	if !(idxID < idxCreate && idxCreate < idxMsgID) {
		t.Error("record key order diverged from Python")
	}
	for _, f := range []string{
		filepath.Join(cfg.OutputDir, "channel_general.tsv"),
		filepath.Join(cfg.DataDir, "posts", "ch1.json"),
		filepath.Join(cfg.DataDir, "channels.json"),
		filepath.Join(cfg.DataDir, "users.json"),
		filepath.Join(cfg.DataDir, "teams.json"),
	} {
		if _, err := os.Stat(f); err != nil {
			t.Errorf("missing %s", f)
		}
	}
	// no progress leftovers
	left, _ := filepath.Glob(filepath.Join(cfg.ProgressDir, "*"))
	if len(left) != 0 {
		t.Errorf("progress leftovers: %v", left)
	}
}

func TestFetchAllSkipThreads(t *testing.T) {
	srv := mockServer(t)
	dir := t.TempDir()
	cfg := testConfig(dir)
	cfg.APIURL = srv.URL + "/api/v4/"
	cfg.APIToken = "tok"
	db := testDB(t, cfg)
	defer db.Close()

	if _, err := New(cfg, db).FetchAll(context.Background(), Options{SkipThreads: true}); err != nil {
		t.Fatal(err)
	}
	var count int
	if err := qdb(t, cfg.SQLitePath).QueryRow("SELECT COUNT(*) FROM messages").Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 2 {
		t.Errorf("got %d messages, want 2 (no backfill)", count)
	}
}

func TestCollectProgressRecords(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(dir)
	os.MkdirAll(cfg.ProgressDir, 0o755)
	bad := filepath.Join(cfg.ProgressDir, "ch9_final_page_0.json")
	good := filepath.Join(cfg.ProgressDir, "ch9_progress_page_1.json")
	os.WriteFile(bad, []byte(`[{"id": "a"}]`), 0o644)
	os.WriteFile(good, []byte(`not json`), 0o644)
	db := testDB(t, cfg)
	defer db.Close()
	got := New(cfg, db).CollectProgressRecords("ch9")
	if len(got) != 1 || got[0].ID != "a" {
		t.Errorf("got %+v", got)
	}
	if got := New(cfg, db).CollectProgressRecords("nope"); len(got) != 0 {
		t.Errorf("got %+v", got)
	}
}
