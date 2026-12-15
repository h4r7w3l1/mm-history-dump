package sync

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"mm-history-dump-go/internal/export"
	"mm-history-dump-go/internal/mm"
)

func TestSlugify(t *testing.T) {
	cases := []struct{ in, fallback, want string }{
		{"General Discussion", "fallback", "general-discussion"},
		{"Room_101 Project Alpha!", "fallback", "room_101-project-alpha"},
		{"team_alpha-beta", "fallback", "team_alpha-beta"},
		{"---__my-channel__---", "fallback", "my-channel"},
		{"Разработка", "fallback-channel", "fallback-channel"},
		{"", "fallback", "fallback"},
		{"   ", "fallback", "fallback"},
		{"@#$%^&*()", "fallback", "fallback"},
	}
	for _, c := range cases {
		if got := Slugify(c.in, c.fallback); got != c.want {
			t.Errorf("Slugify(%q) = %q, want %q", c.in, got, c.want)
		}
	}
}

func TestPostToRecordDefaults(t *testing.T) {
	p := mm.Post{ID: "p1", CreateAt: 1700000000123, UserID: "u9", Message: "hi"}
	r := PostToRecord(p, "c1", "general", "bob")
	if r.MessageID != "p1" || r.ChannelID != "c1" || r.Username != "bob" {
		t.Errorf("got %+v", r)
	}
	if string(r.Props) != "{}" || string(r.FileIDs) != "[]" || string(r.Metadata) != "{}" {
		t.Errorf("defaults: %s %s %s", r.Props, r.FileIDs, r.Metadata)
	}
	if r.Participants != nil {
		t.Errorf("participants = %s, want nil", r.Participants)
	}
	if r.Timestamp == nil || len(*r.Timestamp) == 0 {
		t.Error("timestamp must be set")
	}
	zero := PostToRecord(mm.Post{ID: "p0"}, "c", "n", "u")
	if zero.Timestamp != nil {
		t.Errorf("zero create_at must give nil timestamp, got %q", *zero.Timestamp)
	}
}

func TestPostToRecordPassthrough(t *testing.T) {
	p := mm.Post{
		ID: "p1", Props: json.RawMessage(`{"a":1}`),
		FileIDs: json.RawMessage(`["f"]`), Participants: json.RawMessage(`"s1"`),
		Metadata: json.RawMessage(`{"m":true}`),
	}
	r := PostToRecord(p, "c", "n", "u")
	if string(r.Props) != `{"a":1}` || string(r.FileIDs) != `["f"]` ||
		string(r.Participants) != `"s1"` || string(r.Metadata) != `{"m":true}` {
		t.Errorf("got %+v", r)
	}
}

func TestConvertPosts(t *testing.T) {
	users := map[string]mm.UserInfo{"u1": {ID: "u1", Username: "alice"}}
	posts := []mm.Post{
		{ID: "a", UserID: "u1"},
		{ID: "", UserID: "u1"},
		{ID: "b", UserID: "ghost"},
	}
	out := ConvertPosts(posts, "c", "n", users)
	if len(out) != 2 {
		t.Fatalf("got %d records", len(out))
	}
	if out[0].Username != "alice" || out[1].Username != "unknown" {
		t.Errorf("got %+v", out)
	}
	if got := ConvertPosts([]mm.Post{{ID: "a", UserID: "u1"}}, "c", "n", nil); got[0].Username != "unknown" {
		t.Errorf("nil users map: %+v", got)
	}
}

func TestThreadToStore(t *testing.T) {
	flat := mm.ThreadInfo{ID: "t1", ChannelID: "c1", PostID: "p1"}
	id, ch, post, parts := ThreadToStore(flat)
	if id != "t1" || ch != "c1" || post != "p1" || parts != "[]" {
		t.Errorf("got %q %q %q %q", id, ch, post, parts)
	}
	nested := mm.ThreadInfo{ID: "t2", Post: &mm.ThreadPost{ID: "root1", ChannelID: "c2"}}
	id, ch, post, _ = ThreadToStore(nested)
	if id != "t2" || ch != "c2" || post != "root1" {
		t.Errorf("got %q %q %q", id, ch, post)
	}
	strParts := mm.ThreadInfo{ID: "t3", Participants: json.RawMessage(`"s1" \n "`)}
	_, _, _, parts = ThreadToStore(strParts)
	if parts != `"s1" \n "` {
		t.Errorf("string participants must pass through, got %q", parts)
	}
}

func TestPersistChannelLayout(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(dir)
	db := testDB(t, cfg)
	defer db.Close()
	s := New(cfg, db)

	ts := export.FormatTS(1700000000000)
	recs := []export.Record{
		{ID: "m1", CreateAt: 1700000000000, Message: "hello", ChannelID: "chan_1",
			ChannelName: "General Chat", UserID: "u1", Username: "alice",
			Timestamp: ts, MessageID: "m1",
			Props: json.RawMessage("{}"), FileIDs: json.RawMessage("[]"),
			Metadata: json.RawMessage("{}")},
	}
	// stale progress file must be removed by persist
	os.MkdirAll(cfg.ProgressDir, 0o755)
	stale := filepath.Join(cfg.ProgressDir, "chan_1_progress_page_0.json")
	if err := os.WriteFile(stale, []byte("[]"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := s.PersistChannel("chan_1", "General Chat", recs, true); err != nil {
		t.Fatal(err)
	}
	for _, f := range []string{
		filepath.Join(cfg.DataDir, "posts", "chan_1.json"),
		filepath.Join(cfg.OutputDir, "channel_general-chat.json"),
		filepath.Join(cfg.OutputDir, "channel_general-chat.tsv"),
	} {
		if _, err := os.Stat(f); err != nil {
			t.Errorf("missing %s: %v", f, err)
		}
	}
	if _, err := os.Stat(stale); !os.IsNotExist(err) {
		t.Error("progress file not removed")
	}
	tsGot, pid, err := db.GetCheckpoint("chan_1")
	if err != nil {
		t.Fatal(err)
	}
	if tsGot != 1700000000000 || pid != "m1" {
		t.Errorf("checkpoint = %d %q", tsGot, pid)
	}
}
