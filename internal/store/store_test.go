package store

import (
	"database/sql"
	"encoding/json"
	"path/filepath"
	"testing"
)

func openTemp(t *testing.T) *DB {
	t.Helper()
	db, err := Open(filepath.Join(t.TempDir(), "messages.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}

func TestTablesCreated(t *testing.T) {
	db := openTemp(t)
	inner := db.inner
	rows, err := inner.Query("SELECT name FROM sqlite_master WHERE type='table'")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	got := map[string]bool{}
	for rows.Next() {
		var n string
		if err := rows.Scan(&n); err != nil {
			t.Fatal(err)
		}
		got[n] = true
	}
	for _, want := range []string{"messages", "checkpoints", "channels", "users", "teams", "channel_members", "threads"} {
		if !got[want] {
			t.Errorf("missing table %s", want)
		}
	}
}

func TestIndicesCreated(t *testing.T) {
	db := openTemp(t)
	inner := db.inner
	rows, err := inner.Query("SELECT name FROM sqlite_master WHERE type='index'")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	got := map[string]bool{}
	for rows.Next() {
		var n string
		if err := rows.Scan(&n); err != nil {
			t.Fatal(err)
		}
		got[n] = true
	}
	for _, want := range []string{
		"idx_messages_channel", "idx_messages_user", "idx_messages_root",
		"idx_channel_members_channel", "idx_channel_members_user",
		"idx_threads_channel", "idx_users_username",
	} {
		if !got[want] {
			t.Errorf("missing index %s", want)
		}
	}
}

func TestReopenIsIdempotent(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "messages.db")
	db, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	db.Close()
	db2, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	var count int
	if err := db2.inner.QueryRow("SELECT COUNT(*) FROM messages").Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 0 {
		t.Errorf("got %d messages, want 0", count)
	}
}

func TestUpsertMessages(t *testing.T) {
	db := openTemp(t)
	inner := db.inner

	mustUpsert := func(msgs []Message) {
		t.Helper()
		if err := db.UpsertMessages(msgs); err != nil {
			t.Fatal(err)
		}
	}
	get := func(id string) (msg string, updateAt int64) {
		t.Helper()
		if err := inner.QueryRow("SELECT message, update_at FROM messages WHERE id=?", id).Scan(&msg, &updateAt); err != nil {
			t.Fatal(err)
		}
		return msg, updateAt
	}

	t.Run("insert serializes nested columns", func(t *testing.T) {
		mustUpsert([]Message{{
			ID: "msg_001", CreateAt: 1000, UpdateAt: 1000,
			IsPinned: true, UserID: "user_1", Username: "alice",
			ChannelID: "chan_1", ChannelName: "general",
			Message: "Hello world", Hashtags: "#test",
			Props: `{"custom": "value"}`, FileIDs: `["file_1", "file_2"]`,
		}})
		var id, message, props, fileIDs string
		var pinned int
		err := inner.QueryRow("SELECT id, message, is_pinned, props, file_ids FROM messages WHERE id='msg_001'").
			Scan(&id, &message, &pinned, &props, &fileIDs)
		if err != nil {
			t.Fatal(err)
		}
		if id != "msg_001" || message != "Hello world" || pinned != 1 {
			t.Errorf("got %q %q %d", id, message, pinned)
		}
		var p map[string]string
		if err := json.Unmarshal([]byte(props), &p); err != nil || p["custom"] != "value" {
			t.Errorf("props = %q", props)
		}
		var f []string
		if err := json.Unmarshal([]byte(fileIDs), &f); err != nil || len(f) != 2 {
			t.Errorf("file_ids = %q", fileIDs)
		}
	})

	t.Run("update on newer update_at", func(t *testing.T) {
		mustUpsert([]Message{{ID: "msg_002", CreateAt: 1000, UpdateAt: 1000, Message: "Original message"}})
		mustUpsert([]Message{{ID: "msg_002", CreateAt: 1000, UpdateAt: 2000, Message: "Updated message"}})
		msg, ts := get("msg_002")
		if msg != "Updated message" || ts != 2000 {
			t.Errorf("got %q %d", msg, ts)
		}
	})

	t.Run("update on newer edit_at", func(t *testing.T) {
		mustUpsert([]Message{{ID: "msg_003", CreateAt: 1000, UpdateAt: 1000, Message: "Pre-edit text"}})
		mustUpsert([]Message{{ID: "msg_003", CreateAt: 1000, UpdateAt: 1000, EditAt: 1500, Message: "Edited text"}})
		var msg string
		var edit int64
		if err := inner.QueryRow("SELECT message, edit_at FROM messages WHERE id='msg_003'").Scan(&msg, &edit); err != nil {
			t.Fatal(err)
		}
		if msg != "Edited text" || edit != 1500 {
			t.Errorf("got %q %d", msg, edit)
		}
	})

	t.Run("update on newer delete_at", func(t *testing.T) {
		mustUpsert([]Message{{ID: "msg_004", CreateAt: 1000, UpdateAt: 1000, Message: "Will be deleted"}})
		mustUpsert([]Message{{ID: "msg_004", CreateAt: 1000, UpdateAt: 1000, DeleteAt: 5000, Message: "Deleted record"}})
		var del int64
		var msg string
		if err := inner.QueryRow("SELECT delete_at, message FROM messages WHERE id='msg_004'").Scan(&del, &msg); err != nil {
			t.Fatal(err)
		}
		if del != 5000 || msg != "Deleted record" {
			t.Errorf("got %d %q", del, msg)
		}
	})

	t.Run("stale update ignored", func(t *testing.T) {
		mustUpsert([]Message{{ID: "msg_005", CreateAt: 1000, UpdateAt: 3000, EditAt: 2500, Message: "Fresh state"}})
		mustUpsert([]Message{{ID: "msg_005", CreateAt: 1000, UpdateAt: 1500, EditAt: 1200, Message: "Stale state"}})
		msg, ts := get("msg_005")
		if msg != "Fresh state" || ts != 3000 {
			t.Errorf("got %q %d", msg, ts)
		}
	})

	t.Run("empty list does nothing", func(t *testing.T) {
		if err := db.UpsertMessages(nil); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("participants empty string becomes NULL", func(t *testing.T) {
		mustUpsert([]Message{{ID: "msg_006", CreateAt: 1, Message: "x"}})
		var p sql.NullString
		if err := inner.QueryRow("SELECT participants FROM messages WHERE id='msg_006'").Scan(&p); err != nil {
			t.Fatal(err)
		}
		if p.Valid {
			t.Errorf("participants = %q, want NULL", p.String)
		}
	})
}

func TestUpsertThreads(t *testing.T) {
	innerOf := func(t *testing.T) (*DB, *sql.DB) {
		t.Helper()
		db := openTemp(t)
		return db, db.inner
	}

	t.Run("flat and nested formats", func(t *testing.T) {
		db, inner := innerOf(t)
		if err := db.UpsertThreads([]Thread{{
			ID: "th_001", ChannelID: "chan_flat", PostID: "post_flat",
			ReplyCount: 3, LastReplyAt: 1000, Participants: `[{"id": "user_1"}]`,
			UnreadReplies: 1,
		}}); err != nil {
			t.Fatal(err)
		}
		var id, ch, post, parts string
		var rc, lra int64
		err := inner.QueryRow("SELECT id, channel_id, post_id, reply_count, last_reply_at, participants FROM threads WHERE id='th_001'").
			Scan(&id, &ch, &post, &rc, &lra, &parts)
		if err != nil {
			t.Fatal(err)
		}
		if id != "th_001" || ch != "chan_flat" || post != "post_flat" || rc != 3 || lra != 1000 {
			t.Errorf("got %q %q %q %d %d", id, ch, post, rc, lra)
		}
		var decoded []map[string]string
		if err := json.Unmarshal([]byte(parts), &decoded); err != nil || decoded[0]["id"] != "user_1" {
			t.Errorf("participants = %q", parts)
		}
	})

	t.Run("update on newer last_reply_at, stale ignored", func(t *testing.T) {
		db, inner := innerOf(t)
		must := func(rc, lra int64) {
			t.Helper()
			if err := db.UpsertThreads([]Thread{{ID: "th_upd", ChannelID: "c", PostID: "p", ReplyCount: rc, LastReplyAt: lra}}); err != nil {
				t.Fatal(err)
			}
		}
		must(1, 1000)
		must(4, 2000)
		must(2, 1000)
		var rc, lra int64
		if err := inner.QueryRow("SELECT reply_count, last_reply_at FROM threads WHERE id='th_upd'").Scan(&rc, &lra); err != nil {
			t.Fatal(err)
		}
		if rc != 4 || lra != 2000 {
			t.Errorf("got %d %d", rc, lra)
		}
	})

	t.Run("empty and missing id", func(t *testing.T) {
		db, inner := innerOf(t)
		if err := db.UpsertThreads(nil); err != nil {
			t.Fatal(err)
		}
		if err := db.UpsertThreads([]Thread{{ChannelID: "c"}}); err != nil {
			t.Fatal(err)
		}
		var count int
		if err := inner.QueryRow("SELECT COUNT(*) FROM threads").Scan(&count); err != nil {
			t.Fatal(err)
		}
		if count != 0 {
			t.Errorf("got %d threads", count)
		}
	})
}

func TestCheckpointRoundtrip(t *testing.T) {
	db := openTemp(t)
	ts, pid, err := db.GetCheckpoint("chan_x")
	if err != nil {
		t.Fatal(err)
	}
	if ts != 0 || pid != "" {
		t.Errorf("got %d %q", ts, pid)
	}
	if err := db.UpdateCheckpoint("chan_x", 12345, "post_9"); err != nil {
		t.Fatal(err)
	}
	ts, pid, err = db.GetCheckpoint("chan_x")
	if err != nil {
		t.Fatal(err)
	}
	if ts != 12345 || pid != "post_9" {
		t.Errorf("got %d %q", ts, pid)
	}
}

func TestMarkPostDeleted(t *testing.T) {
	db := openTemp(t)
	inner := db.inner
	if err := db.UpsertMessages([]Message{{ID: "m1", CreateAt: 100}}); err != nil {
		t.Fatal(err)
	}
	if err := db.MarkPostDeleted("m1", 777); err != nil {
		t.Fatal(err)
	}
	var del int64
	if err := inner.QueryRow("SELECT delete_at FROM messages WHERE id='m1'").Scan(&del); err != nil {
		t.Fatal(err)
	}
	if del != 777 {
		t.Errorf("got %d", del)
	}
}

func TestMissingThreadRoots(t *testing.T) {
	db := openTemp(t)
	msgs := []Message{
		{ID: "root_full", ChannelID: "c", ChannelName: "n", ReplyCount: 1},
		{ID: "r1", ChannelID: "c", RootID: "root_full"},
		{ID: "root_missing", ChannelID: "c", ChannelName: "n", ReplyCount: 2},
		{ID: "r2", ChannelID: "c", RootID: "root_missing"},
		{ID: "root_gone", ChannelID: "c", ChannelName: "n", ReplyCount: 3, DeleteAt: 5},
	}
	if err := db.UpsertMessages(msgs); err != nil {
		t.Fatal(err)
	}
	roots, err := db.MissingThreadRoots()
	if err != nil {
		t.Fatal(err)
	}
	if len(roots) != 1 || roots[0].RootID != "root_missing" {
		t.Errorf("got %+v", roots)
	}
	if roots[0].Expected != 2 || roots[0].Actual != 1 {
		t.Errorf("got %+v", roots[0])
	}
}
