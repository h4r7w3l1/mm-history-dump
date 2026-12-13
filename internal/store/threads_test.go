package store

import "testing"

func TestThreadRootsToSyncAndStamp(t *testing.T) {
	db := openTemp(t)
	defer db.Close()

	root := Message{ID: "r1", ChannelID: "ch1", ChannelName: "general", CreateAt: 10, UpdateAt: 10,
		RootID: "", ReplyCount: 2, LastReplyAt: 100}
	reply := Message{ID: "a1", ChannelID: "ch1", CreateAt: 20, RootID: "r1"}
	reply2 := Message{ID: "a2", ChannelID: "ch1", CreateAt: 30, RootID: "r1"}
	if err := db.UpsertMessages([]Message{root, reply, reply2}); err != nil {
		t.Fatal(err)
	}

	roots, err := db.ThreadRootsToSync()
	if err != nil {
		t.Fatal(err)
	}
	if len(roots) != 1 || roots[0].RootID != "r1" || roots[0].Expected != 2 || roots[0].LastReplyAt != 100 {
		t.Fatalf("roots = %+v", roots)
	}

	if err := db.MarkThreadSynced("r1", "ch1", 2, 100); err != nil {
		t.Fatal(err)
	}
	roots, err = db.ThreadRootsToSync()
	if err != nil {
		t.Fatal(err)
	}
	if len(roots) != 0 {
		t.Fatalf("stamped thread must be skipped, got %+v", roots)
	}

	// A new reply bumps the root's reply_count, so the thread is stale again.
	root.ReplyCount = 3
	root.LastReplyAt = 200
	if err := db.UpsertMessages([]Message{root}); err != nil {
		t.Fatal(err)
	}
	roots, err = db.ThreadRootsToSync()
	if err != nil {
		t.Fatal(err)
	}
	if len(roots) != 1 {
		t.Fatalf("stale thread not selected: %+v", roots)
	}
}
