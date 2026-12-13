package job

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestTrackerWritesAndFinishes(t *testing.T) {
	dir := t.TempDir()
	id := NewID()
	if !strings.HasPrefix(id, "job-") {
		t.Fatalf("bad job id %q", id)
	}
	tr := NewTracker(dir, id)
	tr.Begin()
	if err := tr.SetStage(StageDiscover); err != nil {
		t.Fatal(err)
	}
	if err := tr.SetCounters(Counters{Teams: 1, Channels: 2, Posts: 10}); err != nil {
		t.Fatal(err)
	}
	if err := tr.AddCoverage(Coverage{Scope: "channel", ID: "c1", Status: CoverageOK, Posts: 10}); err != nil {
		t.Fatal(err)
	}
	st, err := tr.FinishCode(StatePartial, "rate_limited", "cap hit")
	if err != nil {
		t.Fatal(err)
	}
	if st.State != StatePartial || st.Stage != StageFinalize || st.FinishedAt == nil {
		t.Fatalf("unexpected status: %+v", st)
	}
	if !tr.CoverageHasProblem() {
		// ok coverage + page cap absent: partial came from the explicit code.
		t.Log("coverage has no problems (expected for this fixture)")
	}

	raw, err := os.ReadFile(tr.Path())
	if err != nil {
		t.Fatal(err)
	}
	var got Status
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatal(err)
	}
	if got.JobID != id || got.Counters.Posts != 10 || len(got.Coverage) != 1 {
		t.Fatalf("persisted status mismatch: %+v", got)
	}
	if got.ErrorCode != "rate_limited" || got.LastError != "cap hit" {
		t.Fatalf("persisted error mismatch: code=%q err=%q", got.ErrorCode, got.LastError)
	}
	if got.StartedAt.IsZero() {
		t.Fatal("started_at not set")
	}
	if strings.Contains(string(raw), "MMAUTHTOKEN") {
		t.Fatal("status must not contain credentials")
	}
	if _, err := os.Stat(tr.Path() + ".tmp"); !os.IsNotExist(err) {
		t.Fatal("temp status file left behind")
	}
}

func TestCoverageHasProblem(t *testing.T) {
	dir := t.TempDir()
	ok := NewTracker(dir, NewID())
	ok.AddCoverage(Coverage{Scope: "channel", ID: "a", Status: CoverageOK})
	if ok.CoverageHasProblem() {
		t.Fatal("ok coverage must not be a problem")
	}

	capped := NewTracker(dir, NewID())
	capped.AddCoverage(Coverage{Scope: "channel", ID: "b", Status: CoveragePageCap})
	if !capped.CoverageHasProblem() {
		t.Fatal("page cap must be a problem")
	}

	failed := NewTracker(dir, NewID())
	failed.AddCoverage(Coverage{Scope: "thread", ID: "t", Status: CoverageError})
	if !failed.CoverageHasProblem() {
		t.Fatal("error coverage must be a problem")
	}
}

func TestNewIDUnique(t *testing.T) {
	seen := map[string]bool{}
	for i := 0; i < 100; i++ {
		id := NewID()
		if seen[id] {
			t.Fatalf("duplicate id %q", id)
		}
		seen[id] = true
		if filepath.Base(id) != id {
			t.Fatalf("id must be filename-safe: %q", id)
		}
	}
}
