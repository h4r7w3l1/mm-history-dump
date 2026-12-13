package export

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func rec(id string, createAt, updateAt, editAt int64, payload string) Record {
	ts := FormatTS(createAt)
	return Record{
		ID: id, CreateAt: createAt, UpdateAt: updateAt, EditAt: editAt,
		Message: payload, Timestamp: ts, MessageID: id,
		Props: json.RawMessage("{}"), FileIDs: json.RawMessage("[]"),
		Metadata:  json.RawMessage("{}"),
		ChannelID: "c1", ChannelName: "general", UserID: "u1", Username: "alice",
	}
}

func TestDeduplicate(t *testing.T) {
	t.Run("keeps fresher update_at", func(t *testing.T) {
		in := []Record{rec("m1", 100, 150, 0, "old"), rec("m1", 100, 300, 0, "new")}
		out := Deduplicate(in)
		if len(out) != 1 || out[0].Message != "new" {
			t.Errorf("got %+v", out)
		}
	})
	t.Run("edit_at freshness wins", func(t *testing.T) {
		in := []Record{rec("m2", 100, 200, 100, "a"), rec("m2", 100, 150, 500, "b")}
		out := Deduplicate(in)
		if len(out) != 1 || out[0].Message != "b" {
			t.Errorf("got %+v", out)
		}
	})
	t.Run("distinct ids preserved, first-seen order", func(t *testing.T) {
		in := []Record{rec("a", 0, 100, 0, "1"), rec("b", 0, 200, 0, "2"), rec("a", 0, 150, 0, "3")}
		out := Deduplicate(in)
		if len(out) != 2 || out[0].ID != "a" || out[1].ID != "b" {
			t.Fatalf("got %+v", out)
		}
		if out[0].Message != "3" || out[1].Message != "2" {
			t.Errorf("got %+v", out)
		}
	})
	t.Run("missing id dropped", func(t *testing.T) {
		in := []Record{rec("", 0, 500, 0, "x"), rec("valid", 0, 100, 0, "y")}
		out := Deduplicate(in)
		if len(out) != 1 || out[0].ID != "valid" {
			t.Errorf("got %+v", out)
		}
	})
}

func TestFormatTS(t *testing.T) {
	if FormatTS(0) != nil {
		t.Error("zero ms must give nil")
	}
	ms := int64(1700000000000)
	got := FormatTS(ms)
	want := time.UnixMilli(ms).Local().Format("2006-01-02T15:04:05")
	if got == nil || *got != want {
		t.Errorf("got %v want %s", got, want)
	}
	msFrac := int64(1700000000123)
	gotFrac := FormatTS(msFrac)
	wantFrac := time.UnixMilli(msFrac).Local().Format("2006-01-02T15:04:05.000000")
	if gotFrac == nil || *gotFrac != wantFrac {
		t.Errorf("got %v want %s", gotFrac, wantFrac)
	}
}

func TestSaveJSONCompat(t *testing.T) {
	dir := t.TempDir()
	r := rec("m1", 1700000000000, 1700000000000, 0, "Привет <tag> & \"кавычки\"")
	r.Username = "Тест"
	r.Participants = nil // -> null
	path, err := SaveJSON([]Record{r}, dir, "out.json")
	if err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	s := string(data)
	// key order: id first, message_id last
	if !strings.HasPrefix(s, "[\n  {\n    \"id\": \"m1\"") {
		t.Errorf("unexpected prefix:\n%s", s[:120])
	}
	if !strings.Contains(s, "\"username\": \"Тест\"") {
		t.Error("non-ASCII must stay literal")
	}
	if !strings.Contains(s, "<tag> &") {
		t.Error("angle brackets must stay literal")
	}
	if !strings.Contains(s, "\"participants\": null") {
		t.Error("nil participants must be null")
	}
	if strings.HasSuffix(s, "\n") {
		t.Error("no trailing newline expected")
	}
	// 2-space indent on nested level
	if !strings.Contains(s, "\n    \"create_at\": 1700000000000,") {
		t.Error("4-space nested indent expected")
	}
	// roundtrip
	var back []Record
	if err := json.Unmarshal(data, &back); err != nil {
		t.Fatal(err)
	}
	if len(back) != 1 || back[0].Message != r.Message || back[0].Username != "Тест" {
		t.Errorf("roundtrip mismatch: %+v", back)
	}
}

func TestJSONLineSeparators(t *testing.T) {
	dir := t.TempDir()
	r := rec("m1", 1000, 1000, 0, "a\u2028b\u2029c")
	path, err := SaveJSON([]Record{r}, dir, "sep.json")
	if err != nil {
		t.Fatal(err)
	}
	data, _ := os.ReadFile(path)
	if strings.Contains(string(data), "\\u2028") || strings.Contains(string(data), "\\u2029") {
		t.Error("U+2028/U+2029 must be literal, not escaped")
	}
	var back []Record
	if err := json.Unmarshal(data, &back); err != nil {
		t.Fatal(err)
	}
	if back[0].Message != "a\u2028b\u2029c" {
		t.Errorf("got %q", back[0].Message)
	}
}

func TestSaveRawJSONKeepsOrderAndNumbers(t *testing.T) {
	dir := t.TempDir()
	raw := []json.RawMessage{
		json.RawMessage(`{"b": 2, "a": 1, "big": 9007199254740993}`),
		json.RawMessage(`{"nested": {"x": [1, 2]}}`),
	}
	path := filepath.Join(dir, "cache.json")
	if err := SaveRawJSON(raw, path); err != nil {
		t.Fatal(err)
	}
	data, _ := os.ReadFile(path)
	s := string(data)
	if !strings.Contains(s, `"b": 2`) || strings.Index(s, `"b"`) > strings.Index(s, `"a"`) {
		t.Errorf("key order not preserved:\n%s", s)
	}
	if !strings.Contains(s, "9007199254740993") {
		t.Error("large number literal must survive")
	}
}

func TestSaveTSV(t *testing.T) {
	dir := t.TempDir()
	r := rec("m1", 1000, 2000, 0, "line1\nline2\t\"quoted\"")
	r.IsPinned = true
	r.ReplyCount = 2
	r.FileIDs = json.RawMessage(`["f1"]`)
	r.Participants = nil
	r.Props = nil
	r.Metadata = nil
	path, err := SaveTSV([]Record{r}, dir, "out.tsv")
	if err != nil {
		t.Fatal(err)
	}
	data, _ := os.ReadFile(path)
	s := string(data)
	if !strings.HasPrefix(s, strings.Join(TSVFieldnames, "\t")+"\r\n") {
		t.Fatalf("header mismatch: %q", s[:200])
	}
	row := strings.TrimPrefix(s, strings.Join(TSVFieldnames, "\t")+"\r\n")
	if !strings.HasSuffix(row, "\r\n") {
		t.Fatalf("row must end with CRLF: %q", row)
	}
	// message cell quoted, inner quotes doubled, tab/newline preserved
	if !strings.Contains(row, "\"line1\nline2\t\"\"quoted\"\"\"") {
		t.Errorf("quoting mismatch: %q", row)
	}
	if !strings.Contains(row, "\tTrue\t") {
		t.Errorf("bool must be True: %q", row)
	}
	// no bare \n outside \r\n, except inside the quoted message cell:
	// strip the quoted cell first, then check
	stripped := strings.ReplaceAll(s, "\"line1\nline2\t\"\"quoted\"\"\"", "CELL")
	if strings.Contains(strings.ReplaceAll(stripped, "\r\n", ""), "\n") {
		t.Error("bare LF found outside quoted cell, want CRLF line endings")
	}
}
