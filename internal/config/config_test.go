package config

import (
	"os"
	"path/filepath"
	"testing"
)

func TestLoadExisting(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "config.ini")
	content := "[DEFAULT]\n" +
		"data_directory = " + filepath.Join(dir, "data") + "\n" +
		"output_directory = " + filepath.Join(dir, "output") + "\n" +
		"sqlite_path = " + filepath.Join(dir, "data", "m.db") + "\n" +
		"api_url = 'https://example.local/api/v4/'\n" +
		"api_token = \"MMAUTHTOKEN=abc; MMCSRF=def\"\n" +
		"custom_key = kept\n"
	if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	cfg, err := Load(p)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.APIURL != "https://example.local/api/v4/" {
		t.Errorf("api_url = %q", cfg.APIURL)
	}
	if cfg.APIToken != "MMAUTHTOKEN=abc; MMCSRF=def" {
		t.Errorf("api_token = %q", cfg.APIToken)
	}
	if cfg.SQLitePath != filepath.Join(dir, "data", "m.db") {
		t.Errorf("sqlite_path = %q", cfg.SQLitePath)
	}
	// progress backfilled from output dir
	if cfg.ProgressDir != filepath.Join(dir, "output", "progress") {
		t.Errorf("progress = %q", cfg.ProgressDir)
	}
}

func TestLoadMissingCreatesDefaults(t *testing.T) {
	p := filepath.Join(t.TempDir(), "config.ini")
	cfg, err := Load(p)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.DataDir != "data" || cfg.OutputDir != "output" {
		t.Errorf("defaults: %+v", cfg)
	}
	if _, err := os.Stat(p); err != nil {
		t.Errorf("config file not created: %v", err)
	}
	// second load reads the written file
	cfg2, err := Load(p)
	if err != nil {
		t.Fatal(err)
	}
	if cfg2.DataDir != cfg.DataDir || cfg2.APIURL != cfg.APIURL {
		t.Errorf("roundtrip mismatch: %+v vs %+v", cfg, cfg2)
	}
}

func TestKeysCaseInsensitive(t *testing.T) {
	p := filepath.Join(t.TempDir(), "config.ini")
	content := "[DEFAULT]\nAPI_URL = https://x.local/\nApi_Token = tok\n"
	if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	cfg, err := Load(p)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.APIURL != "https://x.local/" || cfg.APIToken != "tok" {
		t.Errorf("got %q %q", cfg.APIURL, cfg.APIToken)
	}
}

func TestPageGuards(t *testing.T) {
	p := filepath.Join(t.TempDir(), "config.ini")
	cfg, err := Load(p)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.MaxPagesPerChannel != 200 || cfg.MaxPagesPerThread != 2000 {
		t.Fatalf("default guards = %d/%d", cfg.MaxPagesPerChannel, cfg.MaxPagesPerThread)
	}

	content := "[DEFAULT]\nmax_pages_per_channel = 5\nmax_pages_per_thread = 'abc'\n"
	if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	cfg, err = Load(p)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.MaxPagesPerChannel != 5 {
		t.Errorf("max_pages_per_channel = %d", cfg.MaxPagesPerChannel)
	}
	if cfg.MaxPagesPerThread != 2000 {
		t.Errorf("malformed guard must fall back to default, got %d", cfg.MaxPagesPerThread)
	}
}
