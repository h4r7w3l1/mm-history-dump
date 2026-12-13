// Package config reads the INI configuration shared with the Python version.
//
// Keys live in the [DEFAULT] section and are case-insensitive, matching
// Python configparser behaviour. Unknown keys are preserved so a config file
// written by either implementation keeps working with the other one.
package config

import (
	"bufio"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

// Config holds the effective settings.
type Config struct {
	DataDir      string
	OutputDir    string
	ProgressDir  string
	SQLitePath   string
	ReplicaPaths string
	LastUpdate   string
	AutoUpdate   string
	APIURL       string
	APIToken     string

	// Page guards. A guard is a safety net, not a silent truncation: hitting
	// one marks the run partial and records page_cap_reached in coverage.
	MaxPagesPerChannel int
	MaxPagesPerThread  int

	path string
	// extra preserves unknown keys (and their order) for round-tripping.
	extra []kv
}

type kv struct {
	key   string
	value string
}

// Defaults mirrors MattermostParser.load_config in mattermost_parser.py.
func defaults(dataDir, outputDir string) []kv {
	if dataDir == "" {
		dataDir = "data"
	}
	if outputDir == "" {
		outputDir = "output"
	}
	return []kv{
		{"data_directory", dataDir},
		{"output_directory", outputDir},
		{"sqlite_path", filepath.Join(dataDir, "messages.db")},
		{"replica_paths", ""},
		{"last_update", ""},
		{"auto_update", "false"},
		{"api_url", ""},
		{"api_token", ""},
		{"max_pages_per_channel", "200"},
		{"max_pages_per_thread", "2000"},
	}
}

// Load reads path, creating it with defaults when missing.
// It also backfills progress_directory and sqlite_path when absent,
// mirroring the Python implementation.
func Load(path string) (*Config, error) {
	c := &Config{path: path}
	if _, err := os.Stat(path); os.IsNotExist(err) {
		c.apply(defaults("", ""))
		if err := c.save(); err != nil {
			return nil, err
		}
		return c, nil
	}
	parsed, order, err := parseFile(path)
	if err != nil {
		return nil, err
	}
	d := defaults("", "")
	merged := make([]kv, 0, len(d))
	seen := map[string]bool{}
	for _, e := range d {
		if v, ok := parsed[e.key]; ok {
			merged = append(merged, kv{e.key, v})
		} else {
			merged = append(merged, e)
		}
		seen[e.key] = true
	}
	for _, k := range order {
		if !seen[k] {
			merged = append(merged, kv{k, parsed[k]})
			seen[k] = true
		}
	}
	c.apply(merged)
	return c, nil
}

func (c *Config) apply(pairs []kv) {
	get := func(name string) string {
		for _, p := range pairs {
			if p.key == name {
				return p.value
			}
		}
		return ""
	}
	c.DataDir = get("data_directory")
	c.OutputDir = get("output_directory")
	c.ProgressDir = get("progress_directory")
	c.SQLitePath = get("sqlite_path")
	c.ReplicaPaths = get("replica_paths")
	c.LastUpdate = get("last_update")
	c.AutoUpdate = get("auto_update")
	c.APIURL = stripQuotes(get("api_url"))
	c.APIToken = stripQuotes(get("api_token"))
	c.MaxPagesPerChannel = positiveInt("max_pages_per_channel", get("max_pages_per_channel"), 200)
	c.MaxPagesPerThread = positiveInt("max_pages_per_thread", get("max_pages_per_thread"), 2000)
	if c.DataDir == "" {
		c.DataDir = "data"
	}
	if c.OutputDir == "" {
		c.OutputDir = "output"
	}
	if c.ProgressDir == "" {
		c.ProgressDir = filepath.Join(c.OutputDir, "progress")
	}
	if c.SQLitePath == "" {
		c.SQLitePath = filepath.Join(c.DataDir, "messages.db")
	}
	c.extra = pairs
}

func stripQuotes(s string) string {
	return strings.Trim(s, "'\"")
}

// positiveInt parses a page guard. A missing key falls back silently; a
// present but malformed or non-positive value warns on stderr so operators see
// that their setting was ignored. Zero is not a valid guard ("no limit" is not
// supported).
func positiveInt(key, s string, def int) int {
	s = strings.TrimSpace(stripQuotes(s))
	if s == "" {
		return def
	}
	v, err := strconv.Atoi(s)
	if err != nil || v <= 0 {
		fmt.Fprintf(os.Stderr, "config: %s=%q недействителен, используется %d (нужно целое > 0)\n", key, s, def)
		return def
	}
	return v
}

func (c *Config) save() error {
	if dir := filepath.Dir(c.path); dir != "" {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return err
		}
	}
	var b strings.Builder
	b.WriteString("[DEFAULT]\n")
	for _, p := range c.extra {
		fmt.Fprintf(&b, "%s = %s\n", p.key, p.value)
	}
	return os.WriteFile(c.path, []byte(b.String()), 0o644)
}

// parseFile parses a minimal INI file, returning the [DEFAULT] keys
// lower-cased (configparser lowercases keys by default) plus key order.
func parseFile(path string) (map[string]string, []string, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, nil, err
	}
	defer f.Close()
	out := map[string]string{}
	var order []string
	inDefault := false
	seenSection := false
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 64*1024), 1024*1024)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") || strings.HasPrefix(line, ";") {
			continue
		}
		if strings.HasPrefix(line, "[") && strings.HasSuffix(line, "]") {
			name := strings.ToLower(strings.TrimSpace(line[1 : len(line)-1]))
			seenSection = true
			inDefault = name == "default"
			continue
		}
		// Keys before any section header belong to DEFAULT in configparser.
		if !seenSection {
			inDefault = true
		}
		if !inDefault {
			continue
		}
		eq := strings.Index(line, "=")
		if eq < 0 {
			eq = strings.Index(line, ":")
			if eq < 0 {
				continue
			}
		}
		key := strings.ToLower(strings.TrimSpace(line[:eq]))
		val := strings.TrimSpace(line[eq+1:])
		if _, ok := out[key]; !ok {
			order = append(order, key)
		}
		out[key] = val
	}
	return out, order, sc.Err()
}
