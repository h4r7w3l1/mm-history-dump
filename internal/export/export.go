// Package export writes message records to JSON and TSV files.
//
// Output mirrors _save_messages_json/_save_messages_tsv in
// mattermost_parser.py: 2-space indented JSON with unescaped non-ASCII,
// TAB-separated values with \r\n line endings and minimal quoting.
package export

import (
	"bytes"
	"encoding/json"
	"log"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

// Record is one message record. Key order matches _post_to_record so JSON
// files stay diff-friendly with the Python output.
type Record struct {
	ID            string          `json:"id"`
	CreateAt      int64           `json:"create_at"`
	UpdateAt      int64           `json:"update_at"`
	EditAt        int64           `json:"edit_at"`
	DeleteAt      int64           `json:"delete_at"`
	IsPinned      bool            `json:"is_pinned"`
	UserID        string          `json:"user_id"`
	Username      string          `json:"username"`
	ChannelID     string          `json:"channel_id"`
	ChannelName   string          `json:"channel_name"`
	RootID        string          `json:"root_id"`
	OriginalID    string          `json:"original_id"`
	Message       string          `json:"message"`
	Type          string          `json:"type"`
	Props         json.RawMessage `json:"props"`
	Hashtags      string          `json:"hashtags"`
	FileIDs       json.RawMessage `json:"file_ids"`
	PendingPostID string          `json:"pending_post_id"`
	ReplyCount    int64           `json:"reply_count"`
	LastReplyAt   int64           `json:"last_reply_at"`
	Participants  json.RawMessage `json:"participants"`
	Metadata      json.RawMessage `json:"metadata"`
	Timestamp     *string         `json:"timestamp"`
	MessageID     string          `json:"message_id"`
}

// Freshness mirrors _record_freshness: max(update_at, edit_at, create_at).
func (r Record) Freshness() int64 {
	v := r.CreateAt
	if r.UpdateAt > v {
		v = r.UpdateAt
	}
	if r.EditAt > v {
		v = r.EditAt
	}
	return v
}

// Deduplicate collapses records by id keeping the freshest (later wins
// ties) and preserving first-seen order, mirroring _deduplicate.
// Records without id are dropped.
func Deduplicate(recs []Record) []Record {
	idx := make(map[string]int, len(recs))
	out := make([]Record, 0, len(recs))
	for _, r := range recs {
		if r.ID == "" {
			continue
		}
		if i, ok := idx[r.ID]; ok {
			if r.Freshness() >= out[i].Freshness() {
				out[i] = r
			}
			continue
		}
		idx[r.ID] = len(out)
		out = append(out, r)
	}
	return out
}

// FormatTS mirrors _ts: local-time ISO without timezone, fractional part
// only when nonzero (milliseconds render as .xxx000).
func FormatTS(ms int64) *string {
	if ms == 0 {
		return nil
	}
	t := time.UnixMilli(ms).Local()
	var s string
	if ms%1000 == 0 {
		s = t.Format("2006-01-02T15:04:05")
	} else {
		s = t.Format("2006-01-02T15:04:05.000000")
	}
	return &s
}

// compact marshals v without HTML escaping (ensure_ascii=False equivalent).
func compact(v any) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	return bytes.TrimSuffix(buf.Bytes(), []byte("\n")), nil
}

// pythonCompat rewrites Go-escaped sequences Python would emit literally
// (U+2028/U+2029 are always escaped by encoding/json) and optionally
// pretty-prints with 2-space indent. The scan is escape-aware so literal
// backslash sequences in string values are never touched.
func pythonCompat(src []byte, indent bool) []byte {
	var out bytes.Buffer
	depth := 0
	inStr := false
	i := 0
	writeIndent := func() {
		out.WriteByte('\n')
		for j := 0; j < depth; j++ {
			out.WriteString("  ")
		}
	}
	nextNonSpace := func(k int) byte {
		for k < len(src) {
			c := src[k]
			if c == ' ' || c == '\n' || c == '\r' || c == '\t' {
				k++
				continue
			}
			return c
		}
		return 0
	}
	for i < len(src) {
		c := src[i]
		if inStr {
			if c == '\\' && i+1 < len(src) {
				n := src[i+1]
				if n == 'u' && i+5 < len(src) {
					hex := strings.ToLower(string(src[i+2 : i+6]))
					switch hex {
					case "003c":
						out.WriteByte('<')
						i += 6
						continue
					case "003e":
						out.WriteByte('>')
						i += 6
						continue
					case "0026":
						out.WriteByte('&')
						i += 6
						continue
					case "2028":
						out.WriteString("\u2028")
						i += 6
						continue
					case "2029":
						out.WriteString("\u2029")
						i += 6
						continue
					}
				}
				out.WriteByte(c)
				out.WriteByte(n)
				i += 2
				continue
			}
			out.WriteByte(c)
			if c == '"' {
				inStr = false
			}
			i++
			continue
		}
		switch c {
		case '"':
			inStr = true
			out.WriteByte(c)
			i++
		case '{', '[':
			out.WriteByte(c)
			i++
			if !indent {
				continue
			}
			closing := byte('}')
			if c == '[' {
				closing = ']'
			}
			if nextNonSpace(i) == closing {
				out.WriteByte(closing)
				// skip whitespace between the pair
				for i < len(src) && (src[i] == ' ' || src[i] == '\n' || src[i] == '\r' || src[i] == '\t') {
					i++
				}
				i++ // skip closing
				continue
			}
			depth++
			writeIndent()
		case '}', ']':
			i++
			if !indent {
				out.WriteByte(c)
				continue
			}
			depth--
			writeIndent()
			out.WriteByte(c)
		case ',':
			out.WriteByte(c)
			i++
			if indent {
				writeIndent()
			}
		case ':':
			out.WriteByte(c)
			i++
			if indent {
				out.WriteByte(' ')
			}
		default:
			if indent && (c == ' ' || c == '\n' || c == '\r' || c == '\t') {
				i++
				continue
			}
			out.WriteByte(c)
			i++
		}
	}
	return out.Bytes()
}

// MarshalJSONCompat marshals v as compact JSON with Python-compatible escapes.
func MarshalJSONCompat(v any) ([]byte, error) {
	raw, err := compact(v)
	if err != nil {
		return nil, err
	}
	return pythonCompat(raw, false), nil
}

// SaveJSON writes records as 2-space indented JSON, mirroring json.dump
// with ensure_ascii=False and indent=2 (no trailing newline).
func SaveJSON(recs []Record, dir, filename string) (string, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", err
	}
	raw, err := compact(recs)
	if err != nil {
		return "", err
	}
	data := pythonCompat(raw, true)
	path := filepath.Join(dir, filename)
	if err := os.WriteFile(path, data, 0o644); err != nil {
		return "", err
	}
	log.Printf("Данные сохранены в %s (%d сообщений)", path, len(recs))
	return path, nil
}

// SaveRawJSON pretty-prints an already-encoded JSON array of raw messages
// (cache files such as channels.json/users.json/teams.json), preserving
// server key order and number literals.
func SaveRawJSON(rawItems []json.RawMessage, path string) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	var buf bytes.Buffer
	buf.WriteByte('[')
	for i, r := range rawItems {
		if i > 0 {
			buf.WriteByte(',')
		}
		b := bytes.TrimSpace(r)
		if len(b) == 0 {
			b = []byte("null")
		}
		buf.Write(b)
	}
	buf.WriteByte(']')
	if err := os.WriteFile(path, pythonCompat(buf.Bytes(), true), 0o644); err != nil {
		return err
	}
	return nil
}

// TSVFieldnames mirrors the fieldnames list in _save_messages_tsv.
var TSVFieldnames = []string{
	"id", "message_id", "channel_id", "channel_name", "user_id", "username",
	"create_at", "update_at", "edit_at", "delete_at", "timestamp", "is_pinned",
	"root_id", "original_id", "message", "type", "hashtags", "reply_count",
	"last_reply_at", "pending_post_id", "file_ids", "participants", "props", "metadata",
}

// tsvCell renders one cell the way Python's csv writer would: bools as
// True/False, nested JSON columns as compact JSON text (null for missing).
func tsvCell(r Record, name string) string {
	rawJSON := func(raw json.RawMessage) string {
		if len(raw) == 0 {
			return "null"
		}
		return string(pythonCompat(bytes.TrimSpace(raw), false))
	}
	switch name {
	case "id":
		return r.ID
	case "message_id":
		return r.MessageID
	case "channel_id":
		return r.ChannelID
	case "channel_name":
		return r.ChannelName
	case "user_id":
		return r.UserID
	case "username":
		return r.Username
	case "create_at":
		return strconv.FormatInt(r.CreateAt, 10)
	case "update_at":
		return strconv.FormatInt(r.UpdateAt, 10)
	case "edit_at":
		return strconv.FormatInt(r.EditAt, 10)
	case "delete_at":
		return strconv.FormatInt(r.DeleteAt, 10)
	case "timestamp":
		if r.Timestamp == nil {
			return ""
		}
		return *r.Timestamp
	case "is_pinned":
		if r.IsPinned {
			return "True"
		}
		return "False"
	case "root_id":
		return r.RootID
	case "original_id":
		return r.OriginalID
	case "message":
		return r.Message
	case "type":
		return r.Type
	case "hashtags":
		return r.Hashtags
	case "reply_count":
		return strconv.FormatInt(r.ReplyCount, 10)
	case "last_reply_at":
		return strconv.FormatInt(r.LastReplyAt, 10)
	case "pending_post_id":
		return r.PendingPostID
	case "file_ids":
		return rawJSON(r.FileIDs)
	case "participants":
		return rawJSON(r.Participants)
	case "props":
		return rawJSON(r.Props)
	case "metadata":
		return rawJSON(r.Metadata)
	}
	return ""
}

// quoteTSV applies Python csv QUOTE_MINIMAL rules for a TAB dialect.
func quoteTSV(s string) string {
	if strings.ContainsAny(s, "\t\"\r\n") {
		return `"` + strings.ReplaceAll(s, `"`, `""`) + `"`
	}
	return s
}

// SaveTSV writes records as TAB-separated values with a header row and
// \r\n line endings, mirroring _save_messages_tsv.
func SaveTSV(recs []Record, dir, filename string) (string, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", err
	}
	var b strings.Builder
	for i, h := range TSVFieldnames {
		if i > 0 {
			b.WriteByte('\t')
		}
		b.WriteString(h)
	}
	b.WriteString("\r\n")
	for _, r := range recs {
		for i, h := range TSVFieldnames {
			if i > 0 {
				b.WriteByte('\t')
			}
			b.WriteString(quoteTSV(tsvCell(r, h)))
		}
		b.WriteString("\r\n")
	}
	path := filepath.Join(dir, filename)
	if err := os.WriteFile(path, []byte(b.String()), 0o644); err != nil {
		return "", err
	}
	log.Printf("Данные сохранены в %s (%d сообщений)", path, len(recs))
	return path, nil
}
