package sync

import (
	"bytes"
	"encoding/json"
	"regexp"

	"mm-history-dump-go/internal/export"
	"mm-history-dump-go/internal/mm"
)

var slugRe = regexp.MustCompile(`[^a-z0-9_-]+`)

// Slugify mirrors _slugify: lowercase, non [a-z0-9_-] runs become one '-',
// result stripped of leading/trailing '-' and '_', fallback when empty.
func Slugify(name, fallback string) string {
	slug := slugRe.ReplaceAllString(string(bytes.ToLower([]byte(name))), "-")
	slug = trimCutset(slug)
	if slug == "" {
		return fallback
	}
	return slug
}

func trimCutset(s string) string {
	for len(s) > 0 && (s[0] == '-' || s[0] == '_') {
		s = s[1:]
	}
	for len(s) > 0 && (s[len(s)-1] == '-' || s[len(s)-1] == '_') {
		s = s[:len(s)-1]
	}
	return s
}

// rawOrDefault normalizes a polymorphic JSON column: missing or null
// becomes def, anything else passes through byte-identical.
func rawOrDefault(raw json.RawMessage, def string) json.RawMessage {
	t := bytes.TrimSpace(raw)
	if len(t) == 0 || string(t) == "null" {
		return json.RawMessage(def)
	}
	return json.RawMessage(t)
}

// rawOrNil normalizes the participants column: missing or null becomes
// SQL NULL (nil), anything else passes through.
func rawOrNil(raw json.RawMessage) json.RawMessage {
	t := bytes.TrimSpace(raw)
	if len(t) == 0 || string(t) == "null" {
		return nil
	}
	return json.RawMessage(t)
}

// PostToRecord mirrors _post_to_record.
func PostToRecord(p mm.Post, channelID, channelName, username string) export.Record {
	return export.Record{
		ID:            p.ID,
		CreateAt:      p.CreateAt,
		UpdateAt:      p.UpdateAt,
		EditAt:        p.EditAt,
		DeleteAt:      p.DeleteAt,
		IsPinned:      p.IsPinned,
		UserID:        p.UserID,
		Username:      username,
		ChannelID:     channelID,
		ChannelName:   channelName,
		RootID:        p.RootID,
		OriginalID:    p.OriginalID,
		Message:       p.Message,
		Type:          p.Type,
		Props:         rawOrDefault(p.Props, "{}"),
		Hashtags:      p.Hashtags,
		FileIDs:       rawOrDefault(p.FileIDs, "[]"),
		PendingPostID: p.PendingPostID,
		ReplyCount:    p.ReplyCount,
		LastReplyAt:   p.LastReplyAt,
		Participants:  rawOrNil(p.Participants),
		Metadata:      rawOrDefault(p.Metadata, "{}"),
		Timestamp:     export.FormatTS(p.CreateAt),
		MessageID:     p.ID,
	}
}

// ConvertPosts mirrors _convert_posts_to_records: posts without id are
// dropped, unknown users become 'unknown'.
func ConvertPosts(posts []mm.Post, channelID, channelName string, users map[string]mm.UserInfo) []export.Record {
	out := make([]export.Record, 0, len(posts))
	for _, p := range posts {
		if p.ID == "" {
			continue
		}
		username := "unknown"
		if len(users) > 0 {
			if u, ok := users[p.UserID]; ok {
				username = u.Username
			}
		}
		out = append(out, PostToRecord(p, channelID, channelName, username))
	}
	return out
}

// ThreadToStore resolves a threads-API object to its DB row identity,
// mirroring _upsert_threads: the row id is the thread id (rows without one
// are skipped by the caller), channel/post ids fall back to the nested post
// object, and participants keep the Python normalization (missing/null
// becomes '[]', strings pass through).
func ThreadToStore(t mm.ThreadInfo) (id, channelID, postID, participants string) {
	p := bytes.TrimSpace(t.Participants)
	switch {
	case len(p) == 0 || string(p) == "null":
		participants = "[]"
	default:
		participants = string(p)
	}
	return t.ID, t.ChannelIDOf(), t.PostIDOf(), participants
}
