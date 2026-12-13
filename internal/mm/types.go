// Package mm holds the Mattermost API types and HTTP client.
// Field mappings mirror the dict access in mattermost_parser.py.
package mm

import "encoding/json"

// Post is a Mattermost post. Polymorphic columns stay raw so bytes pass
// through unchanged; the sync layer applies the Python defaults
// (props '{}', file_ids '[]', participants NULL, metadata '{}').
type Post struct {
	ID            string          `json:"id"`
	CreateAt      int64           `json:"create_at"`
	UpdateAt      int64           `json:"update_at"`
	EditAt        int64           `json:"edit_at"`
	DeleteAt      int64           `json:"delete_at"`
	IsPinned      bool            `json:"is_pinned"`
	UserID        string          `json:"user_id"`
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
}

// ChannelInfo is a Mattermost channel object.
type ChannelInfo struct {
	ID                string `json:"id"`
	CreateAt          int64  `json:"create_at"`
	UpdateAt          int64  `json:"update_at"`
	DeleteAt          int64  `json:"delete_at"`
	TeamID            string `json:"team_id"`
	Type              string `json:"type"`
	DisplayName       string `json:"display_name"`
	Name              string `json:"name"`
	Header            string `json:"header"`
	Purpose           string `json:"purpose"`
	LastPostAt        int64  `json:"last_post_at"`
	TotalMsgCount     int64  `json:"total_msg_count"`
	TotalMsgCountRoot int64  `json:"total_msg_count_root"`
	CreatorID         string `json:"creator_id"`
}

// UserInfo is a Mattermost user object.
type UserInfo struct {
	ID                string          `json:"id"`
	CreateAt          int64           `json:"create_at"`
	UpdateAt          int64           `json:"update_at"`
	DeleteAt          int64           `json:"delete_at"`
	Username          string          `json:"username"`
	Email             string          `json:"email"`
	Nickname          string          `json:"nickname"`
	FirstName         string          `json:"first_name"`
	LastName          string          `json:"last_name"`
	Position          string          `json:"position"`
	Roles             string          `json:"roles"`
	Locale            string          `json:"locale"`
	Timezone          json.RawMessage `json:"timezone"`
	AuthService       string          `json:"auth_service"`
	IsBot             bool            `json:"is_bot"`
	IsGuest           bool            `json:"is_guest"`
	LastPictureUpdate int64           `json:"last_picture_update"`
}

// TeamInfo is a Mattermost team object.
type TeamInfo struct {
	ID             string `json:"id"`
	CreateAt       int64  `json:"create_at"`
	UpdateAt       int64  `json:"update_at"`
	DeleteAt       int64  `json:"delete_at"`
	DisplayName    string `json:"display_name"`
	Name           string `json:"name"`
	Description    string `json:"description"`
	Email          string `json:"email"`
	Type           string `json:"type"`
	CompanyName    string `json:"company_name"`
	AllowedDomains string `json:"allowed_domains"`
	InviteID       string `json:"invite_id"`
	SchemeID       string `json:"scheme_id"`
}

// MemberInfo is a channel membership object.
type MemberInfo struct {
	ChannelID          string `json:"channel_id"`
	UserID             string `json:"user_id"`
	Roles              string `json:"roles"`
	LastViewedAt       int64  `json:"last_viewed_at"`
	MsgCount           int64  `json:"msg_count"`
	MentionCount       int64  `json:"mention_count"`
	MentionCountRoot   int64  `json:"mention_count_root"`
	UrgentMentionCount int64  `json:"urgent_mention_count"`
	MsgCountRoot       int64  `json:"msg_count_root"`
	LastUpdateAt       int64  `json:"last_update_at"`
	SchemeGuest        bool   `json:"scheme_guest"`
	SchemeUser         bool   `json:"scheme_user"`
	SchemeAdmin        bool   `json:"scheme_admin"`
}

// ThreadPost is the nested post object inside a thread response.
type ThreadPost struct {
	ID        string `json:"id"`
	ChannelID string `json:"channel_id"`
}

// ThreadInfo is a thread object from the threads API.
type ThreadInfo struct {
	ID             string          `json:"id"`
	ChannelID      string          `json:"channel_id"`
	PostID         string          `json:"post_id"`
	Post           *ThreadPost     `json:"post"`
	ReplyCount     int64           `json:"reply_count"`
	LastReplyAt    int64           `json:"last_reply_at"`
	Participants   json.RawMessage `json:"participants"`
	UnreadReplies  int64           `json:"unread_replies"`
	UnreadMentions int64           `json:"unread_mentions"`
}

// ChannelIDOf resolves the thread channel: top-level channel_id first,
// then the nested post object. Mirrors _upsert_threads.
func (t ThreadInfo) ChannelIDOf() string {
	if t.ChannelID != "" {
		return t.ChannelID
	}
	if t.Post != nil {
		return t.Post.ChannelID
	}
	return ""
}

// PostIDOf resolves the thread post id with the same fallback chain.
func (t ThreadInfo) PostIDOf() string {
	if t.PostID != "" {
		return t.PostID
	}
	if t.Post != nil && t.Post.ID != "" {
		return t.Post.ID
	}
	return t.ID
}

// ChannelPosts is a channels/{id}/posts response.
type ChannelPosts struct {
	Posts map[string]Post `json:"posts"`
	Order []string        `json:"order"`
}

// ThreadResponse is a posts/{root}/thread response.
type ThreadResponse struct {
	Posts   map[string]Post `json:"posts"`
	Order   []string        `json:"order"`
	HasNext bool            `json:"has_next"`
}

// ThreadsResponse is a users/{uid}/teams/{tid}/threads response.
type ThreadsResponse struct {
	Threads []ThreadInfo `json:"threads"`
}
