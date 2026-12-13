package store

// Channel is a row of the channels table.
type Channel struct {
	ID                string
	CreateAt          int64
	UpdateAt          int64
	DeleteAt          int64
	TeamID            string
	Type              string
	DisplayName       string
	Name              string
	Header            string
	Purpose           string
	LastPostAt        int64
	TotalMsgCount     int64
	TotalMsgCountRoot int64
	CreatorID         string
}

// Message is a row of the messages table. JSON-heavy columns (Props,
// FileIDs, Participants, Metadata) hold compact JSON text, or "" for SQL
// NULL. Defaults match _post_to_record/_upsert_messages: props '{}',
// file_ids '[]', metadata '{}', participants NULL.
type Message struct {
	ID            string
	CreateAt      int64
	UpdateAt      int64
	EditAt        int64
	DeleteAt      int64
	IsPinned      bool
	UserID        string
	Username      string
	ChannelID     string
	ChannelName   string
	RootID        string
	OriginalID    string
	Message       string
	Type          string
	Props         string
	Hashtags      string
	FileIDs       string
	PendingPostID string
	ReplyCount    int64
	LastReplyAt   int64
	// Participants is "" for SQL NULL.
	Participants string
	Metadata     string
}

// Freshness mirrors _record_freshness: max(update_at, edit_at, create_at).
func (m Message) Freshness() int64 {
	v := m.CreateAt
	if m.UpdateAt > v {
		v = m.UpdateAt
	}
	if m.EditAt > v {
		v = m.EditAt
	}
	return v
}

// User is a row of the users table.
type User struct {
	ID                string
	CreateAt          int64
	UpdateAt          int64
	DeleteAt          int64
	Username          string
	Email             string
	Nickname          string
	FirstName         string
	LastName          string
	Position          string
	Roles             string
	Locale            string
	Timezone          string
	AuthService       string
	IsBot             bool
	IsGuest           bool
	LastPictureUpdate int64
}

// Team is a row of the teams table.
type Team struct {
	ID             string
	CreateAt       int64
	UpdateAt       int64
	DeleteAt       int64
	DisplayName    string
	Name           string
	Description    string
	Email          string
	Type           string
	CompanyName    string
	AllowedDomains string
	InviteID       string
	SchemeID       string
}

// ChannelMember is a row of the channel_members table.
type ChannelMember struct {
	ChannelID          string
	UserID             string
	Roles              string
	LastViewedAt       int64
	MsgCount           int64
	MentionCount       int64
	MentionCountRoot   int64
	UrgentMentionCount int64
	MsgCountRoot       int64
	LastUpdateAt       int64
	SchemeGuest        bool
	SchemeUser         bool
	SchemeAdmin        bool
}

// Thread is a row of the threads table.
type Thread struct {
	ID             string
	ChannelID      string
	PostID         string
	ReplyCount     int64
	LastReplyAt    int64
	Participants   string
	UnreadReplies  int64
	UnreadMentions int64
}

// ThreadRoot is one row of the thread backfill queries.
type ThreadRoot struct {
	RootID      string
	ChannelID   string
	ChannelName string
	Expected    int64
	Actual      int64
	LastReplyAt int64
}
