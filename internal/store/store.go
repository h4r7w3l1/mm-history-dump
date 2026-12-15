// Package store is the SQLite layer. Schema, indexes, UPSERT freshness rules
// and checkpoint handling mirror mattermost_parser.py so the Go binary works
// on a database created by the Python version and vice versa.
package store

import (
	"database/sql"
	"fmt"
	"os"
	"path/filepath"

	_ "modernc.org/sqlite"
)

// DB wraps a SQLite database with serialized writes.
type DB struct {
	inner *sql.DB
	Path  string
}

// Open creates parent directories, opens the database and initializes schema.
func Open(dbPath string) (*DB, error) {
	if dir := filepath.Dir(dbPath); dir != "" {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, err
		}
	}
	// Plain file path DSN; the pool is limited to one connection so
	// concurrent goroutines never hit SQLITE_BUSY on writes.
	sqlDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		return nil, err
	}
	sqlDB.SetMaxOpenConns(1)
	d := &DB{inner: sqlDB, Path: dbPath}
	if _, err := d.inner.Exec(`PRAGMA journal_mode=WAL;`); err != nil {
		sqlDB.Close()
		return nil, err
	}
	if _, err := d.inner.Exec(`PRAGMA busy_timeout=5000;`); err != nil {
		sqlDB.Close()
		return nil, err
	}
	if err := d.init(); err != nil {
		sqlDB.Close()
		return nil, err
	}
	return d, nil
}

// Close closes the database.
func (d *DB) Close() error { return d.inner.Close() }

func (d *DB) init() error {
	stmts := []string{
		`CREATE TABLE IF NOT EXISTS messages (
			id TEXT PRIMARY KEY, create_at INTEGER, update_at INTEGER,
			edit_at INTEGER, delete_at INTEGER, is_pinned INTEGER,
			user_id TEXT, username TEXT, channel_id TEXT, channel_name TEXT,
			root_id TEXT, original_id TEXT, message TEXT, type TEXT,
			props TEXT, hashtags TEXT, file_ids TEXT, pending_post_id TEXT,
			reply_count INTEGER, last_reply_at INTEGER, participants TEXT,
			metadata TEXT
		)`,
		`CREATE TABLE IF NOT EXISTS checkpoints (
			channel_id TEXT PRIMARY KEY, last_update_at INTEGER, last_post_id TEXT
		)`,
		`CREATE TABLE IF NOT EXISTS channels (
			id TEXT PRIMARY KEY, create_at INTEGER, update_at INTEGER,
			delete_at INTEGER, team_id TEXT, type TEXT, display_name TEXT,
			name TEXT, header TEXT, purpose TEXT, last_post_at INTEGER,
			total_msg_count INTEGER, total_msg_count_root INTEGER, creator_id TEXT
		)`,
		`CREATE TABLE IF NOT EXISTS users (
			id TEXT PRIMARY KEY, create_at INTEGER, update_at INTEGER,
			delete_at INTEGER, username TEXT, email TEXT, nickname TEXT,
			first_name TEXT, last_name TEXT, position TEXT, roles TEXT,
			locale TEXT, timezone TEXT, auth_service TEXT, is_bot INTEGER,
			is_guest INTEGER, last_picture_update INTEGER
		)`,
		`CREATE TABLE IF NOT EXISTS teams (
			id TEXT PRIMARY KEY, create_at INTEGER, update_at INTEGER,
			delete_at INTEGER, display_name TEXT, name TEXT, description TEXT,
			email TEXT, type TEXT, company_name TEXT, allowed_domains TEXT,
			invite_id TEXT, scheme_id TEXT
		)`,
		`CREATE TABLE IF NOT EXISTS channel_members (
			channel_id TEXT, user_id TEXT, roles TEXT, last_viewed_at INTEGER,
			msg_count INTEGER, mention_count INTEGER, mention_count_root INTEGER,
			urgent_mention_count INTEGER, msg_count_root INTEGER, last_update_at INTEGER,
			scheme_guest INTEGER, scheme_user INTEGER, scheme_admin INTEGER,
			PRIMARY KEY (channel_id, user_id)
		)`,
		`CREATE TABLE IF NOT EXISTS threads (
			id TEXT PRIMARY KEY, channel_id TEXT, post_id TEXT, reply_count INTEGER,
			last_reply_at INTEGER, participants TEXT, unread_replies INTEGER,
			unread_mentions INTEGER
		)`,
		`CREATE INDEX IF NOT EXISTS idx_messages_channel ON messages(channel_id)`,
		`CREATE INDEX IF NOT EXISTS idx_messages_user ON messages(user_id)`,
		`CREATE INDEX IF NOT EXISTS idx_messages_root ON messages(root_id)`,
		`CREATE INDEX IF NOT EXISTS idx_channel_members_channel ON channel_members(channel_id)`,
		`CREATE INDEX IF NOT EXISTS idx_channel_members_user ON channel_members(user_id)`,
		`CREATE INDEX IF NOT EXISTS idx_threads_channel ON threads(channel_id)`,
		`CREATE INDEX IF NOT EXISTS idx_users_username ON users(username)`,
	}
	for _, s := range stmts {
		if _, err := d.inner.Exec(s); err != nil {
			return fmt.Errorf("init schema: %w", err)
		}
	}
	return nil
}

// execBatch runs fn inside a single transaction.
func (d *DB) execBatch(fn func(tx *sql.Tx) error) error {
	tx, err := d.inner.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := fn(tx); err != nil {
		return err
	}
	return tx.Commit()
}

// GetCheckpoint returns (last_update_at, last_post_id) for a channel,
// (0, "") when the channel has no checkpoint.
func (d *DB) GetCheckpoint(channelID string) (int64, string, error) {
	var ts sql.NullInt64
	var pid sql.NullString
	err := d.inner.QueryRow(
		`SELECT last_update_at, last_post_id FROM checkpoints WHERE channel_id=?`,
		channelID).Scan(&ts, &pid)
	if err == sql.ErrNoRows {
		return 0, "", nil
	}
	if err != nil {
		return 0, "", err
	}
	return ts.Int64, pid.String, nil
}

// UpdateCheckpoint inserts or replaces the channel checkpoint.
func (d *DB) UpdateCheckpoint(channelID string, ts int64, postID string) error {
	_, err := d.inner.Exec(
		`INSERT INTO checkpoints(channel_id, last_update_at, last_post_id)
		  VALUES (?, ?, ?)
		  ON CONFLICT(channel_id) DO UPDATE SET
			last_update_at=excluded.last_update_at,
			last_post_id=excluded.last_post_id`,
		channelID, ts, postID)
	return err
}

// UpsertChannel inserts or updates a channel row.
func (d *DB) UpsertChannel(c Channel) error {
	if c.ID == "" {
		return nil
	}
	_, err := d.inner.Exec(
		`INSERT INTO channels(
			id, create_at, update_at, delete_at, team_id, type, display_name, name,
			header, purpose, last_post_at, total_msg_count, total_msg_count_root, creator_id
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(id) DO UPDATE SET
			update_at=excluded.update_at, delete_at=excluded.delete_at,
			display_name=excluded.display_name, name=excluded.name,
			header=excluded.header, purpose=excluded.purpose,
			last_post_at=excluded.last_post_at,
			total_msg_count=excluded.total_msg_count,
			total_msg_count_root=excluded.total_msg_count_root`,
		c.ID, c.CreateAt, c.UpdateAt, c.DeleteAt, c.TeamID, c.Type,
		c.DisplayName, c.Name, c.Header, c.Purpose, c.LastPostAt,
		c.TotalMsgCount, c.TotalMsgCountRoot, c.CreatorID)
	return err
}

// UpsertMessages inserts or freshness-updates message rows.
func (d *DB) UpsertMessages(recs []Message) error {
	if len(recs) == 0 {
		return nil
	}
	return d.execBatch(func(tx *sql.Tx) error {
		stmt, err := tx.Prepare(
			`INSERT INTO messages(
				id, create_at, update_at, edit_at, delete_at, is_pinned, user_id, username,
				channel_id, channel_name, root_id, original_id, message, type, props, hashtags,
				file_ids, pending_post_id, reply_count, last_reply_at, participants, metadata
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
			ON CONFLICT(id) DO UPDATE SET
				create_at=excluded.create_at, update_at=excluded.update_at,
				edit_at=excluded.edit_at, delete_at=excluded.delete_at,
				is_pinned=excluded.is_pinned, user_id=excluded.user_id,
				username=excluded.username, channel_id=excluded.channel_id,
				channel_name=excluded.channel_name, root_id=excluded.root_id,
				original_id=excluded.original_id, message=excluded.message,
				type=excluded.type, props=excluded.props, hashtags=excluded.hashtags,
				file_ids=excluded.file_ids, pending_post_id=excluded.pending_post_id,
				reply_count=excluded.reply_count, last_reply_at=excluded.last_reply_at,
				participants=excluded.participants, metadata=excluded.metadata
			WHERE excluded.update_at >= messages.update_at
			   OR excluded.edit_at >= messages.edit_at
			   OR excluded.delete_at > messages.delete_at`)
		if err != nil {
			return err
		}
		defer stmt.Close()
		for _, r := range recs {
			if r.ID == "" {
				continue
			}
			if _, err := stmt.Exec(
				r.ID, r.CreateAt, r.UpdateAt, r.EditAt, r.DeleteAt, boolToInt(r.IsPinned),
				r.UserID, r.Username, r.ChannelID, r.ChannelName, r.RootID, r.OriginalID,
				r.Message, r.Type, r.Props, r.Hashtags, r.FileIDs, r.PendingPostID,
				r.ReplyCount, r.LastReplyAt, nullIfEmpty(r.Participants), r.Metadata,
			); err != nil {
				return err
			}
		}
		return nil
	})
}

// MarkPostDeleted flags a post as deleted with the current timestamp,
// mirroring _mark_post_deleted.
func (d *DB) MarkPostDeleted(postID string, nowMs int64) error {
	_, err := d.inner.Exec(`UPDATE messages SET delete_at = ? WHERE id = ?`, nowMs, postID)
	return err
}

// UpsertUsers inserts or freshness-updates user rows.
func (d *DB) UpsertUsers(users []User) error {
	rows := make([]User, 0, len(users))
	for _, u := range users {
		if u.ID != "" {
			rows = append(rows, u)
		}
	}
	if len(rows) == 0 {
		return nil
	}
	return d.execBatch(func(tx *sql.Tx) error {
		stmt, err := tx.Prepare(
			`INSERT INTO users(
				id, create_at, update_at, delete_at, username, email, nickname,
				first_name, last_name, position, roles, locale, timezone,
				auth_service, is_bot, is_guest, last_picture_update
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
			ON CONFLICT(id) DO UPDATE SET
				update_at=excluded.update_at, delete_at=excluded.delete_at,
				username=excluded.username, email=excluded.email,
				nickname=excluded.nickname, first_name=excluded.first_name,
				last_name=excluded.last_name, position=excluded.position,
				roles=excluded.roles, locale=excluded.locale,
				timezone=excluded.timezone, auth_service=excluded.auth_service,
				is_bot=excluded.is_bot, is_guest=excluded.is_guest,
				last_picture_update=excluded.last_picture_update
			WHERE excluded.update_at >= users.update_at`)
		if err != nil {
			return err
		}
		defer stmt.Close()
		for _, u := range rows {
			if _, err := stmt.Exec(
				u.ID, u.CreateAt, u.UpdateAt, u.DeleteAt, u.Username, u.Email,
				u.Nickname, u.FirstName, u.LastName, u.Position, u.Roles, u.Locale,
				u.Timezone, u.AuthService, boolToInt(u.IsBot), boolToInt(u.IsGuest),
				u.LastPictureUpdate,
			); err != nil {
				return err
			}
		}
		return nil
	})
}

// UpsertTeams inserts or freshness-updates team rows.
func (d *DB) UpsertTeams(teams []Team) error {
	rows := make([]Team, 0, len(teams))
	for _, t := range teams {
		if t.ID != "" {
			rows = append(rows, t)
		}
	}
	if len(rows) == 0 {
		return nil
	}
	return d.execBatch(func(tx *sql.Tx) error {
		stmt, err := tx.Prepare(
			`INSERT INTO teams(
				id, create_at, update_at, delete_at, display_name, name, description,
				email, type, company_name, allowed_domains, invite_id, scheme_id
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
			ON CONFLICT(id) DO UPDATE SET
				update_at=excluded.update_at, delete_at=excluded.delete_at,
				display_name=excluded.display_name, name=excluded.name,
				description=excluded.description, email=excluded.email,
				type=excluded.type, company_name=excluded.company_name,
				allowed_domains=excluded.allowed_domains, invite_id=excluded.invite_id,
				scheme_id=excluded.scheme_id
			WHERE excluded.update_at >= teams.update_at`)
		if err != nil {
			return err
		}
		defer stmt.Close()
		for _, t := range rows {
			if _, err := stmt.Exec(
				t.ID, t.CreateAt, t.UpdateAt, t.DeleteAt, t.DisplayName, t.Name,
				t.Description, t.Email, t.Type, t.CompanyName, t.AllowedDomains,
				t.InviteID, t.SchemeID,
			); err != nil {
				return err
			}
		}
		return nil
	})
}

// UpsertChannelMembers inserts or freshness-updates channel member rows.
func (d *DB) UpsertChannelMembers(members []ChannelMember) error {
	rows := make([]ChannelMember, 0, len(members))
	for _, m := range members {
		if m.ChannelID != "" && m.UserID != "" {
			rows = append(rows, m)
		}
	}
	if len(rows) == 0 {
		return nil
	}
	return d.execBatch(func(tx *sql.Tx) error {
		stmt, err := tx.Prepare(
			`INSERT INTO channel_members(
				channel_id, user_id, roles, last_viewed_at, msg_count, mention_count,
				mention_count_root, urgent_mention_count, msg_count_root, last_update_at,
				scheme_guest, scheme_user, scheme_admin
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
			ON CONFLICT(channel_id, user_id) DO UPDATE SET
				roles=excluded.roles, last_viewed_at=excluded.last_viewed_at,
				msg_count=excluded.msg_count, mention_count=excluded.mention_count,
				mention_count_root=excluded.mention_count_root,
				urgent_mention_count=excluded.urgent_mention_count,
				msg_count_root=excluded.msg_count_root,
				last_update_at=excluded.last_update_at,
				scheme_guest=excluded.scheme_guest,
				scheme_user=excluded.scheme_user,
				scheme_admin=excluded.scheme_admin
			WHERE excluded.last_update_at >= channel_members.last_update_at`)
		if err != nil {
			return err
		}
		defer stmt.Close()
		for _, m := range rows {
			if _, err := stmt.Exec(
				m.ChannelID, m.UserID, m.Roles, m.LastViewedAt, m.MsgCount,
				m.MentionCount, m.MentionCountRoot, m.UrgentMentionCount,
				m.MsgCountRoot, m.LastUpdateAt, boolToInt(m.SchemeGuest),
				boolToInt(m.SchemeUser), boolToInt(m.SchemeAdmin),
			); err != nil {
				return err
			}
		}
		return nil
	})
}

// UpsertThreads inserts or freshness-updates thread rows.
func (d *DB) UpsertThreads(threads []Thread) error {
	rows := make([]Thread, 0, len(threads))
	for _, t := range threads {
		if t.ID != "" {
			rows = append(rows, t)
		}
	}
	if len(rows) == 0 {
		return nil
	}
	return d.execBatch(func(tx *sql.Tx) error {
		stmt, err := tx.Prepare(
			`INSERT INTO threads(
				id, channel_id, post_id, reply_count, last_reply_at,
				participants, unread_replies, unread_mentions
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
			ON CONFLICT(id) DO UPDATE SET
				channel_id=excluded.channel_id, post_id=excluded.post_id,
				reply_count=excluded.reply_count,
				last_reply_at=excluded.last_reply_at,
				participants=excluded.participants,
				unread_replies=excluded.unread_replies,
				unread_mentions=excluded.unread_mentions
			WHERE excluded.last_reply_at >= threads.last_reply_at`)
		if err != nil {
			return err
		}
		defer stmt.Close()
		for _, t := range rows {
			if _, err := stmt.Exec(
				t.ID, t.ChannelID, t.PostID, t.ReplyCount, t.LastReplyAt,
				t.Participants, t.UnreadReplies, t.UnreadMentions,
			); err != nil {
				return err
			}
		}
		return nil
	})
}

// MissingThreadRoots lists root posts whose reply_count exceeds the number of
// stored non-deleted replies, ordered by most missing first.
// Mirrors the query in sync_all_missing_threads.
func (d *DB) MissingThreadRoots() ([]ThreadRoot, error) {
	rows, err := d.inner.Query(
		`SELECT r.id, r.channel_id, r.channel_name, r.reply_count, COUNT(m.id) AS actual_replies
		   FROM messages r
		   LEFT JOIN messages m ON m.root_id = r.id AND m.delete_at = 0
		  WHERE (r.root_id = '' OR r.root_id IS NULL)
		    AND r.reply_count > 0
		    AND r.delete_at = 0
		  GROUP BY r.id, r.reply_count
		 HAVING r.reply_count > COUNT(m.id)
		  ORDER BY (r.reply_count - COUNT(m.id)) DESC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []ThreadRoot
	for rows.Next() {
		var tr ThreadRoot
		if err := rows.Scan(&tr.RootID, &tr.ChannelID, &tr.ChannelName, &tr.Expected, &tr.Actual); err != nil {
			return nil, err
		}
		out = append(out, tr)
	}
	return out, rows.Err()
}

// ThreadRootsToSync lists roots whose thread needs (re)loading: the thread row
// is missing, its reply_count/last_reply_at is behind the root post, or stored
// non-deleted replies are fewer than reply_count (interrupted backfill).
// It complements MissingThreadRoots with the incremental criteria.
func (d *DB) ThreadRootsToSync() ([]ThreadRoot, error) {
	rows, err := d.inner.Query(
		`SELECT r.id, r.channel_id, COALESCE(r.channel_name, ''), r.reply_count,
		        (SELECT COUNT(*) FROM messages m
		          WHERE m.root_id = r.id AND m.delete_at = 0) AS actual_replies,
		        COALESCE(r.last_reply_at, 0)
		   FROM messages r
		   LEFT JOIN threads t ON t.post_id = r.id
		  WHERE (r.root_id = '' OR r.root_id IS NULL)
		    AND r.delete_at = 0
		    AND r.reply_count > 0
		    AND (
		         t.id IS NULL
		      OR COALESCE(t.reply_count, 0) <> r.reply_count
		      OR COALESCE(t.last_reply_at, 0) < COALESCE(r.last_reply_at, 0)
		      OR (SELECT COUNT(*) FROM messages m
		           WHERE m.root_id = r.id AND m.delete_at = 0) < r.reply_count
		    )
		  ORDER BY r.id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []ThreadRoot
	for rows.Next() {
		var tr ThreadRoot
		if err := rows.Scan(&tr.RootID, &tr.ChannelID, &tr.ChannelName,
			&tr.Expected, &tr.Actual, &tr.LastReplyAt); err != nil {
			return nil, err
		}
		out = append(out, tr)
	}
	return out, rows.Err()
}

// MarkThreadSynced stamps the thread row after a complete backfill so the next
// run does not refetch it. Existing participants/unread columns are preserved.
func (d *DB) MarkThreadSynced(rootID, channelID string, replyCount, lastReplyAt int64) error {
	if rootID == "" {
		return nil
	}
	_, err := d.inner.Exec(
		`INSERT INTO threads(id, channel_id, post_id, reply_count, last_reply_at,
			participants, unread_replies, unread_mentions)
		 VALUES (?, ?, ?, ?, ?, '[]', 0, 0)
		 ON CONFLICT(id) DO UPDATE SET
			channel_id=excluded.channel_id, post_id=excluded.post_id,
			reply_count=excluded.reply_count, last_reply_at=excluded.last_reply_at
		 WHERE excluded.last_reply_at >= threads.last_reply_at`,
		rootID, channelID, rootID, replyCount, lastReplyAt)
	return err
}

func boolToInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

func nullIfEmpty(s string) any {
	if s == "" {
		return nil
	}
	return s
}
