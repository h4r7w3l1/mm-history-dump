package sync

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"time"

	"mm-history-dump-go/internal/config"
	"mm-history-dump-go/internal/export"
	"mm-history-dump-go/internal/job"
	"mm-history-dump-go/internal/mm"
	"mm-history-dump-go/internal/store"
)

// Syncer runs the --fetch-all pipeline. It mirrors the state carried by
// MattermostParser: config, SQLite store, API client and the optional job
// status tracker.
type Syncer struct {
	cfg     *config.Config
	db      *store.DB
	client  *mm.Client
	tracker *job.Tracker

	// coverageDirty counts coverage entries appended since the last flush so
	// large thread batches do not rewrite the status file per entry.
	coverageDirty int
	sqliteOnly    bool
}

// Options controls one FetchAll run.
type Options struct {
	SkipThreads bool
	// Full ignores channel checkpoints, so every channel is re-scanned from
	// the newest post. Incremental runs stop at the first page with no fresh
	// posts.
	Full bool
}

// New builds a Syncer from an already-opened store.
func New(cfg *config.Config, db *store.DB) *Syncer {
	return &Syncer{cfg: cfg, db: db, client: mm.NewClient(cfg.APIURL, cfg.APIToken)}
}

// NewWithClient builds a Syncer with a caller-provided API client (tests use
// it to shorten retry delays).
func NewWithClient(cfg *config.Config, db *store.DB, client *mm.Client) *Syncer {
	return &Syncer{cfg: cfg, db: db, client: client}
}

// SQLiteOnly disables the legacy CLI file exports. The worker writes its
// private candidate replica without duplicating message bodies into /tmp.
func (s *Syncer) SQLiteOnly() *Syncer {
	s.sqliteOnly = true
	return s
}

// WithTracker attaches a job status tracker; nil disables status reporting.
func (s *Syncer) WithTracker(t *job.Tracker) *Syncer {
	s.tracker = t
	return s
}

func (s *Syncer) stage(st job.Stage) {
	if s.tracker != nil {
		if err := s.tracker.SetStage(st); err != nil {
			log.Printf("Не удалось записать статус задачи: %v", err)
		}
		s.coverageDirty = 0
	}
}

// flushStatus persists the status snapshot. Callers batch counter and coverage
// updates and flush at page, channel and batch boundaries.
func (s *Syncer) flushStatus() {
	if s.tracker == nil {
		return
	}
	if err := s.tracker.Flush(); err != nil {
		log.Printf("Не удалось записать статус задачи: %v", err)
	}
	s.coverageDirty = 0
}

// addCoverage appends one entry, persisting every coverageFlushEvery entries.
func (s *Syncer) addCoverage(c job.Coverage) {
	if s.tracker == nil {
		return
	}
	if err := s.tracker.AppendCoverage(c); err != nil {
		log.Printf("Не удалось записать статус задачи: %v", err)
		return
	}
	s.coverageDirty++
	if s.coverageDirty >= coverageFlushEvery {
		s.flushStatus()
	}
}

const coverageFlushEvery = 20

func (s *Syncer) bumpCounters(f func(*job.Counters)) {
	if s.tracker == nil {
		return
	}
	s.tracker.ApplyCounters(f)
}

// teamHasProblem reports whether coverage already records a problem for teamID.
func (s *Syncer) teamHasProblem(teamID string) bool {
	if s.tracker == nil {
		return false
	}
	for _, c := range s.tracker.Snapshot().Coverage {
		if c.Scope == "team" && c.ID == teamID &&
			(c.Status == job.CoverageError || c.Status == job.CoveragePageCap) {
			return true
		}
	}
	return false
}

// maxChannelPages and maxThreadPages apply the config guard with defaults so
// a zero-value Config (tests, library use) still behaves sanely.
func (s *Syncer) maxChannelPages() int {
	if s.cfg.MaxPagesPerChannel > 0 {
		return s.cfg.MaxPagesPerChannel
	}
	return 200
}

func (s *Syncer) maxThreadPages() int {
	if s.cfg.MaxPagesPerThread > 0 {
		return s.cfg.MaxPagesPerThread
	}
	return 2000
}

// finish writes the terminal job status and returns it with err.
func (s *Syncer) finish(err error) (*job.Status, error) {
	if s.tracker == nil {
		return nil, err
	}
	state := job.StateSuccess
	code := ""
	msg := ""
	if err != nil {
		state = job.StateError
		code = mm.CodeOf(err)
		msg = err.Error()
		if mm.IsCancelled(err) {
			state = job.StateCancelled
			msg = "остановлено по запросу"
		}
	} else if s.tracker.CoverageHasProblem() {
		state = job.StatePartial
	}
	st, ferr := s.tracker.FinishCode(state, code, msg)
	if ferr != nil {
		log.Printf("Не удалось записать статус задачи: %v", ferr)
	}
	return st, err
}

func displayName(ch mm.ChannelInfo) string {
	if ch.DisplayName != "" {
		return ch.DisplayName
	}
	if ch.Name != "" {
		return ch.Name
	}
	return ch.ID
}

// fetchTeams loads the teams the current user belongs to with optional DB/file
// persistence, mirroring fetch_teams_api.
func (s *Syncer) fetchTeams(ctx context.Context, saveToDB bool) ([]mm.TeamInfo, error) {
	log.Println("Получение информации о командах через API...")
	body, _, err := s.client.Get(ctx, "users/me/teams", nil)
	if err != nil {
		return nil, fmt.Errorf("получение команд: %w", err)
	}
	var raws []json.RawMessage
	if err := json.Unmarshal(body, &raws); err != nil {
		return nil, fmt.Errorf("получение команд: %w", mm.DecodeErr("users/me/teams", err))
	}
	teams := make([]mm.TeamInfo, 0, len(raws))
	for _, r := range raws {
		var t mm.TeamInfo
		if err := json.Unmarshal(r, &t); err != nil {
			continue
		}
		teams = append(teams, t)
	}
	log.Printf("Получено %d команд через API", len(teams))
	if saveToDB && len(teams) > 0 {
		batch := make([]store.Team, 0, len(teams))
		for _, t := range teams {
			batch = append(batch, store.Team{
				ID: t.ID, CreateAt: t.CreateAt, UpdateAt: t.UpdateAt,
				DeleteAt: t.DeleteAt, DisplayName: t.DisplayName, Name: t.Name,
				Description: t.Description, Email: t.Email, Type: t.Type,
				CompanyName: t.CompanyName, AllowedDomains: t.AllowedDomains,
				InviteID: t.InviteID, SchemeID: t.SchemeID,
			})
		}
		if err := s.db.UpsertTeams(batch); err != nil {
			return nil, err
		}
		if s.sqliteOnly {
			return teams, nil
		}
		path := filepath.Join(s.cfg.DataDir, "teams.json")
		if err := export.SaveRawJSON(raws, path); err != nil {
			return nil, err
		}
		log.Printf("Информация о командах сохранена в %s", path)
	}
	return teams, nil
}

// GetMe returns the current user id, mirroring get_user_me_api.
func (s *Syncer) GetMe(ctx context.Context) (string, error) {
	body, _, err := s.client.Get(ctx, "users/me", nil)
	if err != nil {
		return "", fmt.Errorf("получение текущего пользователя: %w", err)
	}
	var me struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(body, &me); err != nil {
		return "", fmt.Errorf("получение текущего пользователя: %w", mm.DecodeErr("users/me", err))
	}
	return me.ID, nil
}

// GetUsers loads all members of teamID, upserting page by page. An empty
// teamID lists users across teams. The merged map is exported by the caller
// once per run (saveUsersJSON) so multi-team runs do not overwrite the file
// per team.
func (s *Syncer) GetUsers(ctx context.Context, teamID string) (map[string]mm.UserInfo, error) {
	log.Printf("Получение информации о пользователях команды %s через API...", teamID)
	users := map[string]mm.UserInfo{}
	page := 0
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		params := map[string]string{"page": strconv.Itoa(page), "per_page": "100"}
		if teamID != "" {
			params["in_team"] = teamID
			params["sort"] = ""
		}
		op := "users"
		body, _, err := s.client.Get(ctx, op, params)
		if err != nil {
			return nil, fmt.Errorf("получение пользователей: %w", err)
		}
		var batch []mm.UserInfo
		if err := json.Unmarshal(body, &batch); err != nil {
			return nil, fmt.Errorf("получение пользователей: %w", mm.DecodeErr(op, err))
		}
		if len(batch) == 0 {
			break
		}
		rows := make([]store.User, 0, len(batch))
		for _, u := range batch {
			users[u.ID] = u
			rows = append(rows, store.User{
				ID: u.ID, CreateAt: u.CreateAt, UpdateAt: u.UpdateAt,
				DeleteAt: u.DeleteAt, Username: u.Username, Email: u.Email,
				Nickname: u.Nickname, FirstName: u.FirstName, LastName: u.LastName,
				Position: u.Position, Roles: u.Roles, Locale: u.Locale,
				Timezone: timezoneText(u.Timezone), AuthService: u.AuthService,
				IsBot: u.IsBot, IsGuest: u.IsGuest,
				LastPictureUpdate: u.LastPictureUpdate,
			})
		}
		if err := s.db.UpsertUsers(rows); err != nil {
			return nil, err
		}
		if len(batch) < 100 {
			break
		}
		page++
	}
	return users, nil
}

// saveUsersJSON writes the merged users map to data/users.json once per run.
func (s *Syncer) saveUsersJSON(users map[string]mm.UserInfo) error {
	if s.sqliteOnly || len(users) == 0 {
		return nil
	}
	ids := make([]string, 0, len(users))
	for id := range users {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	raws := make([]json.RawMessage, 0, len(ids))
	for _, id := range ids {
		raw, err := json.Marshal(users[id])
		if err != nil {
			return err
		}
		raws = append(raws, raw)
	}
	path := filepath.Join(s.cfg.DataDir, "users.json")
	if err := export.SaveRawJSON(raws, path); err != nil {
		return err
	}
	log.Printf("Информация о %d пользователях сохранена в %s", len(users), path)
	return nil
}

func timezoneText(raw json.RawMessage) string {
	t := string(rawOrDefault(raw, "{}"))
	if t == "" {
		return "{}"
	}
	return t
}

// FetchChannels loads the channel list, mirroring fetch_channels_api.
func (s *Syncer) FetchChannels(ctx context.Context) ([]mm.ChannelInfo, error) {
	log.Println("Получение списка каналов через API...")
	body, _, err := s.client.Get(ctx, "users/me/channels", nil)
	if err != nil {
		return nil, fmt.Errorf("получение каналов: %w", err)
	}
	var raws []json.RawMessage
	if err := json.Unmarshal(body, &raws); err != nil {
		return nil, fmt.Errorf("получение каналов: %w", mm.DecodeErr("users/me/channels", err))
	}
	channels := make([]mm.ChannelInfo, 0, len(raws))
	for _, r := range raws {
		var ch mm.ChannelInfo
		if err := json.Unmarshal(r, &ch); err != nil {
			continue
		}
		channels = append(channels, ch)
	}
	log.Printf("Получено %d каналов через API", len(channels))
	if !s.sqliteOnly && len(channels) > 0 {
		path := filepath.Join(s.cfg.DataDir, "channels.json")
		if err := export.SaveRawJSON(raws, path); err != nil {
			return nil, err
		}
		log.Printf("Список каналов сохранен в %s", path)
	}
	return channels, nil
}

// FetchThreads loads followed threads for one team, upserting per page. The
// page guard is max_pages_per_thread; hitting it is reported as a coverage
// problem.
func (s *Syncer) FetchThreads(ctx context.Context, teamID string) ([]mm.ThreadInfo, error) {
	userID, err := s.GetMe(ctx)
	if err != nil {
		return nil, err
	}
	if userID == "" {
		return nil, nil
	}
	log.Printf("Получение информации о тредах команды %s...", teamID)
	var threads []mm.ThreadInfo
	for page := 0; ; page++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if page >= s.maxThreadPages() {
			s.addCoverage(job.Coverage{
				Scope: "team", ID: teamID, Status: job.CoveragePageCap,
				Error: "достигнут лимит страниц списка тредов",
			})
			log.Printf("Достигнут лимит страниц списка тредов команды %s", teamID)
			break
		}
		op := fmt.Sprintf("users/%s/teams/%s/threads", userID, teamID)
		body, _, err := s.client.Get(ctx, op, map[string]string{
			"page": strconv.Itoa(page), "per_page": "100",
			"extended": "true", "deleted": "true",
			"unread": "false", "since": "0",
		})
		if err != nil {
			return nil, fmt.Errorf("получение тредов: %w", err)
		}
		var resp mm.ThreadsResponse
		if err := json.Unmarshal(body, &resp); err != nil {
			return nil, fmt.Errorf("получение тредов: %w", mm.DecodeErr(op, err))
		}
		if len(resp.Threads) == 0 {
			break
		}
		rows := make([]store.Thread, 0, len(resp.Threads))
		for _, t := range resp.Threads {
			id, chID, postID, parts := ThreadToStore(t)
			if id == "" {
				continue
			}
			rows = append(rows, store.Thread{
				ID: id, ChannelID: chID, PostID: postID,
				ReplyCount: t.ReplyCount, LastReplyAt: t.LastReplyAt,
				Participants: parts, UnreadReplies: t.UnreadReplies,
				UnreadMentions: t.UnreadMentions,
			})
		}
		if err := s.db.UpsertThreads(rows); err != nil {
			return nil, err
		}
		threads = append(threads, resp.Threads...)
		if len(resp.Threads) < 100 {
			break
		}
	}
	log.Printf("Получено %d тредов", len(threads))
	return threads, nil
}

// FetchChannelMembers loads all members of a channel with per-page upserts,
// mirroring fetch_channel_members_api.
func (s *Syncer) FetchChannelMembers(ctx context.Context, channelID string) ([]mm.MemberInfo, error) {
	var members []mm.MemberInfo
	for page := 0; ; page++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		op := "channels/" + channelID + "/members"
		body, _, err := s.client.Get(ctx, op, map[string]string{
			"page": strconv.Itoa(page), "per_page": "100",
		})
		if err != nil {
			return nil, fmt.Errorf("получение участников канала: %w", err)
		}
		var batch []mm.MemberInfo
		if err := json.Unmarshal(body, &batch); err != nil {
			return nil, fmt.Errorf("получение участников канала: %w", mm.DecodeErr(op, err))
		}
		if len(batch) == 0 {
			break
		}
		rows := make([]store.ChannelMember, 0, len(batch))
		for _, m := range batch {
			rows = append(rows, store.ChannelMember{
				ChannelID: channelID, UserID: m.UserID, Roles: m.Roles,
				LastViewedAt: m.LastViewedAt, MsgCount: m.MsgCount,
				MentionCount: m.MentionCount, MentionCountRoot: m.MentionCountRoot,
				UrgentMentionCount: m.UrgentMentionCount, MsgCountRoot: m.MsgCountRoot,
				LastUpdateAt: m.LastUpdateAt, SchemeGuest: m.SchemeGuest,
				SchemeUser: m.SchemeUser, SchemeAdmin: m.SchemeAdmin,
			})
		}
		if err := s.db.UpsertChannelMembers(rows); err != nil {
			return nil, err
		}
		members = append(members, batch...)
		if len(batch) < 100 {
			break
		}
	}
	return members, nil
}

// FetchChannelPosts pulls one channel's posts (newest first) with checkpoint
// filtering and progress dumps on statuses progress/error. capHit reports that
// the page guard stopped the scan before the end of the channel.
func (s *Syncer) FetchChannelPosts(ctx context.Context, channelID, channelName string, users map[string]mm.UserInfo, full bool) (records []export.Record, capHit bool, err error) {
	checkpoint, _, err := s.db.GetCheckpoint(channelID)
	if err != nil {
		return nil, false, err
	}
	beforeID := ""
	page := 0
	for {
		if cerr := ctx.Err(); cerr != nil {
			return records, false, cerr
		}
		if page >= s.maxChannelPages() {
			capHit = true
			log.Printf("Достигнут лимит страниц канала %s (%d)", channelName, s.maxChannelPages())
			break
		}
		params := map[string]string{
			"per_page": "200", "skipFetchThreads": "false",
			"collapsedThreads": "true", "collapsedThreadsExtended": "false",
		}
		if beforeID != "" {
			params["before"] = beforeID
		} else {
			params["page"] = "0"
		}
		op := "channels/" + channelID + "/posts"
		log.Printf("Получение сообщений канала %s (%s), страница %d...", channelID, channelName, page)
		body, _, gerr := s.client.Get(ctx, op, params)
		if gerr != nil {
			if len(records) > 0 {
				_ = s.SaveProgress(channelID, channelName, records, page, "error")
			}
			return records, false, fmt.Errorf("сообщения канала %s: %w", channelID, gerr)
		}
		var resp mm.ChannelPosts
		if derr := json.Unmarshal(body, &resp); derr != nil {
			if len(records) > 0 {
				_ = s.SaveProgress(channelID, channelName, records, page, "error")
			}
			return records, false, fmt.Errorf("сообщения канала %s: %w", channelID, mm.DecodeErr(op, derr))
		}
		if len(resp.Order) == 0 {
			break
		}
		var pagePosts []mm.Post
		for _, id := range resp.Order {
			if p, ok := resp.Posts[id]; ok {
				pagePosts = append(pagePosts, p)
			}
		}
		filtered := pagePosts
		if checkpoint > 0 && !full {
			filtered = pagePosts[:0]
			for _, p := range pagePosts {
				if postFreshness(p) > checkpoint {
					filtered = append(filtered, p)
				}
			}
		}
		records = append(records, ConvertPosts(filtered, channelID, channelName, users)...)
		if page > 0 && (page%10 == 0 || len(records)%300 == 0) {
			_ = s.SaveProgress(channelID, channelName, records, page, "progress")
		}
		if len(pagePosts) > 0 {
			beforeID = pagePosts[len(pagePosts)-1].ID
		}
		page++
		if checkpoint > 0 && !full && len(filtered) == 0 {
			break
		}
	}
	if len(records) > 0 {
		_ = s.SaveProgress(channelID, channelName, records, page, "final")
		log.Printf("Канал %s: получено %d сообщений", channelName, len(records))
	}
	return records, capHit, nil
}

// postFreshness is the newest of create/update/edit timestamps.
func postFreshness(p mm.Post) int64 {
	fresh := p.CreateAt
	if p.UpdateAt > fresh {
		fresh = p.UpdateAt
	}
	if p.EditAt > fresh {
		fresh = p.EditAt
	}
	return fresh
}

// FetchThreadPostsRaw loads a whole thread newest-first. A 404 means the root
// was deleted; capped reports the max_pages_per_thread guard.
func (s *Syncer) FetchThreadPostsRaw(ctx context.Context, rootID, channelID, channelName string, users map[string]mm.UserInfo) (recs []export.Record, deleted, capped bool, err error) {
	byID := map[string]mm.Post{}
	order := make([]string, 0, 8)
	fromPost, fromCreate := "", int64(0)
	page := 0
	for {
		if err := ctx.Err(); err != nil {
			return nil, false, false, err
		}
		if page >= s.maxThreadPages() {
			capped = true
			log.Printf("Достигнут лимит страниц треда %s (%d)", rootID, s.maxThreadPages())
			break
		}
		params := map[string]string{"perPage": "200"}
		if fromPost != "" && fromCreate != 0 {
			params["fromPost"] = fromPost
			params["fromCreateAt"] = strconv.FormatInt(fromCreate, 10)
			params["direction"] = "down"
		}
		body, status, gerr := s.client.Get(ctx, "posts/"+rootID+"/thread", params)
		if gerr != nil {
			if status == 404 {
				return nil, true, false, nil
			}
			return nil, false, false, fmt.Errorf("тред %s: %w", rootID, gerr)
		}
		var resp mm.ThreadResponse
		if derr := json.Unmarshal(body, &resp); derr != nil {
			return nil, false, false, fmt.Errorf("тред %s: %w", rootID, mm.DecodeErr("posts/"+rootID+"/thread", derr))
		}
		added := 0
		for pid, p := range resp.Posts {
			if _, seen := byID[pid]; !seen {
				added++
				order = append(order, pid)
			}
			byID[pid] = p
		}
		page++
		if !resp.HasNext || len(resp.Order) == 0 || added == 0 {
			break
		}
		last := resp.Order[len(resp.Order)-1]
		lastPost, ok := resp.Posts[last]
		if !ok {
			break
		}
		fromPost, fromCreate = last, lastPost.CreateAt
	}
	posts := make([]mm.Post, 0, len(byID))
	for _, pid := range order {
		posts = append(posts, byID[pid])
	}
	return ConvertPosts(posts, channelID, channelName, users), false, capped, nil
}

// SyncMissingThreads backfills replies for roots whose thread row is missing
// or stale, then stamps each completed thread. It runs sequentially and
// honours ctx between roots.
func (s *Syncer) SyncMissingThreads(ctx context.Context, users map[string]mm.UserInfo) (int, int, error) {
	roots, err := s.db.ThreadRootsToSync()
	if err != nil {
		return 0, 0, err
	}
	if len(roots) == 0 {
		log.Println("Все треды в БД уже полностью синхронизированы!")
		return 0, 0, nil
	}
	total := len(roots)
	log.Printf("Найдено %d тредов для досинхронизации...", total)

	syncedThreads, syncedPosts := 0, 0
	for i, root := range roots {
		if err := ctx.Err(); err != nil {
			return syncedThreads, syncedPosts, err
		}
		name := root.ChannelName
		if name == "" {
			name = root.ChannelID
		}
		recs, deleted, capped, err := s.FetchThreadPostsRaw(ctx, root.RootID, root.ChannelID, name, users)
		if err != nil {
			if mm.IsCancelled(err) || mm.IsAuth(err) {
				return syncedThreads, syncedPosts, err
			}
			log.Printf("Ошибка треда %s: %s", root.RootID, mm.ErrorPrefix(err))
			s.addCoverage(job.Coverage{
				Scope: "thread", ID: root.RootID, Status: job.CoverageError,
				ErrorCode: mm.CodeOf(err), Error: err.Error(),
			})
			continue
		}
		if deleted {
			if err := s.db.MarkPostDeleted(root.RootID, time.Now().UnixMilli()); err != nil {
				log.Printf("Ошибка пометки удалённого треда %s: %v", root.RootID, err)
				s.addCoverage(job.Coverage{
					Scope: "thread", ID: root.RootID, Status: job.CoverageError,
					ErrorCode: "internal", Error: err.Error(),
				})
				continue
			}
			s.addCoverage(job.Coverage{
				Scope: "thread", ID: root.RootID, Status: job.CoverageDeleted,
			})
			continue
		}
		if len(recs) > 0 {
			if err := s.db.UpsertMessages(recordsToMessages(recs)); err != nil {
				return syncedThreads, syncedPosts, err
			}
			syncedPosts += len(recs)
		}
		if capped {
			s.addCoverage(job.Coverage{
				Scope: "thread", ID: root.RootID, Status: job.CoveragePageCap,
				Error: "достигнут лимит страниц треда", Posts: len(recs),
			})
		} else if err := s.db.MarkThreadSynced(root.RootID, root.ChannelID, root.Expected, root.LastReplyAt); err != nil {
			return syncedThreads, syncedPosts, err
		} else {
			s.addCoverage(job.Coverage{
				Scope: "thread", ID: root.RootID, Status: job.CoverageOK, Posts: len(recs),
			})
		}
		syncedThreads++
		s.bumpCounters(func(c *job.Counters) { c.Threads++ })
		if (i+1)%10 == 0 || i+1 == total {
			log.Printf("Синхронизировано тредов: %d/%d", i+1, total)
			s.flushStatus()
		}
	}
	s.flushStatus()
	log.Printf("Синхронизация тредов завершена! Загружено %d записей ответов.", syncedPosts)
	return syncedThreads, syncedPosts, nil
}

// SaveProgress writes the intermediate JSON+TSV pair for a channel page,
// mirroring save_progress (statuses: progress, error, final). These files are
// observability artefacts: resume re-reads the channel instead of merging them.
func (s *Syncer) SaveProgress(channelID, channelName string, records []export.Record, page int, status string) error {
	if s.sqliteOnly || len(records) == 0 {
		return nil
	}
	base := fmt.Sprintf("%s_%s_page_%d", channelID, status, page)
	if _, err := export.SaveJSON(records, s.cfg.ProgressDir, base+".json"); err != nil {
		return err
	}
	if _, err := export.SaveTSV(records, s.cfg.ProgressDir, base+".tsv"); err != nil {
		return err
	}
	return nil
}

// CollectProgressRecords merges all progress JSON files of a channel,
// mirroring _collect_progress_records.
func (s *Syncer) CollectProgressRecords(channelID string) []export.Record {
	files, _ := filepath.Glob(filepath.Join(s.cfg.ProgressDir, channelID+"_*.json"))
	sort.Strings(files)
	var out []export.Record
	for _, f := range files {
		data, err := os.ReadFile(f)
		if err != nil {
			continue
		}
		var recs []export.Record
		if err := json.Unmarshal(data, &recs); err != nil {
			continue
		}
		if recs == nil {
			continue
		}
		out = append(out, recs...)
	}
	return out
}

// recordsToMessages converts records to DB rows, mirroring _upsert_messages.
func recordsToMessages(recs []export.Record) []store.Message {
	msgs := make([]store.Message, 0, len(recs))
	for _, r := range recs {
		msgs = append(msgs, store.Message{
			ID: r.ID, ChannelID: r.ChannelID, UserID: r.UserID, Username: r.Username,
			Message: r.Message, Type: r.Type, RootID: r.RootID, OriginalID: r.OriginalID,
			Hashtags: r.Hashtags, CreateAt: r.CreateAt, UpdateAt: r.UpdateAt,
			EditAt: r.EditAt, DeleteAt: r.DeleteAt, IsPinned: r.IsPinned,
			ReplyCount: r.ReplyCount, LastReplyAt: r.LastReplyAt, PendingPostID: r.PendingPostID,
			Props:        string(rawOrDefault(r.Props, "{}")),
			FileIDs:      string(rawOrDefault(r.FileIDs, "[]")),
			Participants: string(rawOrNil(r.Participants)),
			Metadata:     string(rawOrDefault(r.Metadata, "{}")),
		})
	}
	return msgs
}

// latestByFreshness returns the freshest record (first wins ties),
// mirroring max(records, key=_record_freshness).
func latestByFreshness(recs []export.Record) export.Record {
	best := recs[0]
	for _, r := range recs[1:] {
		if r.Freshness() > best.Freshness() {
			best = r
		}
	}
	return best
}

// PersistChannel dedupes records, writes data/posts + output JSON/TSV,
// upserts to SQLite, conditionally advances the checkpoint and removes progress
// files. A page-capped channel is persisted with advanceCheckpoint=false so its
// rows are kept but the next run refetches it from the newest post and can
// finish the scan. It mirrors _persist_channel (output prefix 'channel').
func (s *Syncer) PersistChannel(channelID, channelName string, records []export.Record, advanceCheckpoint bool) error {
	if len(records) == 0 {
		name := channelName
		if name == "" {
			name = channelID
		}
		log.Printf("Сообщений для канала %s нет", name)
		return nil
	}
	records = export.Deduplicate(records)

	if !s.sqliteOnly {
		var baseName string
		if channelName != "" {
			baseName = "channel_" + Slugify(channelName, "channel-"+channelID)
		} else {
			baseName = "channel_" + channelID
		}

		if _, err := export.SaveJSON(records, filepath.Join(s.cfg.DataDir, "posts"), channelID+".json"); err != nil {
			return err
		}
		if _, err := export.SaveJSON(records, s.cfg.OutputDir, baseName+".json"); err != nil {
			return err
		}
		if _, err := export.SaveTSV(records, s.cfg.OutputDir, baseName+".tsv"); err != nil {
			return err
		}

	}

	if err := s.db.UpsertMessages(recordsToMessages(records)); err != nil {
		return err
	}
	latest := latestByFreshness(records)
	if advanceCheckpoint {
		if err := s.db.UpdateCheckpoint(channelID, latest.Freshness(), latest.ID); err != nil {
			return err
		}
	}

	if s.sqliteOnly {
		return nil
	}
	for _, pattern := range []string{
		filepath.Join(s.cfg.ProgressDir, channelID+"_*.json"),
		filepath.Join(s.cfg.ProgressDir, channelID+"_*.tsv"),
	} {
		files, _ := filepath.Glob(pattern)
		sort.Strings(files)
		for _, f := range files {
			if err := os.Remove(f); err != nil && !os.IsNotExist(err) {
				log.Printf("Не удалось удалить временный файл прогресса %s: %v", f, err)
			}
		}
	}

	name := channelName
	if name == "" {
		name = channelID
	}
	log.Printf("Канал %s (%s): сохранено %d сообщений", name, channelID, len(records))
	return nil
}

// FetchAll mirrors fetch_all_data_api: credentials check, discovery of all
// authorized teams, users and channels, per-channel posts, then thread
// backfill. Per-channel failures are recorded as coverage and leave the run
// partial_success; auth failures abort.
func (s *Syncer) FetchAll(ctx context.Context, opt Options) (*job.Status, error) {
	if s.tracker != nil {
		s.tracker.Begin()
	}
	s.stage(job.StageValidateCredentials)
	log.Println("Начало полного извлечения данных Mattermost...")

	me, err := s.GetMe(ctx)
	if err != nil {
		return s.finish(err)
	}
	if me == "" {
		return s.finish(errors.New("пустой идентификатор текущего пользователя"))
	}

	s.stage(job.StageDiscover)
	teams, err := s.fetchTeams(ctx, true)
	if err != nil {
		return s.finish(err)
	}
	if len(teams) == 0 {
		return s.finish(errors.New("у текущего пользователя нет ни одной команды"))
	}
	s.bumpCounters(func(c *job.Counters) { c.Teams = len(teams) })
	log.Printf("Работаем с %d командами: %s", len(teams), teamNames(teams))

	users := map[string]mm.UserInfo{}
	for _, team := range teams {
		if err := ctx.Err(); err != nil {
			return s.finish(err)
		}
		tu, err := s.GetUsers(ctx, team.ID)
		if err != nil {
			if mm.IsAuth(err) || mm.IsCancelled(err) {
				return s.finish(err)
			}
			log.Printf("Команда %s: не удалось получить пользователей: %s", team.ID, mm.ErrorPrefix(err))
			s.addCoverage(job.Coverage{
				Scope: "team", ID: team.ID, Name: team.DisplayName,
				Status: job.CoverageError, ErrorCode: mm.CodeOf(err), Error: err.Error(),
			})
			continue
		}
		for id, u := range tu {
			users[id] = u
		}
	}
	s.bumpCounters(func(c *job.Counters) { c.Users = len(users) })
	log.Printf("Загружено %d пользователей", len(users))
	if err := s.saveUsersJSON(users); err != nil {
		return s.finish(err)
	}

	s.stage(job.StageFetchChannels)
	channels, err := s.FetchChannels(ctx)
	if err != nil {
		return s.finish(err)
	}
	s.bumpCounters(func(c *job.Counters) { c.Channels = len(channels) })
	log.Printf("Загружено %d каналов", len(channels))

	if opt.SkipThreads {
		log.Println("Пропуск загрузки тредов (--skip-threads)")
	} else {
		for _, team := range teams {
			if err := ctx.Err(); err != nil {
				return s.finish(err)
			}
			if _, err := s.FetchThreads(ctx, team.ID); err != nil {
				if mm.IsAuth(err) || mm.IsCancelled(err) {
					return s.finish(err)
				}
				log.Printf("Команда %s: не удалось получить треды: %s", team.ID, mm.ErrorPrefix(err))
				s.addCoverage(job.Coverage{
					Scope: "team", ID: team.ID, Name: team.DisplayName,
					Status: job.CoverageError, ErrorCode: mm.CodeOf(err), Error: err.Error(),
				})
			}
		}
	}

	// Every processed team gets a success entry unless coverage already records
	// a problem for it (users or followed-thread list failure/page cap).
	for _, team := range teams {
		if s.teamHasProblem(team.ID) {
			continue
		}
		s.addCoverage(job.Coverage{
			Scope: "team", ID: team.ID, Name: team.DisplayName, Status: job.CoverageOK,
		})
	}
	s.flushStatus()

	s.stage(job.StageFetchMessages)
	for i, ch := range channels {
		if err := ctx.Err(); err != nil {
			return s.finish(err)
		}
		name := displayName(ch)
		log.Printf("\n[%d/%d] Обработка канала: %s", i+1, len(channels), name)
		if err := s.db.UpsertChannel(store.Channel{
			ID: ch.ID, CreateAt: ch.CreateAt, UpdateAt: ch.UpdateAt,
			DeleteAt: ch.DeleteAt, TeamID: ch.TeamID, Type: ch.Type,
			DisplayName: ch.DisplayName, Name: ch.Name, Header: ch.Header,
			Purpose: ch.Purpose, LastPostAt: ch.LastPostAt,
			TotalMsgCount: ch.TotalMsgCount, TotalMsgCountRoot: ch.TotalMsgCountRoot,
			CreatorID: ch.CreatorID,
		}); err != nil {
			return s.finish(err)
		}
		postName := ch.Name
		if postName == "" {
			postName = ch.ID
		}
		var memberErr error
		if _, err := s.FetchChannelMembers(ctx, ch.ID); err != nil {
			if mm.IsAuth(err) || mm.IsCancelled(err) {
				return s.finish(err)
			}
			memberErr = err
			log.Printf("Канал %s: участники не загружены: %s", ch.ID, mm.ErrorPrefix(err))
		}
		records, capHit, err := s.FetchChannelPosts(ctx, ch.ID, postName, users, opt.Full)
		if err != nil {
			if mm.IsAuth(err) || mm.IsCancelled(err) {
				return s.finish(err)
			}
			log.Printf("Канал %s: сообщения не загружены: %s", ch.ID, mm.ErrorPrefix(err))
			s.addCoverage(job.Coverage{
				Scope: "channel", ID: ch.ID, Name: name,
				Status: job.CoverageError, ErrorCode: mm.CodeOf(err), Error: err.Error(),
			})
			continue
		}
		n := len(records)
		if n > 0 {
			if err := s.PersistChannel(ch.ID, postName, records, !capHit); err != nil {
				return s.finish(err)
			}
			s.bumpCounters(func(c *job.Counters) { c.Posts += n })
		}
		switch {
		case capHit:
			msg := fmt.Sprintf("достигнут лимит страниц канала (%d)", s.maxChannelPages())
			if memberErr != nil {
				msg += "; участники: " + memberErr.Error()
			}
			s.addCoverage(job.Coverage{
				Scope: "channel", ID: ch.ID, Name: name,
				Status: job.CoveragePageCap, Posts: n, Error: msg,
			})
		case memberErr != nil:
			s.addCoverage(job.Coverage{
				Scope: "channel", ID: ch.ID, Name: name,
				Status: job.CoverageError, ErrorCode: mm.CodeOf(memberErr),
				Error: memberErr.Error(), Posts: n,
			})
		default:
			s.addCoverage(job.Coverage{
				Scope: "channel", ID: ch.ID, Name: name,
				Status: job.CoverageOK, Posts: n,
			})
		}
		s.flushStatus()
	}

	if !opt.SkipThreads {
		s.stage(job.StageBackfillThreads)
		log.Println("\nПроверка и досинхронизация всех оставшихся тредов...")
		if _, _, err := s.SyncMissingThreads(ctx, users); err != nil {
			return s.finish(err)
		}
	}

	log.Println("\nПолное извлечение данных завершено!")
	return s.finish(nil)
}

func teamNames(teams []mm.TeamInfo) string {
	names := make([]string, 0, len(teams))
	for _, t := range teams {
		n := t.DisplayName
		if n == "" {
			n = t.ID
		}
		names = append(names, n)
	}
	return fmt.Sprint(names)
}
