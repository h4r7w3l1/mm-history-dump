package sync

import (
	"encoding/json"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"sync"
	"time"

	"mm-history-dump-go/internal/config"
	"mm-history-dump-go/internal/export"
	"mm-history-dump-go/internal/mm"
	"mm-history-dump-go/internal/store"
)

// Syncer runs the --fetch-all pipeline. It mirrors the state carried by
// MattermostParser: config, SQLite store and the API client.
type Syncer struct {
	cfg    *config.Config
	db     *store.DB
	client *mm.Client
}

// New builds a Syncer from an already-opened store.
func New(cfg *config.Config, db *store.DB) *Syncer {
	return &Syncer{cfg: cfg, db: db, client: mm.NewClient(cfg.APIURL, cfg.APIToken)}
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

// fetchTeams loads teams with optional DB/file persistence,
// mirroring fetch_teams_api.
func (s *Syncer) fetchTeams(saveToDB bool) ([]mm.TeamInfo, error) {
	log.Println("Получение информации о командах через API...")
	body, _, err := s.client.Get("users/me/teams", nil)
	if err != nil {
		log.Printf("Ошибка при получении команд: %v", err)
		return nil, nil
	}
	var raws []json.RawMessage
	if err := json.Unmarshal(body, &raws); err != nil {
		log.Printf("Ошибка при получении команд: %v", err)
		return nil, nil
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
		path := filepath.Join(s.cfg.DataDir, "teams.json")
		if err := export.SaveRawJSON(raws, path); err != nil {
			return nil, err
		}
		log.Printf("Информация о командах сохранена в %s", path)
	}
	return teams, nil
}

// GetMe returns the current user id, mirroring get_user_me_api.
func (s *Syncer) GetMe() (string, error) {
	body, _, err := s.client.Get("users/me", nil)
	if err != nil {
		log.Printf("Ошибка при получении информации о текущем пользователе: %v", err)
		return "", nil
	}
	var me struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(body, &me); err != nil {
		log.Printf("Ошибка при получении информации о текущем пользователе: %v", err)
		return "", nil
	}
	return me.ID, nil
}

// GetUsers loads all members of teamID (fetching teams first when empty),
// mirroring get_users_info_api. Users are upserted page by page and
// data/users.json is rewritten when at least one user was found.
func (s *Syncer) GetUsers(teamID string) (map[string]mm.UserInfo, error) {
	if teamID == "" {
		teams, err := s.fetchTeams(false)
		if err != nil {
			return nil, err
		}
		if len(teams) > 0 {
			teamID = teams[0].ID
		}
	}
	log.Println("Получение информации о пользователях через API...")
	users := map[string]mm.UserInfo{}
	var order []string
	page := 0
	for {
		params := map[string]string{"page": strconv.Itoa(page), "per_page": "100"}
		if teamID != "" {
			params["in_team"] = teamID
			params["sort"] = ""
		}
		body, _, err := s.client.Get("users", params)
		if err != nil {
			log.Printf("Ошибка при получении пользователей: %v", err)
			break
		}
		var batch []mm.UserInfo
		if err := json.Unmarshal(body, &batch); err != nil {
			log.Printf("Ошибка при получении пользователей: %v", err)
			break
		}
		if len(batch) == 0 {
			break
		}
		rows := make([]store.User, 0, len(batch))
		for _, u := range batch {
			if _, seen := users[u.ID]; !seen {
				order = append(order, u.ID)
			}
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
	if len(users) > 0 {
		raws := make([]json.RawMessage, 0, len(users))
		for _, id := range order {
			raw, err := json.Marshal(users[id])
			if err != nil {
				return nil, err
			}
			raws = append(raws, raw)
		}
		path := filepath.Join(s.cfg.DataDir, "users.json")
		if err := export.SaveRawJSON(raws, path); err != nil {
			return nil, err
		}
		log.Printf("Информация о %d пользователях сохранена в %s", len(users), path)
	}
	return users, nil
}

func timezoneText(raw json.RawMessage) string {
	t := string(rawOrDefault(raw, "{}"))
	if t == "" {
		return "{}"
	}
	return t
}

// FetchChannels loads the channel list, mirroring fetch_channels_api.
func (s *Syncer) FetchChannels() ([]mm.ChannelInfo, error) {
	log.Println("Получение списка каналов через API...")
	body, _, err := s.client.Get("users/me/channels", nil)
	if err != nil {
		log.Printf("Ошибка при получении каналов: %v", err)
		return nil, nil
	}
	var raws []json.RawMessage
	if err := json.Unmarshal(body, &raws); err != nil {
		log.Printf("Ошибка парсинга JSON каналов: %v", err)
		return nil, nil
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
	if len(channels) > 0 {
		path := filepath.Join(s.cfg.DataDir, "channels.json")
		if err := export.SaveRawJSON(raws, path); err != nil {
			return nil, err
		}
		log.Printf("Список каналов сохранен в %s", path)
	}
	return channels, nil
}

// FetchThreads loads followed threads (up to 1000 pages) with per-page
// upserts, mirroring fetch_threads_api.
func (s *Syncer) FetchThreads(teamID string) ([]mm.ThreadInfo, error) {
	userID, err := s.GetMe()
	if err != nil {
		return nil, err
	}
	if userID == "" {
		return nil, nil
	}
	log.Printf("Получение информации о тредах команды %s...", teamID)
	var threads []mm.ThreadInfo
	for page := 0; page < 1000; page++ {
		body, _, err := s.client.Get(
			fmt.Sprintf("users/%s/teams/%s/threads", userID, teamID),
			map[string]string{
				"page": strconv.Itoa(page), "per_page": "100",
				"extended": "true", "deleted": "true",
				"unread": "false", "since": "0",
			})
		if err != nil {
			log.Printf("Ошибка при получении тредов (страница %d): %v", page, err)
			break
		}
		var resp mm.ThreadsResponse
		if err := json.Unmarshal(body, &resp); err != nil {
			log.Printf("Неожиданная ошибка при получении тредов (страница %d): %v", page, err)
			break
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
func (s *Syncer) FetchChannelMembers(channelID string) ([]mm.MemberInfo, error) {
	var members []mm.MemberInfo
	for page := 0; ; page++ {
		body, _, err := s.client.Get("channels/"+channelID+"/members", map[string]string{
			"page": strconv.Itoa(page), "per_page": "100",
		})
		if err != nil {
			log.Printf("Ошибка при получении участников канала %s: %v", channelID, err)
			break
		}
		var batch []mm.MemberInfo
		if err := json.Unmarshal(body, &batch); err != nil {
			log.Printf("Ошибка при получении участников канала %s: %v", channelID, err)
			break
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
// filtering and progress dumps on statuses progress/error/final.
// It mirrors fetch_channel_posts_api (max_pages=200, per_page=200).
func (s *Syncer) FetchChannelPosts(channelID, channelName string, users map[string]mm.UserInfo) []export.Record {
	checkpoint, _, err := s.db.GetCheckpoint(channelID)
	if err != nil {
		log.Printf("Ошибка при запросе страницы 0: %v", err)
		return nil
	}
	var all []export.Record
	beforeID := ""
	page := 0
	for page < 200 {
		params := map[string]string{
			"per_page": "200", "skipFetchThreads": "false",
			"collapsedThreads": "true", "collapsedThreadsExtended": "false",
		}
		if beforeID != "" {
			params["before"] = beforeID
		} else {
			params["page"] = "0"
		}
		fmt.Printf("Получение сообщений канала %s (%s) через API...\n", channelID, channelName)
		body, _, err := s.client.Get("channels/"+channelID+"/posts", params)
		if err != nil {
			fmt.Printf("Ошибка при запросе страницы %d: %v\n", page, err)
			if len(all) > 0 {
				_ = s.SaveProgress(channelID, channelName, all, page, "error")
			}
			break
		}
		var resp mm.ChannelPosts
		if err := json.Unmarshal(body, &resp); err != nil {
			fmt.Printf("Ошибка парсинга JSON: %v\n", err)
			if len(all) > 0 {
				_ = s.SaveProgress(channelID, channelName, all, page, "error")
			}
			break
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
		if checkpoint > 0 {
			filtered = filtered[:0]
			for _, p := range pagePosts {
				fresh := p.CreateAt
				if p.UpdateAt > fresh {
					fresh = p.UpdateAt
				}
				if p.EditAt > fresh {
					fresh = p.EditAt
				}
				if fresh > checkpoint {
					filtered = append(filtered, p)
				}
			}
		}
		all = append(all, ConvertPosts(filtered, channelID, channelName, users)...)
		if page > 0 && (page%10 == 0 || len(all)%300 == 0) {
			_ = s.SaveProgress(channelID, channelName, all, page, "progress")
		}
		if len(pagePosts) > 0 {
			beforeID = pagePosts[len(pagePosts)-1].ID
		}
		page++
		if checkpoint > 0 && len(filtered) < len(pagePosts) {
			break
		}
	}
	if len(all) > 0 {
		_ = s.SaveProgress(channelID, channelName, all, page, "final")
		fmt.Printf("Всего получено %d сообщений\n", len(all))
	}
	return all
}

// FetchThreadPostsRaw loads a whole thread newest-first, mirroring
// _fetch_thread_posts_api_raw (per_page=200, max 2000 pages).
// A 404 means the root was deleted.
func (s *Syncer) FetchThreadPostsRaw(rootID, channelID, channelName string, users map[string]mm.UserInfo) ([]export.Record, bool) {
	byID := map[string]mm.Post{}
	fromPost, fromCreate := "", int64(0)
	for page := 0; page < 2000; page++ {
		params := map[string]string{"perPage": "200"}
		if fromPost != "" && fromCreate != 0 {
			params["fromPost"] = fromPost
			params["fromCreateAt"] = strconv.FormatInt(fromCreate, 10)
			params["direction"] = "down"
		}
		body, status, err := s.client.Get("posts/"+rootID+"/thread", params)
		if err != nil {
			if status == 404 {
				return nil, true
			}
			log.Printf("Ошибка при получении треда %s (стр %d): %v", rootID, page, err)
			break
		}
		var resp mm.ThreadResponse
		if err := json.Unmarshal(body, &resp); err != nil {
			log.Printf("Ошибка при получении треда %s (стр %d): %v", rootID, page, err)
			break
		}
		added := 0
		for pid, p := range resp.Posts {
			if _, seen := byID[pid]; !seen {
				added++
			}
			byID[pid] = p
		}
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
	for _, p := range byID {
		posts = append(posts, p)
	}
	return ConvertPosts(posts, channelID, channelName, users), false
}

// threadResult carries one worker's outcome to the collector goroutine.
type threadResult struct {
	rootID  string
	records []export.Record
	deleted bool
}

// SyncMissingThreads backfills replies for roots missing from the DB using
// 8 workers; only the collector touches SQLite. It mirrors
// sync_all_missing_threads.
func (s *Syncer) SyncMissingThreads(users map[string]mm.UserInfo) int {
	roots, err := s.db.MissingThreadRoots()
	if err != nil {
		log.Printf("Ошибка при обработке треда: %v", err)
		return 0
	}
	if len(roots) == 0 {
		log.Println("Все треды в БД уже полностью синхронизированы!")
		return 0
	}
	total := len(roots)
	log.Printf("Найдено %d тредов с недостающими ответами. Запуск параллельной выгрузки (8 потоков)...", total)

	jobs := make(chan store.ThreadRoot, len(roots))
	results := make(chan threadResult, len(roots))
	for _, r := range roots {
		jobs <- r
	}
	close(jobs)

	var wg sync.WaitGroup
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for root := range jobs {
				name := root.ChannelName
				if name == "" {
					name = root.ChannelID
				}
				recs, deleted := s.FetchThreadPostsRaw(root.RootID, root.ChannelID, name, users)
				results <- threadResult{rootID: root.RootID, records: recs, deleted: deleted}
			}
		}()
	}
	go func() {
		wg.Wait()
		close(results)
	}()

	synced := 0
	var batch []export.Record
	var deletedIDs []string
	done := 0
	for res := range results {
		done++
		if res.deleted {
			deletedIDs = append(deletedIDs, res.rootID)
		}
		if len(res.records) > 0 {
			batch = append(batch, res.records...)
		}
		if len(batch) >= 500 || done == total {
			if len(batch) > 0 {
				msgs := recordsToMessages(batch)
				if err := s.db.UpsertMessages(msgs); err != nil {
					log.Printf("Ошибка при обработке треда: %v", err)
				} else {
					synced += len(batch)
				}
				batch = nil
			}
		}
		if len(deletedIDs) > 0 && (len(deletedIDs) >= 100 || done == total) {
			nowMs := time.Now().UnixMilli()
			for _, id := range deletedIDs {
				if err := s.db.MarkPostDeleted(id, nowMs); err != nil {
					log.Printf("Ошибка при обработке треда: %v", err)
				}
			}
			deletedIDs = nil
		}
		if done%10 == 0 || done == total {
			log.Printf("Синхронизировано тредов: %d/%d (%d%%)", done, total, done*100/total)
		}
	}
	log.Printf("Синхронизация тредов завершена! Загружено %d записей ответов.", synced)
	return synced
}

// SaveProgress writes the intermediate JSON+TSV pair for a channel page,
// mirroring save_progress (statuses: progress, error, final).
func (s *Syncer) SaveProgress(channelID, channelName string, records []export.Record, page int, status string) error {
	if len(records) == 0 {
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
// upserts to SQLite, advances the checkpoint and removes progress files.
// It mirrors _persist_channel (output prefix is hardcoded to 'channel').
func (s *Syncer) PersistChannel(channelID, channelName string, records []export.Record) error {
	if len(records) == 0 {
		name := channelName
		if name == "" {
			name = channelID
		}
		log.Printf("Сообщений для канала %s нет", name)
		return nil
	}
	records = export.Deduplicate(records)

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

	if err := s.db.UpsertMessages(recordsToMessages(records)); err != nil {
		return err
	}
	latest := latestByFreshness(records)
	if err := s.db.UpdateCheckpoint(channelID, latest.Freshness(), latest.ID); err != nil {
		return err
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

// FetchAll mirrors fetch_all_data_api (without the publish step, which is
// outside the port scope): teams, users, channels, threads, per-channel
// posts with progress resume, then missing-thread backfill.
func (s *Syncer) FetchAll(skipThreads bool) error {
	log.Println("Начало полного извлечения данных Mattermost...")
	teams, err := s.fetchTeams(true)
	if err != nil {
		return err
	}
	if len(teams) == 0 {
		log.Println("Не удалось получить команды")
		return nil
	}
	teamID := teams[0].ID
	teamName := teams[0].DisplayName
	if teamName == "" {
		teamName = teamID
	}
	log.Printf("Работаем с командой: %s", teamName)

	users, err := s.GetUsers(teamID)
	if err != nil {
		return err
	}
	log.Printf("Загружено %d пользователей", len(users))

	channels, err := s.FetchChannels()
	if err != nil {
		return err
	}
	log.Printf("Загружено %d каналов", len(channels))

	if !skipThreads {
		if _, err := s.FetchThreads(teamID); err != nil {
			return err
		}
	} else {
		log.Println("Пропуск загрузки тредов (--skip-threads)")
	}

	for i, ch := range channels {
		name := displayName(ch)
		log.Printf("\n[%d/%d] Обработка канала: %s", i+1, len(channels), name)
		if err := s.db.UpsertChannel(store.Channel{
			ID: ch.ID, CreateAt: ch.CreateAt, UpdateAt: ch.UpdateAt,
			DeleteAt: ch.DeleteAt, TeamID: teamID, Type: ch.Type,
			DisplayName: ch.DisplayName, Name: ch.Name, Header: ch.Header,
			Purpose: ch.Purpose, LastPostAt: ch.LastPostAt,
			TotalMsgCount: ch.TotalMsgCount, TotalMsgCountRoot: ch.TotalMsgCountRoot,
			CreatorID: ch.CreatorID,
		}); err != nil {
			return err
		}
		postName := ch.Name
		if postName == "" {
			postName = ch.ID
		}
		if _, err := s.FetchChannelMembers(ch.ID); err != nil {
			return err
		}
		records := s.FetchChannelPosts(ch.ID, postName, users)
		if progress := s.CollectProgressRecords(ch.ID); len(progress) > 0 {
			records = export.Deduplicate(progress)
		}
		if len(records) > 0 {
			if err := s.PersistChannel(ch.ID, postName, records); err != nil {
				return err
			}
			log.Printf("Канал %s: сохранено %d сообщений", name, len(records))
		}
	}

	if !skipThreads {
		log.Println("\nПроверка и досинхронизация всех оставшихся тредов...")
		s.SyncMissingThreads(users)
	}
	log.Println("\nПолное извлечение данных завершено!")
	return nil
}
