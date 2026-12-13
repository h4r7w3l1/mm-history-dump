# Phase A: reliable sync library (issue #1, part A)

Design approved 2026-12-13. Scope: `internal/mm`, `internal/sync`, `internal/store`
(additions only), `internal/config`, `internal/job`, `cmd/mm-history-dump`.
Worker, IPC and secret handoff (parts B/C) are out of scope and depend on a
ctx-stack contract.

Source of truth: Mattermost API. `messages.db` stays a replica. Existing SQLite
schema, UPSERT freshness rules and the JSON/TSV export format are unchanged.

## Decisions

1. **Teams** — all teams returned by `GET /users/me/teams`. No config key, no
   `teams[0]`. Zero teams is a job failure, not success. Users are fetched per
   team and merged; `channels.team_id` takes the API's `team_id` (DM/GM channels
   keep whatever the server sends, including empty).
2. **Failure policy** — an error on one channel or thread is recorded in coverage
   and the job continues (`partial_success`). Authentication failure on the token
   (401/403 on `users/me`, `users/me/teams` or any later request) aborts the job
   with `error` and `error_code=auth_failed|forbidden`.
3. **Page caps** — hard-coded 200/2000 removed. `max_pages_per_channel` (default
   200) and `max_pages_per_thread` (default 2000, also bounds the followed-thread
   list) are config guards; a present but malformed or non-positive value warns on
   stderr and falls back to the default. Reaching a guard marks coverage
   `page_cap_reached`, persists the rows fetched so far and makes the job
   `partial_success`; a capped channel does not advance its checkpoint (Decision 8).
4. **Edits and deletions** — soft delete: posts with `delete_at > 0` are stored as
   rows. Edits arrive via `update_at`/`edit_at`. UPSERT freshness decides. No hard
   delete, no schema change.
5. **Threads** — backfill a root when the stored thread row is missing, its
   `reply_count` differs from the root post, `last_reply_at` is behind, or stored
   non-deleted replies are fewer than `reply_count`. The SQLite schema already
   carries the stamp: after a complete backfill `threads.reply_count` and
   `threads.last_reply_at` are set from the root post, so no new column exists and
   an interrupted backfill (which never stamps) is retried next run. A 404 on the
   thread endpoint means the root is gone: mark the post deleted and record
   coverage `deleted`.
6. **Status** — `output/progress/<job_id>.json`, rewritten atomically (temp file +
   rename) at every stage. A status file is produced once `config.ini` loads and
   validates; argument or config validation failures print to stderr and exit 2
   without a status file (no progress directory is known). A database-open failure
   writes `state=error`, `error_code=db_open_failed`. Schema:
   `{job_id, state, stage, counters{teams,users,channels,posts,threads},
   coverage[{scope,id,name,status,error_code,error,posts,threads}],
   last_error, error_code, started_at, finished_at}`.
   `state ∈ running|success|partial_success|error|cancelled`.
   `stage ∈ validate_credentials|discover|fetch_channels|fetch_messages|
   backfill_threads|finalize`, in that order (`discover` covers teams/users).
   `coverage.status ∈ ok|error|page_cap_reached|deleted` with `scope ∈
   team|channel|thread`. Cookies never appear in status or logs.
7. **Retries** — 429 and 5xx retried up to 5 attempts, exponential backoff
   (500ms..15s), honour `Retry-After` (capped at max delay). 401/403/404 are not
   retried. Each attempt carries a 30s `context.WithTimeout` in addition to
   `http.Client.Timeout`, and the whole run cancels through `context`.
8. **Checkpoints** — advanced only after a channel is scanned completely (existing
   behaviour). A page-capped channel is still persisted (rows and exports are
   written and deduplicated by UPSERT) but its checkpoint stays put, so the next
   run refetches that channel from the newest post and can finish the scan.
   Progress JSON/TSV files remain observability artefacts, not resume input.
   Incremental runs stop at the first page with no fresh posts, which guarantees
   no `create_at` gaps but cannot see edits to posts older than that page;
   `--full` ignores checkpoints, scans every page and is the authoritative way to
   pick up such edits.
9. **Concurrency** — sequential, one request at a time (page caps, cancellation and
   status writes stay trivially consistent).
10. **Cancellation** — `signal.NotifyContext` for SIGINT/SIGTERM; checked at page
    boundaries, between channels and between threads. A cancelled run finishes as
    `state=cancelled` regardless of coverage problems; CLI exit code 130.
11. **Exit codes** — `0` success or `partial_success`, `1` run error, `2`
    config/argument error, `130` cancelled.

## Pieces

- `internal/mm/errors.go` — typed `*mm.Error{Kind, Op, StatusCode}` with
  `KindAuth|Forbidden|NotFound|RateLimit|Server|BadRequest|Timeout|Transport|Decode|Cancelled|Config`,
  helpers `KindOf`, `CodeOf`, `IsNotFound`, `IsAuth`, `IsCancelled`, `DecodeErr`.
- `internal/mm/client.go` — `Get(ctx, path, params)`; retries, backoff,
  `Retry-After`, context-aware sleep, per-attempt deadline, typed errors.
- `internal/job` — `State`, `Stage`, `Counters`, `Coverage`, `Status`, `Tracker`
  (mutex + atomic JSON write to the progress dir), `NewID`.
- `internal/config` — two page-cap keys with defaults and INI round-trip.
- `internal/store` — `ThreadRootsToSync`, `MarkThreadSynced` (reusing existing
  thread columns); existing queries untouched.
- `internal/sync` — context plumbing, per-channel coverage, stage machine, all
  teams, cap detection, incremental thread backfill, `Options{SkipThreads, Full}`.
- `cmd/mm-history-dump` — signal-aware context, `--full`, prints final state and
  status path, exit codes above.

## Acceptance

`go test ./...` with httptest scenarios: 401/403, 429, 5xx, timeout, malformed
JSON, partial channels, edited/deleted posts, thread gaps, page cap, cancel,
restart, retries, no duplicates, resumed checkpoint and stamped-thread skip. A run
produces a status file whose schema does not touch the SQLite database.
