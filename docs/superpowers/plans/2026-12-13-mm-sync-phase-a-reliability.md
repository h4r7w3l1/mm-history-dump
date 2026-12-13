# Implementation plan: phase A reliability

1. `internal/mm/errors.go` — typed error taxonomy and helpers.
2. `internal/mm/client.go` — context, retries, backoff, `Retry-After`, typed
   classification. Keep `NewClient` signature; add `NewClientWithOptions`.
3. `internal/job/job.go` — status DTOs and atomic tracker.
4. `internal/config/config.go` — `max_pages_per_channel`, `max_pages_per_thread`.
5. `internal/store/store.go` — `ThreadRootsToSync`, `MarkThreadSynced`.
6. `internal/sync/sync.go` — rewrite pipeline: stages, coverage, ctx everywhere,
   all teams, caps, incremental threads.
7. `cmd/mm-history-dump/main.go` — signal context, final status output.
8. Tests: `internal/mm/client_test.go`, `internal/sync/reliability_test.go`;
   update existing sync tests for the new signatures.
9. README: phase A behaviour, status file, config keys.
10. `gofmt`, `go vet ./...`, `go test ./...`.
