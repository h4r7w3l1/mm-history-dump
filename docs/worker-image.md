# Worker image, verification and rollout

The legacy `mm-history-dump --fetch-all` CLI remains a separate binary. The OCI entrypoint is the non-root **mm-sync-worker**, implementing ctx-stack ADR 0009 and `mm-sync-worker/v1`. No Mattermost cookies are supplied in Docker arguments, environment variables, build contexts or health probes.

## Build without credentials

```sh
go test -race ./...
docker buildx build --platform linux/amd64 --load -t mm-sync-worker:local .
docker run --rm mm-sync-worker:local --version
```

The workflow checks Go and starts the packaged worker with a read-only root filesystem, no network, an unprivileged user and fake config. Only an authorized push (the dedicated review branch or a version tag pointing to a commit reachable from `main`) can publish to `ghcr.io/h4r7w3l1/mm-sync-worker`. PR jobs do not receive package write permissions. The candidate is tagged `sha-<full-git-sha>`; release tags use `vMAJOR.MINOR.PATCH`. The image index includes linux/amd64 and linux/arm64. No floating `latest` is published. Use the digest in the Actions summary, not the tag, for deployment and rollback. If package access is restricted, grant pull access to the deployment identity through GitHub Packages; do not put pull credentials in Compose.

## Runtime contract

- Listen on the private Compose network only (`LISTEN_ADDR=0.0.0.0:8081`). No public ingress or host port.
- Keep `SQLITE_PATH=/data/messages.db` on the persistent replica mount; preflight that UID/GID 65532 can write the directory and existing DB/WAL. Keep the Core source mount read-only. Do not run another writer against the same replica. Take a real backup and stop legacy writers first; unresolved SQLite sidecars block replacement. Back up/restore the replica and its worker state together when moving hosts.
- The trusted deployment config supplies `MM_SYNC_SERVICE_TOKEN` for internal IPC and `CREDENTIAL_REDEEM_URL` for the Core's one-time handoff. Single-use credentials are redeemed on demand; restarting an interrupted job requires a fresh start reference. Persisted history contains a bounded sanitized projection, not cookies or credential references.
- Set `MATTERMOST_SYNC_HOST_ALLOWLIST` to the tenant's exact trusted hostname(s). Private RFC1918/ULA targets additionally require explicit narrow `MATTERMOST_SYNC_PRIVATE_CIDRS`; this setting does not relax the hostname or TLS checks.
- `GET /healthz` indicates worker process readiness only. It does not establish valid Mattermost credentials, a successful refresh or index activation.
- Operational endpoints check the service bearer and `X-Protocol-Version: mm-sync-worker/v1`. Start/status/cancel are private; all success and coverage information is separate from ctx-stack index activation.

## Integration gate

1. Take and verify a restorable replica snapshot. Record the previously deployed image digest.
2. Pin a reviewed digest in ctx-stack. Keep the worker off by default and ensure the packaged image runs without host ingress. Verify real Core-to-worker authentication and one-time handoff using fake credentials in a disposable stack before an authorized production rollout.
3. On a test replica, verify cancel/restart and a successful complete sync, then verify search and known thread hydration from the activated ctx-stack index. A partial sync does not approve activation.
4. For rollback, stop the worker and restore the previous reviewed digest. Verify the data schema and index separately before any replica restore. Do not remove the persistent volume when rolling back.

A green image build establishes packaging, not the production acceptance gate or completion of issue [#1](https://github.com/h4r7w3l1/mm-history-dump/issues/1).
