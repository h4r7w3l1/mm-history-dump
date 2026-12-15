# syntax=docker/dockerfile:1
FROM --platform=$BUILDPLATFORM golang:1.27.3-bookworm@sha256:dc0963f32053e4bc451d24d87e3892d42d01021b61f093e98eb95c0352bb84b0 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod go mod download
COPY cmd/ ./cmd/
COPY internal/ ./internal/
ARG TARGETOS TARGETARCH
ARG VERSION=dev
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    install -d /out /seed/data && touch /seed/data/.worker-volume && \
    GOOS="$TARGETOS" GOARCH="$TARGETARCH" CGO_ENABLED=0 \
    go build -mod=readonly -trimpath -ldflags "-s -w -X main.version=$VERSION" -o /out/mm-sync-worker ./cmd/mm-sync-worker

FROM scratch
LABEL org.opencontainers.image.source="https://github.com/h4r7w3l1/mm-history-dump" \
      org.opencontainers.image.title="mm-sync-worker" \
      org.opencontainers.image.description="Private Mattermost replica sync worker for ctx-stack"
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=build /out/mm-sync-worker /mm-sync-worker
COPY --from=build --chown=65532:65532 /seed/data/ /data/
USER 65532:65532
ENV LISTEN_ADDR=0.0.0.0:8081 SQLITE_PATH=/data/messages.db
EXPOSE 8081
HEALTHCHECK --interval=30s --timeout=3s --start-period=5s CMD ["/mm-sync-worker", "--healthcheck"]
ENTRYPOINT ["/mm-sync-worker"]
