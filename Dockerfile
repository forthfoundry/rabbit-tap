# rabbit-tap: one static Go binary with the Nuxt UI embedded, on a distroless base.
#
#   docker build -t rabbit-tap .
#   docker run -p 8080:8080 -v rabbit-tap-data:/data \
#     -e RABBITMQ_URL=amqp://user:pass@rabbit:5672/ \
#     -e RABBITMQ_EXCHANGES='events:#,audit' \
#     rabbit-tap
#
# or, to tap every exchange in the vhost, RABBITMQ_MANAGEMENT_URL=http://rabbit:15672 in place of
# RABBITMQ_EXCHANGES.
#
# Configuration is read from the environment at start; see README.md.

# --- UI: Nuxt, generated to static files --------------------------------------------------------
FROM node:24-bookworm-slim AS web
ENV PNPM_HOME=/pnpm PATH=/pnpm:$PATH COREPACK_ENABLE_DOWNLOAD_PROMPT=0
RUN corepack enable pnpm
WORKDIR /web
COPY web/package.json web/pnpm-lock.yaml web/pnpm-workspace.yaml ./
RUN pnpm install --frozen-lockfile
COPY web/ ./
RUN pnpm generate

# --- Server: Go, statically linked (the SQLite driver is pure Go, so no cgo) ---------------------
FROM golang:1.26-bookworm AS server
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY *.go ./
COPY --from=web /web/.output/public ./ui/dist
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/rabbit-tap . \
 && mkdir -p /out/data

# --- Runtime -------------------------------------------------------------------------------------
FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=server /out/rabbit-tap /rabbit-tap
# Mount persistent storage at /data. There is deliberately no VOLUME instruction: Railway
# refuses to build an image that has one. The directory is owned by the image's nonroot user, so
# a new Docker named volume mounted here starts writable; a bind mount must be writable by uid
# 65532, and on Railway set RAILWAY_RUN_UID=0, as its volumes are owned by root.
COPY --from=server --chown=65532:65532 /out/data /data
ENV DATA_DIR=/data PORT=8080
EXPOSE 8080
HEALTHCHECK --interval=30s --timeout=5s --start-period=5s CMD ["/rabbit-tap", "healthcheck"]
ENTRYPOINT ["/rabbit-tap"]
