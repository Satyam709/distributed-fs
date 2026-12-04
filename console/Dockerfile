# Build context: the repository root (docker build -f console/Dockerfile .).

# 1. Build the web UI. Only the tracked sources are copied, so a host
#    node_modules or dist never leaks into the image.
FROM node:24 AS web
WORKDIR /web
COPY console/web/package.json console/web/package-lock.json ./
RUN npm ci
COPY console/web/index.html console/web/tsconfig.json console/web/vite.config.ts ./
COPY console/web/src ./src
RUN npm run build

# 2. Build the console binary with the UI embedded.
FROM golang:1.26.2-alpine3.23 AS builder
WORKDIR /app
COPY go.mod go.sum ./
RUN go mod verify && go mod download
COPY . .
RUN rm -rf console/web/node_modules console/web/dist
COPY --from=web /web/dist ./console/web/dist
RUN CGO_ENABLED=0 go build -tags consoleweb -o /out/dfs-console ./console/cmd/dfs-console

# 3. Minimal runtime: static binary, nonroot user, no shell.
FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=builder /out/dfs-console /dfs-console
EXPOSE 8080
USER nonroot:nonroot
ENTRYPOINT ["/dfs-console"]
