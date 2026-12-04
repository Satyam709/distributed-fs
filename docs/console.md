# Web Console

`dfs-console` is a web management console for the cluster. It is a single Go binary that serves a JSON API over the metadata service and an embedded React UI. The UI shows the cluster live, places every node on a world map, and lets an admin upload, download and delete files and drain storage nodes.

The console is a client of the cluster, like `dfs-cli`. It talks to the metadata nodes over gRPC (following the Raft leader on its own), and to storage nodes for file data. It keeps no state of its own.

---

## Running It

### Local cluster, no Docker

`scripts/local-cluster.sh` builds and runs everything natively on `127.0.0.1`:

```bash
scripts/local-cluster.sh up            # 1 metadata + 3 storage + console
scripts/local-cluster.sh up -s 5       # 5 storage nodes
scripts/local-cluster.sh status        # which processes are running
scripts/local-cluster.sh down          # stop everything, keep the data
scripts/local-cluster.sh down --wipe   # stop and delete .local-cluster/
```

`up` builds `bin/metadata`, `bin/storage` and `bin/dfs-console`. The console build runs `make build-console`, which needs Node 24 and npm for the web UI. Then it starts:

| Process | Address | Location |
|---|---|---|
| `metadata-1` | gRPC `127.0.0.1:4001`, Raft `127.0.0.1:5001` | Mumbai `19.08,72.88` |
| `storage-N` | `127.0.0.1:4100+N` | cycles through Bengaluru, Frankfurt, Virginia, São Paulo, Tokyo and Sydney |
| `dfs-console` | `http://127.0.0.1:8080` | — |

Open http://127.0.0.1:8080 and sign in with the password from `CONSOLE_PASSWORD` (default `admin`). The script hashes it with `dfs-console hash-password`.

Data, Raft state and logs go under `./.local-cluster/` (`logs/<process>.log`). PIDs are written to `.local-cluster/pids`. Uploads need at least `METADATA_MIN_WRITE_REPLICAS` (default 2) live storage nodes.

### Docker Compose

`scripts/run-cluster.sh -C` adds a `console` service, built from `console/Dockerfile`, on port 8080:

```bash
./scripts/run-cluster.sh -C up -d --build
CONSOLE_PASSWORD=s3cret ./scripts/run-cluster.sh -m 3 -s 5 -C up -d --build
```

The script hashes `CONSOLE_PASSWORD` (default `admin`) with `go run ./console/cmd/dfs-console hash-password` and writes the hash into the generated `scripts/docker-compose.yml`. To skip Go, set `CONSOLE_ADMIN_PASSWORD_HASH` to a bcrypt hash yourself. Every generated storage node gets a sample `DFS_ZONE`, `DFS_REGION` and `DFS_GEO` from the same six cities, and metadata nodes are placed in Mumbai.

The image is multi-stage: a `node:24` stage builds the UI, a `golang` stage builds the binary with `-tags consoleweb`, and the runtime is `distroless/static` running as `nonroot`. Upload staging and manifests go under the system temp dir (`/tmp/dfs-console`), so no writable home directory is needed.

### By hand

```bash
make build-console                                   # bin/dfs-console with the UI embedded
HASH="$(echo 'my password' | bin/dfs-console hash-password)"
CONSOLE_METADATA_ADDRS=meta-1:4001,meta-2:4002 \
CONSOLE_ADMIN_PASSWORD_HASH="$HASH" \
bin/dfs-console
```

A binary built without `-tags consoleweb` (for example `go build ./console/cmd/dfs-console`) still serves the API, but the UI is a placeholder page that says how to build the real one.

### Configuration

| Env var | Default | Purpose |
|---|---|---|
| `CONSOLE_HTTP_ADDR` | `:8080` | HTTP listen address |
| `CONSOLE_METADATA_ADDRS` | required | Comma-separated metadata gRPC addresses; the console finds the leader |
| `CONSOLE_ADMIN_PASSWORD_HASH` | required | bcrypt hash of the admin password; startup fails if it is missing or not a valid bcrypt hash |
| `CONSOLE_SESSION_TTL` | `12h` | Session lifetime; must be > 0 |
| `CONSOLE_POLL_INTERVAL` | `2s` | How often the console polls cluster status for live events; must be > 0 |
| `CONSOLE_MAX_UPLOAD_BYTES` | `1073741824` (1 GiB) | Largest browser upload; a bigger body gets 413; must be > 0 |
| `CONSOLE_COOKIE_SECURE` | `false` | Set `true` when the console is served over TLS |

`dfs-console hash-password` reads one line from stdin and prints its bcrypt hash (cost 12).

Node locations come from `DFS_ZONE`, `DFS_REGION` and `DFS_GEO` on each metadata and storage node. See [configuration.md](configuration.md#node-location-metadata-and-storage).

---

## Page Tour

- **Login.** One password field: the admin password.
- **Overview.** Tiles for the Raft leader and term, free capacity and live storage nodes, healthy, under-replicated and lost chunks, and the replication factor and write quorum (RF and W). Below them is a feed of recent live events: nodes joining, leaving or changing status, leader changes, repairs and chunk health changes.
- **Map.** A world map with a pin for every node that has geo: storage nodes coloured by status (alive, suspect, dead) and metadata nodes as diamonds. Pick a file in the side panel and step through its chunks; the chunk's replica chain is drawn as arcs between its nodes, in chain order. Repairs in progress are drawn as arcs from source to target. Nodes without geo are listed under **Unplaced nodes** beside the map.
- **Files.** Lists files with a name-prefix filter and paging. Upload a file from the browser, download a file, or delete it (after a confirmation). A file name opens its detail page.
- **File detail.** File metadata and a chunk table with each chunk's status and replicas, in chain order. Buttons open the file on the map or download it.
- **Nodes.** Storage nodes with status, address, zone and region, free space, chunk count and last heartbeat. **Drain** deregisters a storage node after a confirmation; its chunks are re-replicated by the repair scheduler.
- **Repairs.** Repair jobs with chunk, source → target, status, attempts, times and the last error. Filter by status. The list is updated live from repair events.

The UI subscribes to `GET /api/events` (server-sent events). On every connect it receives a full `snapshot`, then incremental events for the feed. Whenever a poll finds anything changed (heartbeats, free space, Raft indexes, repair jobs), a `cluster` frame carries the full state again, so the pages stay fresh without reconnecting. Every frame with a full state says whether the console can reach the metadata service; while it cannot, the UI shows a banner. A repair job that fails is retried, so `repair_finished` is sent only for `done` and `abandoned` jobs.

---

## Auth Model and Its Limits

- **A single admin.** There is one password, configured as a bcrypt hash. There are no user accounts, roles or audit log: anyone who signs in can delete files and drain nodes.
- **Stateless sessions.** Signing in sets a `dfs_session` cookie (HttpOnly, `SameSite=Strict`, `Path=/`, Secure when `CONSOLE_COOKIE_SECURE=true`). The cookie holds only an expiry time and an HMAC of it under a key generated at random when the console starts; it carries no password material.
- **Logout only clears the browser cookie.** The server keeps no session list, so it cannot revoke a session. A copied cookie stays valid until it expires (`CONSOLE_SESSION_TTL`) or the console restarts.
- **Sessions are lost on restart.** A restart generates a new key, so every session becomes invalid and everyone has to sign in again. Several console replicas behind a load balancer would not share sessions.
- **CSRF.** Every `POST` and `DELETE` must carry the header `X-DFS-Console: 1`, or it gets 403. Together with `SameSite=Strict` cookies this blocks cross-site requests.
- **No TLS until Plan 6.** The console serves plain HTTP, and its gRPC connections to the cluster are not encrypted. Keep it on a trusted network or put it behind a TLS-terminating proxy (then set `CONSOLE_COOKIE_SECURE=true`).

---

## HTTP API

Every route except `POST /api/login` and the static assets needs a session; without one the answer is 401 `{"error":"unauthorized"}`. Errors are JSON `{"error":"..."}`: 404 for not found, 400 for invalid arguments, 409 for conflicts, 503 when the cluster is unavailable, 500 otherwise.

| Route | Result |
|---|---|
| `POST /api/login` `{"password":"..."}` | 204 and the session cookie |
| `POST /api/logout` | 204; clears the cookie |
| `GET /api/session` | 204 when signed in |
| `GET /api/cluster` | `ClusterStatus` |
| `GET /api/repairs?status=&limit=` | Repair jobs (limit default 100, max 1000) |
| `GET /api/files?prefix=&after=&limit=` | Files (limit default 50, max 500) |
| `GET /api/files/{id}/layout` | `FileLayout`: the file and every chunk's replicas |
| `POST /api/files` (multipart `file`, optional `name`) | 201 and the upload result |
| `GET /api/files/{id}/download` | The file bytes as an attachment |
| `DELETE /api/files/{id}` | 204 |
| `POST /api/nodes/{id}/drain` | 204; deregisters the node |
| `GET /api/events` | Server-sent events |

Example with curl:

```bash
curl -c jar -X POST -H 'X-DFS-Console: 1' -d '{"password":"admin"}' http://127.0.0.1:8080/api/login
curl -b jar http://127.0.0.1:8080/api/cluster
curl -b jar -X POST -H 'X-DFS-Console: 1' -F file=@photo.jpg http://127.0.0.1:8080/api/files
```

### Replica order is chain order

In `FileLayout`, each chunk's `replicas` list is in write-chain order: the first replica is the head of the chain the client wrote to, and each next one is the node it forwarded to. The map's chain arcs and the file detail page rely on this. The order is the order in which the client confirmed the replicas at commit, not a per-hop record kept by the server. Replicas added later by repair come after the original chain.
