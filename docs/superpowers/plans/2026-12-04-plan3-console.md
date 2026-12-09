# Plan 3 — Management Console with a Geo Map Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Ship `dfs-console`, a web console that shows the live cluster on a world map (nodes, leader, each file's chunk chains, repairs in flight). It also lets an admin upload, download and delete files, and drain nodes.

**Architecture:**
- **AdminService on metadata.** A new gRPC service on the metadata server answers three leader-only reads:
  - `ClusterStatus`: raft peers, storage nodes with location, and chunk-health counts
  - `ListRepairJobs`
  - `FileLayout`: each chunk's replicas, in chain order
- **Node locations.** Nodes get a location: `DFS_ZONE`, `DFS_REGION` and `DFS_GEO="lat,lon"`. Storage nodes send it at register time; metadata nodes record it with their own FSM entry. This is the location part of spec Milestone 4, pulled forward because the map needs it. RTT probing and placement stay in the topology plan.
- **Console backend.** `console/` holds a Go HTTP server:
  - a REST/JSON API
  - an SSE stream fed by a poller that diffs `ClusterStatus` every 2 s
  - admin login with a bcrypt hash from env and an HMAC-signed session cookie
  - file operations through the `dfsclient` SDK
- **Console frontend.** React + Vite + TypeScript in `console/web`, embedded with `go:embed`. The map uses d3-geo with world-atlas TopoJSON bundled, so it works offline.

**Tech Stack:**
- Backend: Go 1.25, gRPC/protobuf via `buf generate`, hashicorp/raft, `net/http` (Go 1.22+ pattern routing), `golang.org/x/crypto/bcrypt`.
- Frontend: Node 24, Vite, React 18, TypeScript, d3-geo, topojson-client, world-atlas, Vitest, ESLint.

**Spec:** `docs/superpowers/specs/2026-11-29-production-hardening-design.md`, Milestone 6, plus the node-location bullet of Milestone 4.

**Plan order (re-sequenced by the user on 2026-12-04):**
- Plan 3: console (M6, this plan)
- Plan 4: guarantees, chaos and bench (M7), in `2026-12-04-plan4-guarantees-chaos.md`
- Plan 5: topology and latency-aware placement (M4), which carries `2026-12-03-plan2-followups.md` "Carry into Plan 3" items
- Plan 6: observability and mTLS (M5)
- Plan 7: deploy and docs (M8)

## Global Constraints

**Carried from Plans 1–2 (do not revisit)**
- Module path `github.com/satyam709/distributed-fs`.
- Regenerate protos with `buf generate`; never hand-edit `*.pb.go`. `buf lint` and `buf format --diff --exit-code` stay clean. Proto changes are additive only.
- FSM `Apply` stays deterministic: timestamps travel in payloads.
  - This plan adds no command type; it only extends the register payloads. The next free command number stays 19.
- FSM rejections are sentinel errors mapped in `metadata/server/handler.go` `proposeErrorCode`, never `FailedPrecondition`, which clients treat as a leader redirect.
- Leader-only reads call `verifyLeader(ctx)` first (`metadata/server/metadata_handler.go:116`). That is how a follower redirects a caller.
- Leader-local state (the watcher's `LastSeen`, scheduler queues) is read only on the leader.
- `StorageNode.Stop()` does not deregister.

**Location (exact)**
- Env vars: `DFS_ZONE`, `DFS_REGION` and `DFS_GEO`.
  - They are read by both the storage and the metadata config.
  - JSON keys: `zone`, `region` and `geo`.
- `DFS_GEO` format is `"<lat>,<lon>"` in decimal degrees.
  - Whitespace around either number is allowed.
  - lat must be in [-90, 90] and lon in [-180, 180].
  - Anything else is a config validation error.
  - An empty value means no geo.
- Every location field is optional. A node without geo is listed as "unplaced" in the UI and never breaks the map.

**Console config (exact names and defaults)**

| Env var | Default | Validation |
|---|---|---|
| `CONSOLE_HTTP_ADDR` | `:8080` | — |
| `CONSOLE_METADATA_ADDRS` | required | comma-separated |
| `CONSOLE_ADMIN_PASSWORD_HASH` | required | a bcrypt hash; startup fails if missing or not a valid bcrypt hash |
| `CONSOLE_SESSION_TTL` | `12h` | > 0 |
| `CONSOLE_POLL_INTERVAL` | `2s` | > 0 |
| `CONSOLE_MAX_UPLOAD_BYTES` | `1073741824` (1 GiB) | > 0 |
| `CONSOLE_COOKIE_SECURE` | `false` | set `true` behind TLS |

- `dfs-console hash-password` reads a password from stdin and prints its bcrypt hash at cost 12.

**HTTP API (exact paths)**
- Every path except `POST /api/login` and the static assets needs a valid session. Without one the answer is 401 JSON `{"error":"unauthorized"}`.
- Every mutating request (`POST`, `DELETE`) must carry the header `X-DFS-Console: 1`, or it gets 403. Together with `SameSite=Strict` cookies, this is the CSRF defence.
- Errors are JSON `{"error":"<message>"}` with a matching status:
  - gRPC `NotFound` → 404
  - `InvalidArgument` → 400
  - `AlreadyExists` → 409
  - `Unavailable` and `DeadlineExceeded` → 503
  - anything else → 500
- The routes:
  - `POST /api/login` with body `{"password":"..."}` → 204 plus the cookie `dfs_session`. The cookie is HttpOnly, `SameSite=Strict`, `Path=/`, and Secure when configured.
  - `POST /api/logout` → 204. It clears the cookie.
  - `GET /api/session` → 204 when logged in.
  - `GET /api/cluster` → `ClusterStatus` as JSON. Use `protojson` with `EmitUnpopulated: true`, `UseProtoNames: true`.
  - `GET /api/repairs?status=&limit=` → `ListRepairJobs`. The limit defaults to 100, max 1000.
  - `GET /api/files?prefix=&after=&limit=` → `ListFiles`. The limit defaults to 50, max 500.
  - `GET /api/files/{id}/layout` → `FileLayout`.
  - `POST /api/files` (multipart, field `file`, optional field `name`) → 201 plus `UploadResult` JSON. A body over `CONSOLE_MAX_UPLOAD_BYTES` gets 413.
  - `GET /api/files/{id}/download` → the file bytes, with `Content-Disposition: attachment; filename="<base name>"`.
  - `DELETE /api/files/{id}` → 204.
  - `POST /api/nodes/{id}/drain` → 204. It calls `DeregisterNode`.
  - `GET /api/events` → SSE (see Task 4).
- Any other non-`/api/` path serves the SPA: the real file if it exists, else `index.html`.

**Gates.** Every task ends with all of these green:
- `make fmt-check`
- `golangci-lint run --build-tags=integration ./...` (v2.15.0)
- `go test -race -count=1 -short ./...`
- `go test -tags integration -race -count=1 -timeout 600s ./integration/...`
- `buf lint` for proto tasks
- From Task 6 on, also `make console-web-check`, which runs `npm ci && npm run lint && npm run typecheck && npm test -- --run && npm run build` in `console/web`.

**Commits**
- One commit per task, plus separate fix commits from review rounds.
- Conventional style, ending with the session attribution lines.
- Never push or merge.

## Review Focus

1. **The metadata leader changes while the console is open.** The poller must follow the new leader through `leaderclient` and keep streaming. The UI shows the new leader with no mass node death. Test: Task 4 `TestPoller_FollowsLeaderChange` (integration).
2. **A storage node has no geo, or the cluster has zero storage nodes.** `ClusterStatus` and the map still work. Unplaced nodes are listed beside the map. Tests: Task 2 `TestClusterStatus_NoStorageNodes`; Task 7 `chainArcs skips nodes without geo`.
3. **An SSE subscriber is slow, or disconnects.** The poller never blocks. A slow subscriber is dropped, and on reconnect it gets a fresh `snapshot`. Test: Task 4 `TestHub_SlowSubscriberDropped`.
4. **A browser upload is larger than the cap, is aborted mid-body, or has an empty file.**
   - Over the cap → 413, with nothing left in the DFS or in temp space.
   - Aborted → no temp file leaks.
   - Empty → it uploads (empty files are valid since Plan 2).
   - Tests: Task 5 `TestUpload_TooLarge413`, `TestUpload_AbortedBodyCleansTemp`, `TestUpload_EmptyFile`.
5. **The session is forged, expired or missing, or a mutating request has no `X-DFS-Console` header.**
   - Missing, forged or expired session → 401.
   - Mutating request without the header → 403.
   - Login is constant-time and the cookie carries no password material.
   - Tests: Task 3 `TestAuth_*`.

---

### Task 1: Node locations (storage and metadata)

**Files:**
- Create: `internal/topology/location.go` and `internal/topology/location_test.go`
- Modify:
  - `proto/metadata/v1/metadata.proto` (new `GeoPoint` and `Location` messages; `RegisterNodeRequest.location = 6`; `NodeInfo.location = 4`)
  - `metadata/fsm/types.go`, `metadata/fsm/commands.go` and `metadata/fsm/fsm.go` (the register handlers)
  - `metadata/server/node_handlers.go`
  - `metadata/config.go`, `metadata/app.go` (`registerInFSM`)
  - `storage/config.go`, `storage/service/register.go`
  - `docs/configuration.md`
- Test:
  - `internal/topology/location_test.go`
  - `metadata/fsm/fsm_nodehandlers_test.go`
  - `metadata/config_validate_test.go`
  - `storage/config_test.go`
  - `integration/meta_storage/location_test.go`

**Interfaces:**
- Produces `package topology`:
  - `type Geo struct{ Lat, Lon float64 }`
  - `type Location struct{ Zone, Region string; Geo *Geo }`
  - `func ParseGeo(s string) (*Geo, error)`: `""` → `nil, nil`
  - `func (l Location) ToProto() *pb_meta.Location`
  - `func FromProto(p *pb_meta.Location) Location`
- Proto: `message GeoPoint { double lat = 1; double lon = 2; }` and `message Location { string zone = 1; string region = 2; GeoPoint geo = 3; }`.
- FSM:
  - `NodeEntry` gains `Zone string`, `Region string` and `Geo *topology.Geo`, with JSON keys `zone`, `region` and `geo`.
  - `NodeEntry.Clone` must deep-copy `Geo`.
  - `MetadataNodeEntry` gains the same three fields.
  - `CommandRegisterNode` and `CommandRegisterMetadataNode` gain `Location topology.Location`, stored verbatim. A re-register overwrites the location.
- Config:
  - `metadata.NodeConfig.Location topology.Location`
  - storage config field `Location topology.Location`
  - Both are filled from `DFS_*` env or JSON, and validated with `ParseGeo`.

- [ ] **Step 1: Write the failing tests.**
  - `TestParseGeo`, table-driven:
    - `"28.61,77.21"` → {28.61, 77.21}
    - `" -33.9 , 151.2 "` ok
    - `""` → nil
    - errors: `"91,0"`, `"0,181"`, `"abc"`, `"1"`, `"1,2,3"`
  - `TestRegisterNode_StoresLocation`: FSM apply of a register with Zone `z1` and Geo {1,2}; then a re-register with Zone `z2` and nil Geo → `GetNode` shows `z2` and nil Geo.
  - `TestNodeEntryClone_DeepCopiesGeo`
  - `TestConfig_DFSGeoInvalid` for both the metadata and storage configs.
  - Integration `TestLocation_RegisteredNodeCarriesLocation`: start a cluster where storage node 0 has `DFS_GEO=12.5,77.5` and zone `blr` (via a new `testutil.WithStorageLocation(topology.Location)` option) → `FSM.GetNode(id)` returns them.
- [ ] **Step 2:** Run them and confirm they fail.
- [ ] **Step 3:** Implement the above.
  - Run `buf generate`.
  - `registerInFSM` sends `config.Location`.
- [ ] **Step 4:** All gates green.
- [ ] **Step 5:** Commit `feat(topology): node zone, region and geo location`.

### Task 2: AdminService on metadata

**Files:**
- Create:
  - `proto/metadata/v1/admin.proto` (package `metadata.v1`, `service AdminService`)
  - `metadata/server/admin_handler.go`, `metadata/server/admin_handler_test.go`
  - `integration/meta_storage/admin_test.go`
- Modify:
  - `metadata/server/server.go`: register `AdminService` on the same `grpc.Server`.
  - `metadata/fsm/fsm.go`: add `ChunkHealthCounts`.
  - `docs/metadata.md`: add an AdminService section.

**Interfaces:**
- Proto (exact):
  ```proto
  service AdminService {
    rpc ClusterStatus(ClusterStatusRequest) returns (ClusterStatusResponse);
    rpc ListRepairJobs(ListRepairJobsRequest) returns (ListRepairJobsResponse);
    rpc FileLayout(FileLayoutRequest) returns (FileLayoutResponse);
  }
  message ClusterStatusRequest {}
  message ClusterStatusResponse {
    RaftStatus raft = 1;
    repeated MetadataPeer metadata_nodes = 2;
    repeated StorageNodeStatus storage_nodes = 3;
    ChunkHealth chunk_health = 4;
    int32 replication_factor = 5;
    int32 min_write_replicas = 6;
    int64 generated_at_unix_ms = 7;
  }
  message RaftStatus { string leader_id = 1; uint64 term = 2; uint64 commit_index = 3; uint64 applied_index = 4; }
  message MetadataPeer { string node_id = 1; string raft_addr = 2; string grpc_addr = 3; bool leader = 4; string suffrage = 5; Location location = 6; }
  message StorageNodeStatus {
    string node_id = 1; string address = 2; string status = 3;
    uint64 free_space = 4; uint64 chunk_count = 5; Location location = 6;
    int64 last_heartbeat_unix_ms = 7; // 0 when the leader has not seen one
  }
  message ChunkHealth { int64 healthy = 1; int64 under_replicated = 2; int64 lost = 3; int64 allocated = 4; int64 deleting = 5; }
  message ListRepairJobsRequest { string status = 1; int32 limit = 2; }
  message ListRepairJobsResponse { repeated RepairJobInfo jobs = 1; }
  message RepairJobInfo {
    string job_id = 1; string chunk_id = 2; string source_node_id = 3; string target_node_id = 4;
    string status = 5; uint64 attempts = 6; string error = 7;
    int64 created_at_unix_ms = 8; int64 updated_at_unix_ms = 9;
  }
  message FileLayoutRequest { string file_id = 1; string file_name = 2; } // exactly one set
  message FileLayoutResponse { FileInfo file = 1; repeated ChunkLayout chunks = 2; }
  message ChunkLayout { string chunk_id = 1; int32 index = 2; int64 size = 3; string status = 4; repeated ReplicaInfo replicas = 5; }
  message ReplicaInfo { string node_id = 1; string address = 2; string node_status = 3; Location location = 4; }
  ```
- `func (f *MetadataFSM) ChunkHealthCounts(rf int) ChunkHealth`, where `type ChunkHealth struct{ Healthy, UnderReplicated, Lost, Allocated, Deleting int64 }`. Classification, per chunk:
  - `allocated` and `deleting` → their own buckets.
  - `lost`, or complete with 0 serving replicas (`NodeStatus.Serves()`) → Lost.
  - complete with 1 ≤ serving < rf → UnderReplicated.
  - otherwise → Healthy.
- The handler takes `*HandlerDeps`. Every RPC calls `verifyLeader` first.
  - **`ClusterStatus`:**
    - The leader ID and term come from `raft.Stats()`; commit and applied index from `Raft.CommitIndex()` and `AppliedIndex()`.
    - Peers come from `Raft.GetConfiguration()`, joined with `MetadataNodeEntry` by raft address.
    - Storage nodes come from `FSM.GetAllNodes()`, sorted by node ID, with `Watcher.LastSeen`.
  - **`ListRepairJobs`:**
    - Status `""` means all statuses.
    - Results are sorted newest first by `UpdatedAt`.
    - Limit ≤ 0 → 100; any limit is capped at 1000.
  - **`FileLayout`:**
    - Replicas are listed in `ChunkRecord.Replicas` order. That is the order the client confirmed, which is the chain order; document it as such.
    - Both or neither of `file_id` and `file_name` set → InvalidArgument.
    - Unknown file → NotFound.
    - A file of any status is returned, including `creating`.

- [ ] **Step 1: Write the failing tests.**
  - Unit: `TestChunkHealthCounts`. Build an FSM with one chunk in each class and RF=3, then assert each bucket.
  - Integration (`admin_test.go`, 3-storage cluster):
    - `TestClusterStatus_ReportsLeaderNodesAndHealth`: upload one file; then `raft.leader_id` is non-empty, 3 storage nodes are alive, and `chunk_health.healthy` equals the file's chunk count after repair converges to RF.
    - `TestClusterStatus_NoStorageNodes`: a metadata-only cluster → OK, 0 storage nodes, all-zero health.
    - `TestClusterStatus_FollowerRedirects`: on a 3-metadata cluster, a call to a follower through `leaderclient` succeeds.
    - `TestFileLayout_ByNameAndID`: chunks are in index order and each has ≥ W replicas carrying locations.
    - `TestFileLayout_InvalidArgument`
    - `TestListRepairJobs_AfterNodeKill`: stop a storage node; within `FastLiveness` deadlines a job appears with status `pending` or `in-progress` or `done`.
- [ ] **Step 2:** Run them and confirm they fail.
- [ ] **Step 3:** Implement, and run `buf generate`.
- [ ] **Step 4:** All gates green.
- [ ] **Step 5:** Commit `feat(metadata): AdminService for cluster status, repairs and file layout`.

### Task 3: Console backend: config, auth and read API

**Files:**
- Create:
  - `console/config.go`
  - `console/auth.go`
  - `console/api.go`: router, read handlers, error mapping
  - `console/admin.go`: the `Backend` interface and its gRPC implementation
  - `console/cmd/dfs-console/main.go`: `serve` (default) and `hash-password` subcommands, using cobra like the other binaries
  - tests: `console/config_test.go`, `console/auth_test.go`, `console/api_test.go`
- Modify: `go.mod` (add `golang.org/x/crypto`); `Makefile` (`build-console`, which `build-all` includes; output `bin/dfs-console`).

**Interfaces:**
- `type Config struct{ HTTPAddr string; MetadataAddrs []string; AdminPasswordHash []byte; SessionTTL, PollInterval time.Duration; MaxUploadBytes int64; CookieSecure bool }`
  - `func LoadConfig() (Config, error)` reads env.
  - `func (c Config) Validate() error`
- ```go
  type Backend interface {
      ClusterStatus(ctx context.Context) (*pb_meta.ClusterStatusResponse, error)
      ListRepairJobs(ctx context.Context, status string, limit int32) (*pb_meta.ListRepairJobsResponse, error)
      FileLayout(ctx context.Context, fileID string) (*pb_meta.FileLayoutResponse, error)
      ListFiles(ctx context.Context, prefix, after string, limit int32) (*pb_meta.ListFilesResponse, error)
      DrainNode(ctx context.Context, nodeID string) error
  }
  ```
  - `func NewGRPCBackend(ctx context.Context, metaAddrs []string) (*GRPCBackend, error)` is built on `internal/leaderclient` (it implements `grpc.ClientConnInterface`) plus `Close() error`.
- Sessions:
  - `type Sessions struct` with `func NewSessions(ttl time.Duration, now func() time.Time) *Sessions`.
  - The cookie value is `base64url(expiryUnix) + "." + base64url(HMAC-SHA256(key, expiryUnix))`.
  - The key is 32 random bytes per process, so a restart logs everyone out (accepted).
  - `func (s *Sessions) Issue() http.Cookie` and `func (s *Sessions) Valid(r *http.Request) bool`.
  - Comparison uses `hmac.Equal`.
- `func NewServer(cfg Config, b Backend, files FileOps, static fs.FS) http.Handler`. `FileOps` is defined in Task 5. Here pass `nil` and do not register the file routes when it is nil.
- Login checks the password with `bcrypt.CompareHashAndPassword`. On failure it sleeps 500 ms and returns 401.

- [ ] **Step 1: Write the failing tests** with a fake `Backend` and `httptest`:
  - `TestConfig_Defaults`, `TestConfig_RejectsBadHash`, `TestConfig_RequiresMetadataAddrs`
  - Auth:
    - `TestAuth_LoginIssuesCookie`
    - `TestAuth_WrongPassword401`
    - `TestAuth_MissingCookie401`
    - `TestAuth_ForgedCookie401` (a flipped MAC byte)
    - `TestAuth_ExpiredCookie401` (inject `now`)
    - `TestAuth_MutationWithoutHeader403`
    - `TestAuth_LogoutClearsCookie`
  - API:
    - `TestAPI_ClusterJSONUsesProtoNames`: the body has `"storage_nodes"` and `"chunk_health"`.
    - `TestAPI_ErrorMapping`: NotFound→404, InvalidArgument→400, AlreadyExists→409, Unavailable→503, Internal→500.
    - `TestAPI_LimitsClamped`: limit=99999 → the backend sees 1000 for repairs and 500 for files.
    - `TestAPI_SPAFallback`: `/files/abc` serves `index.html`; `/api/nope` → 404 JSON.
  - `TestHashPassword_RoundTrip`
- [ ] **Step 2:** Run them and confirm they fail.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** All gates green.
- [ ] **Step 5:** Commit `feat(console): config, session auth and read API`.

### Task 4: Live events: poller, diff and SSE hub

**Files:**
- Create:
  - `console/events.go`: `Event`, `Diff`
  - `console/hub.go`: poller and subscribers
  - `console/events_test.go`, `console/hub_test.go`
  - `integration/console/console_test.go` (integration tag)
- Modify: `console/api.go` (`GET /api/events`); `console/cmd/dfs-console/main.go` (start the poller).

**Interfaces:**
- `type Event struct{ Type string \`json:"type"\`; At int64 \`json:"at_unix_ms"\`; Data map[string]any \`json:"data"\` }`
- The `Type` values, exactly, with their `Data` keys:

  | Type | Data keys |
  |---|---|
  | `node_added` | `node_id` |
  | `node_removed` | `node_id` |
  | `node_status_changed` | `node_id`, `from`, `to` |
  | `leader_changed` | `from`, `to`, `term` |
  | `repair_started` | `job_id`, `chunk_id`, `source_node_id`, `target_node_id` |
  | `repair_finished` | the same as `repair_started`, plus `status` (`done` or `abandoned` only: `failed` is retried, emits nothing, and the retry emits `repair_started` again; R4 amendment) |
  | `health_changed` | `healthy`, `under_replicated`, `lost` |

  R25 amendment: besides these feed events, a poll whose snapshot differs from the previous one (ignoring `generated_at_unix_ms`) sends an SSE `cluster` frame carrying the full snapshot in the snapshot frame's encoding. The snapshot and `cluster` frames also carry `backend_available` (I-3).

- `func Diff(prev, next *Snapshot) []Event`
  - `type Snapshot struct{ Cluster *pb_meta.ClusterStatusResponse; Repairs []*pb_meta.RepairJobInfo }`
  - A nil `prev` yields no events.
  - Output order is deterministic: nodes sorted by ID, then leader, then repairs by job ID, then health.
- `type Hub struct`:
  - `func NewHub(b Backend, interval time.Duration, logger *logging.CLogger) *Hub`
  - `Run(ctx)`: polls `ClusterStatus` and `ListRepairJobs("", 200)`.
  - `Subscribe() (snapshot *Snapshot, ch <-chan Event, cancel func())`
- Each subscriber channel buffers 64 events.
  - A full channel means the subscriber is dropped and its channel closed.
  - The SSE handler then ends the response, and the browser's `EventSource` reconnects and gets a fresh snapshot.
- A poll error is published once as `{"type":"backend_unavailable"}`; a later success publishes `backend_recovered`.
- The SSE wire format:
  - The first frame is `event: snapshot` with `data:` holding the snapshot as JSON (protojson for the cluster part).
  - Each event is one `event: <type>` frame.
  - A `: ping` comment goes out every 15 s.
  - Headers: `Content-Type: text/event-stream`, `Cache-Control: no-cache`.

- [ ] **Step 1: Write the failing tests:**
  - `TestDiff_NodeStatusAndLeader`
  - `TestDiff_RepairLifecycle`: absent → pending gives no event; → in-progress gives `repair_started`; → done gives `repair_finished`.
  - `TestDiff_NilPrevNoEvents`
  - `TestDiff_DeterministicOrder`
  - `TestHub_SlowSubscriberDropped`: never read; after 65 events the channel is closed and the poll loop keeps running.
  - `TestHub_BackendUnavailableOnce`
  - `TestSSE_FirstFrameIsSnapshot`
  - Integration:
    - `TestPoller_FollowsLeaderChange`: on a 3-metadata, 3-storage cluster with the console server in-process, kill the leader. Within 30 s the SSE stream yields `leader_changed`, and no `node_status_changed` to `dead` arrives for live nodes.
    - `TestPoller_NodeDeathEvent`: stop a storage node → `node_status_changed` with `to` set to `suspect` or `dead`.
- [ ] **Step 2:** Run them and confirm they fail.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** All gates green.
- [ ] **Step 5:** Commit `feat(console): live cluster events over SSE`.

### Task 5: Console file operations and node drain

**Files:**
- Create: `console/files.go`, `console/files_test.go`
- Modify: `console/api.go`; `console/cmd/dfs-console/main.go` (build the `dfsclient.Client`); `integration/console/console_test.go`.

**Interfaces:**
- ```go
  type FileOps interface {
      Upload(ctx context.Context, r io.Reader, size int64, name string) (*dfsclient.UploadResult, error)
      Download(ctx context.Context, fileID string, w io.WriterAt) (name string, size int64, err error)
      Delete(ctx context.Context, fileID string) error
  }
  ```
  `func NewSDKFileOps(c *dfsclient.Client, tempDir string) FileOps`
- **Upload:**
  - Stream the multipart `file` part to a temp file in `os.TempDir()` (pattern `dfs-console-upload-*`), counting bytes against `MaxUploadBytes`; wrap the body in `http.MaxBytesReader`.
  - Then call `dfsclient.UploadReader` on the temp file.
  - The temp file is removed on every path.
  - The name defaults to the part's file name, through `filepath.Base`. An empty or `.` name → 400.
- **Download:**
  - Look up the file name through `Backend.FileLayout`.
  - Call `dfsclient.Download` into a temp path, `http.ServeContent` it, then remove it.
  - The SDK writes atomically and verifies SHA-256, so a failed download sends no partial body; the handler answers 502 JSON.
- **Drain:** `Backend.DrainNode` → `DeregisterNode`.

- [ ] **Step 1: Write the failing tests** with fake `FileOps` and `Backend`:
  - `TestUpload_StreamsToSDK`
  - `TestUpload_TooLarge413`: nothing reaches `FileOps`, and the temp dir is empty afterwards.
  - `TestUpload_AbortedBodyCleansTemp`: a reader that errors mid-body → 400, with the temp dir empty.
  - `TestUpload_EmptyFile`: size 0 reaches the SDK.
  - `TestUpload_RejectsDotName`
  - `TestDownload_SetsAttachmentHeader`
  - `TestDownload_FailureIs502NoBody`
  - `TestDelete_204`
  - `TestDrain_CallsBackend`
  - Integration `TestConsole_UploadDownloadDeleteRoundTrip`: a 3 MiB random file through the HTTP API comes back byte-identical, then delete → `GET layout` returns 404.
- [ ] **Step 2:** Run them and confirm they fail.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** All gates green.
- [ ] **Step 5:** Commit `feat(console): upload, download, delete and drain`.

### Task 6: Frontend scaffold, embed, login and overview

**Files:**
- Create:
  - `console/web/` (Vite React TS: `package.json`, `package-lock.json`, `vite.config.ts`, `tsconfig.json`, `eslint.config.js`, `index.html`)
  - `console/web/src/main.tsx`, `src/App.tsx`, `src/api.ts`, `src/types.ts`, `src/store.ts`, `src/pages/Login.tsx`, `src/pages/Overview.tsx`, `src/theme.css`
  - `console/web/src/store.test.ts`
  - `console/static.go` (the `go:embed`)
  - `console/web/dist-placeholder/index.html`
- Modify:
  - `Makefile`: `console-web` runs `npm ci && npm run build` in `console/web`; `console-web-check` runs the full gate; `build-console` depends on `console-web`.
  - `.gitignore`: add `console/web/node_modules/` and `console/web/dist/`.

**Interfaces:**
- **Embed.**
  - `console/static.go` has `//go:embed all:web/dist-placeholder` and, under build tag `consoleweb`, `//go:embed all:web/dist`.
  - `func StaticFS() fs.FS` returns the real build when built with `-tags consoleweb`, otherwise the placeholder page. The placeholder says: "UI not built: run make build-console".
  - `make build-console` builds with `-tags consoleweb`.
  - This way, `go test ./...` and lint never need Node. Lint must also run once with `--build-tags=integration,consoleweb` after `make console-web`.
- **`src/types.ts`** mirrors the protojson field names (snake_case) of `ClusterStatusResponse`, `RepairJobInfo`, `FileLayoutResponse` and `FileInfo`, and the `Event` shape from Task 4.
- **`src/store.ts`:**
  - `export function reduce(state: ClusterState, msg: {type: "snapshot", snapshot: Snapshot} | Event): ClusterState`. It is pure.
  - `snapshot` replaces the state.
  - `node_status_changed` updates that node's status.
  - `leader_changed` updates `raft.leader_id` and `term`.
  - `repair_started` and `repair_finished` upsert a job.
  - `health_changed` replaces the counts.
  - Every event is appended to `recentEvents`, capped at the last 50.
  - `useCluster()` is a hook over `EventSource("/api/events")`.
- **`src/api.ts`:** fetch wrappers that always send `credentials: "same-origin"`, and send `X-DFS-Console: 1` on mutations. On 401 they route to `/login`.
- **Design direction** (there is no frontend-design skill on this machine, so follow this):
  - Dark slate background `#0f172a`, panels `#111c33`, text `#e2e8f0`.
  - Status colours:

    | Status | Colour |
    |---|---|
    | alive | `#22c55e` |
    | suspect | `#f59e0b` |
    | dead | `#ef4444` |
    | draining | `#38bdf8` |
    | metadata | `#a78bfa` |

  - System font stack, tabular numerals for figures.
  - A left nav: Map, Overview, Files, Nodes, Repairs.
  - Responsive down to a 390 px-wide phone, where the nav collapses to a bottom bar.
- **Overview page:** leader and term, capacity (sum of free space), health counts as stat tiles, the replication factor and W, and the recent-events list.

- [ ] **Step 1: Write the failing tests** (Vitest, `store.test.ts`):
  - `snapshot replaces state`
  - `node_status_changed updates one node`
  - `leader_changed sets leader and term`
  - `repair events upsert by job_id`
  - `recentEvents capped at 50`
- [ ] **Step 2:** `npm test -- --run` fails.
- [ ] **Step 3:** Scaffold and implement. Pin exact dependency versions in `package.json`; commit `package-lock.json`.
- [ ] **Step 4:** Check:
  - `make console-web-check` is green.
  - `make build-console` serves the UI. Start it against a `testutil`-free local run, or just check that `curl /` returns the built `index.html`.
  - The Go gates are green.
- [ ] **Step 5:** Commit `feat(console): web UI scaffold, login and overview`.

### Task 7: Map page

**Files:**
- Create:
  - `console/web/src/pages/Map.tsx`
  - `console/web/src/map/geo.ts`, `console/web/src/map/geo.test.ts`
  - `console/web/src/map/WorldMap.tsx`
- Modify: `console/web/package.json` (add `d3-geo`, `topojson-client`, `world-atlas`, and their `@types`).

**Interfaces:**
- **`geo.ts`** (pure):
  - `type Pin = {id: string; kind: "storage" | "metadata"; status: string; leader: boolean; lon: number; lat: number}`
  - `export function pins(c: ClusterStatus): {placed: Pin[]; unplaced: {id: string; kind: string}[]}`
  - `export function chainArcs(layout: FileLayoutResponse, c: ClusterStatus, chunkIndex: number): Array<[[number, number], [number, number]]>` gives consecutive replica pairs, in chain order, as `[lon, lat]` pairs. It skips any hop whose endpoint has no geo.
  - `export function repairArcs(jobs: RepairJobInfo[], c: ClusterStatus): Array<{jobId: string; from: [number, number]; to: [number, number]}>` covers jobs whose status is `in-progress`, and only when both nodes have geo.
- **Rendering:**
  - Use `geoNaturalEarth1` fitted to the SVG, with the `world-atlas/countries-110m.json` land shapes imported as a module, so nothing is fetched at runtime.
  - Arcs follow great circles: a `LineString` rendered through `geoPath`.
  - Pins are coloured by status.
  - Metadata nodes use a diamond glyph, and the leader has a ring.
  - Dead pins pulse with a CSS keyframe.
  - Repair arcs animate with a moving `stroke-dashoffset`.
  - A side panel holds:
    - a file picker, which searches `/api/files?prefix=`
    - a chunk stepper (prev/next, "chunk i of n")
    - the unplaced-nodes list
  - Hovering a pin shows its ID, address, zone/region, status and last heartbeat.

- [ ] **Step 1: Write the failing tests** (Vitest):
  - `pins splits placed and unplaced`
  - `pins marks the leader`
  - `chainArcs follows replica order`
  - `chainArcs skips nodes without geo`
  - `repairArcs only in-progress`
- [ ] **Step 2:** The tests fail.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** `make console-web-check` green; Go gates green.
- [ ] **Step 5:** Commit `feat(console): live world map with chunk chains and repairs`.

### Task 8: Files, Nodes and Repairs pages

**Files:**
- Create: `console/web/src/pages/Files.tsx`, `src/pages/FileDetail.tsx`, `src/pages/Nodes.tsx`, `src/pages/Repairs.tsx`, `src/format.ts`, `src/format.test.ts`

**Interfaces:**
- **`format.ts`:**
  - `bytes(n: number): string` uses 1024 steps and one decimal: `1536` → `"1.5 KiB"`, `0` → `"0 B"`.
  - `ago(unixMs: number, now: number): string` gives `"just now"` under 5 s, then `"12s ago"`, `"3m ago"`, `"2h ago"`. 0 → `"never"`.
- **Files:**
  - Prefix search, paged with `after`, 50 rows per page.
  - Upload uses a file input and shows progress via `XMLHttpRequest` upload events.
  - Each row has download and delete; delete asks for confirmation.
- **FileDetail:**
  - A chunk × replica grid, with rows = chunks and cells = replica node ID, zone and node-status colour.
  - Columns are numbered "hop 1..n".
  - It links to the map with the file selected (`/map?file=<id>`).
- **Nodes:**
  - A table with the status pill, address, zone/region, a disk bar (free space, with "capacity unknown" when free is 0), chunk count and last heartbeat.
  - The drain button asks for confirmation, then calls `POST /api/nodes/{id}/drain`.
- **Repairs:** a status filter and a jobs table, live-updated from the store.

- [ ] **Step 1: Write the failing tests:** `bytes formats`, `ago formats`, `ago never for zero`.
- [ ] **Step 2:** The tests fail.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** `make console-web-check` green; Go gates green.
- [ ] **Step 5:** Commit `feat(console): files, nodes and repairs pages`.

### Task 9: Run it: local cluster script, compose wiring and docs

**Files:**
- Create:
  - `scripts/local-cluster.sh`: native, no Docker
  - `console/Dockerfile`: multi-stage; a `node:24` stage builds the web UI, a `golang` stage builds with `-tags consoleweb`, and the runtime is distroless static nonroot with an exec-form entrypoint
  - `docs/console.md`
- Modify:
  - `scripts/run-cluster.sh`: a `-C|--console` flag adds a `console` service on port 8080. Each generated storage node gets a sample `DFS_ZONE`, `DFS_REGION` and `DFS_GEO` from a fixed list of 6 cities, cycling.
  - `README.md`: a console section; `docs/configuration.md`.

**Interfaces:**
- **`scripts/local-cluster.sh up|down|status`:**
  - It builds `bin/metadata`, `bin/storage` and `bin/dfs-console` (with the web UI).
  - It starts 1 metadata node and `N` storage nodes (`-s N`, default 3), using data dirs under `./.local-cluster/`.
  - Storage nodes get the same city list as the compose file: Bengaluru 12.97,77.59; Frankfurt 50.11,8.68; Virginia 38.03,-78.48; São Paulo -23.55,-46.63; Tokyo 35.68,139.69; Sydney -33.87,151.21.
  - The metadata node gets Mumbai 19.08,72.88.
  - Console password: from `CONSOLE_PASSWORD`, default `admin`, hashed with `dfs-console hash-password`.
  - PIDs go to `.local-cluster/pids`; `down` kills them, then removes the data dirs if `--wipe` is given.
  - Add `.local-cluster/` to `.gitignore`.
- **`docs/console.md`:**
  - running it (local script, compose, env table)
  - a page tour
  - the auth model and its limits: a single admin, sessions lost on restart, no TLS until Plan 6
  - the fact that replica order in `FileLayout` is chain order

- [ ] **Step 1:** `bash -n` both scripts.
- [ ] **Step 2: Smoke-check end to end** with `scripts/local-cluster.sh up`:
  - `curl` login.
  - `GET /api/cluster` shows 3 storage nodes with geo.
  - Upload a file through `POST /api/files`, download it back and `cmp` it.
  - Kill one storage PID, and `GET /api/events` shows `node_status_changed` within `DeadTimeout`.
  - `scripts/local-cluster.sh down --wipe`.
  - Record the transcript in the task report.
- [ ] **Step 3:** `scripts/run-cluster.sh -C` with no compose args generates `scripts/docker-compose.yml`, which contains a `console:` service and `DFS_GEO` lines (check with grep). Docker is not on the dev VM, so don't run compose.
- [ ] **Step 4:** All gates green.
- [ ] **Step 5:** Commit `feat(console): local cluster script, compose service and docs`.

---

## Finish
1. Run a whole-branch review on opus for this plan's range, then do a single fix wave and one scoped re-review.
2. Write `docs/superpowers/plans/2026-12-04-plan3-followups.md`. Deferred to the topology plan:
   - an RTT heatmap on the Nodes page
   - Prometheus-proxied throughput sparklines (Plan 6)
   - per-hop pipeline order recorded by the server, rather than inferred from commit order
3. Report to the user and continue to Plan 4 (`2026-12-04-plan4-guarantees-chaos.md`). Do not push or merge.
