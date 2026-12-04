# Metadata Node — Raft-Based Metadata Cluster

## Overview

The Metadata Node is the control plane of the distributed file system. A cluster of metadata nodes uses the **Raft consensus algorithm** (hashicorp/raft) to maintain a strongly consistent, replicated state machine. The metadata cluster tracks every file, chunk placement, registered storage node, and in-flight repair job in the system.

Only the Raft leader handles write operations. Followers redirect clients to the leader. All non-write reads can be served locally from the in-memory FSM.

---

## Configuration

### Config Loading Priority

1. **Defaults** — struct defaults applied first
2. **JSON file** — loaded if `METADATA_CONFIG` env var points to a valid path
3. **Environment variables** — `METADATA_*` prefixed vars override corresponding fields
4. **Validate** — configuration is validated for correctness

### Environment Variables

| Variable | Type | Default | Description |
|---|---|---|---|
| `METADATA_NODE_ID` | string | `node-1` | Unique node identifier |
| `METADATA_GRPC_ADDR` | string | `:4001` | gRPC listen address for clients and storage nodes |
| `METADATA_GRPC_ADVERTISE` | string | — | gRPC address followers hand out in leader redirects (Docker/NAT); defaults to the bound address, with an unspecified host replaced by the hostname |
| `METADATA_RAFT_ADDR` | string | `127.0.0.1:5001` | Raft internal communication address |
| `METADATA_RAFT_ADVERTISE` | string | — | Raft address advertised to peers (Docker/NAT) |
| `METADATA_RAFT_DIR` | string | `./data/metadata/raft` | Raft log and snapshot directory |
| `METADATA_PEER_ADDRS` | string | — | Comma-separated `nodeID:addr` pairs (e.g., `node-2:node-2:5002,node-3:node-3:5003`) |
| `METADATA_BOOTSTRAP` | bool | `false` | `true` for the first node in a new cluster |
| `METADATA_REPLICATION_FACTOR` | int | `3` | Target replica count per chunk (RF); at most 8, the maximum write chain length (`pipeline.MaxChainLength`) |
| `METADATA_MIN_WRITE_REPLICAS` | int | `2` | Write quorum W: the fewest nodes that must confirm a chunk before its first commit is accepted. Requires `1 ≤ W ≤ RF`; lowering RF to 1 therefore also requires setting this to 1 |
| `METADATA_SUSPECT_TIMEOUT` | duration | `10s` | Time without a heartbeat before a node is marked suspect (still serves, still counts toward RF) |
| `METADATA_DEAD_TIMEOUT` | duration | `30s` | Time without a heartbeat before a node is marked dead, its replicas evicted and re-replicated; also how long a draining node may go silent |
| `METADATA_WATCHER_INTERVAL` | duration | `5s` | NodeWatcher sweep frequency. Must satisfy watcher interval < suspect timeout < dead timeout |
| `METADATA_REPAIR_TICK_INTERVAL` | duration | `5s` | Repair scheduler tick period |
| `METADATA_REPAIR_JOB_TIMEOUT` | duration | `2m` | How long a dispatched repair job may go without a result before it is failed and retried |
| `METADATA_MAX_REPAIR_ATTEMPTS` | int | `8` | Failures after which a repair job is abandoned |
| `METADATA_REPAIR_RESCAN_INTERVAL` | duration | `60s` | Period of the full scan for under-replicated chunks |
| `METADATA_DONE_JOB_RETENTION` | duration | `1h` | How long finished and abandoned repair jobs are kept |
| `METADATA_UPLOAD_LEASE_TTL` | duration | `1h` | How long an uncommitted (`creating`) file may stay idle, with no chunk committed, before it is deleted as abandoned |
| `METADATA_GC_INTERVAL` | duration | `30s` | Period of the abandoned-upload collector |
| `METADATA_DELETE_BATCH_LIMIT` | int | `1000` | Most chunk deletions one heartbeat response carries |
| `METADATA_HEARTBEAT_TIMEOUT` | duration | `1s` | Raft heartbeat interval |
| `METADATA_ELECTION_TIMEOUT` | duration | `5s` | Raft election timeout |
| `METADATA_SNAPSHOT_INTERVAL` | duration | `30s` | Snapshot check interval |
| `METADATA_SNAPSHOT_THRESHOLD` | uint64 | `8192` | Log entries before triggering snapshot |
| `METADATA_SNAPSHOT_RETAIN` | int | `2` | Snapshots to retain on disk |
| `METADATA_CONFIG` | string | — | Path to JSON config file |

### JSON Config Example

```json
{
  "node_id": "node-1",
  "grpc_addr": ":4001",
  "raft_addr": "127.0.0.1:5001",
  "raft_advertise": "node-1:5001",
  "raft_dir": "./data/metadata/raft",
  "peer_addrs": {
    "node-2": "node-2:5002",
    "node-3": "node-3:5003"
  },
  "bootstrap": true,
  "replication_factor": 3,
  "min_write_replicas": 2,
  "suspect_timeout": "10s",
  "dead_timeout": "30s",
  "watcher_interval": "5s",
  "heartbeat_timeout": "1s",
  "election_timeout": "5s",
  "snapshot_interval": "30s",
  "snapshot_threshold": 8192,
  "snapshot_retain": 2,
  "grpc_advertise": "node-1:4001",
  "repair_tick_interval": "5s",
  "repair_job_timeout": "2m",
  "max_repair_attempts": 8,
  "repair_rescan_interval": "60s",
  "done_job_retention": "1h",
  "upload_lease_ttl": "1h",
  "gc_interval": "30s",
  "delete_batch_limit": 1000
}
```

The liveness, repair and garbage-collection settings must all be positive; the node refuses to start otherwise. `min_write_replicas` must satisfy `1 ≤ min_write_replicas ≤ replication_factor`.

### Write Quorum (W) and Replication Factor (RF)

Chunks are written by the client through a `WriteChunk` pipeline of up to
RF storage nodes (see [storage.md](storage.md#write-path-the-writechunk-pipeline)
and [client.md](client.md#upload-recovery-loop-and-the-w-rule)). Metadata
enforces the quorum at both ends:

- **Placement** (`CreateFile`): each chunk gets a pipeline of up to RF live
  nodes, most free space first. Fewer than RF is accepted as long as at
  least W nodes are available; otherwise `CreateFile` fails with
  `ResourceExhausted`. The response carries W and RF.
- **Commit** (`CommitChunk`): the first commit of a chunk must name at
  least W confirmed, registered nodes, or the FSM rejects it
  (`ErrTooFewReplicas` → `ResourceExhausted`, which the client treats as a
  failed attempt and retries). A chunk committed on fewer than RF nodes is
  queued for repair immediately, and repair tops it up to RF.
- **Node replacement** (`ReplacePipelineNode`): see the method table.

---

## Architecture

```
┌────────────────────────────────────────────────────────────┐
│                     MetadataApp (app.go)                    │
│  Orchestrates lifecycle: Start → serve → Stop              │
├────────────────────────────────────────────────────────────┤
│                                                             │
│  ┌──────────┐   ┌──────────────┐   ┌───────────────────┐  │
│  │ RaftNode │   │ MetadataFSM  │   │ NodeWatcher       │  │
│  │(raft.go) │◄──│ (fsm/fsm.go) │   │ (watcher/)        │  │
│  │          │   │              │   │ leader-only sweep │  │
│  │hashicorp │   │ FileIndex    │   └────────┬──────────┘  │
│  │ /raft    │   │ ChunkRegistry│            │             │
│  └────┬─────┘   │ NodeRegistry │   ┌────────▼──────────┐  │
│       │         │ RepairJobs   │   │ RepairScheduler   │  │
│       │         └──────┬───────┘   │ (scheduler/)      │  │
│       │                │           │ leader-only       │  │
│  ┌────▼─────┐   ┌──────▼───────┐   │ creates repair    │  │
│  │ BoltStore│   │ Placement    │   │ jobs for under-   │  │
│  │(store/)  │   │ Strategy     │   │ replicated chunks │  │
│  │BoltDB    │   │(placement/)  │   └────────┬──────────┘  │
│  │log+stable│   │ SelectNodes  │            │             │
│  └──────────┘   └──────────────┘   ┌────────▼──────────┐  │
│                                    │ Reconciler        │  │
│  ┌──────────────────────────────┐  │ (reconcile/)      │  │
│  │        gRPC Server           │  │ handles node      │  │
│  │  (server/server.go)          │  │ restarts + stale  │  │
│  │  File / Chunk / Node /       │  │ replica eviction  │  │
│  │  Repair handlers             │  └───────────────────┘  │
│  └──────────────────────────────┘                          │
└────────────────────────────────────────────────────────────┘
```

### External Connections

```
Clients ──────► gRPC :4001 (CreateFile, StatFile, CommitChunk, ReplacePipelineNode, CommitFile, ...)
Storage Nodes ► gRPC :4001 (RegisterNode, Heartbeat, ReportCorruption, ReportRepairResult)
Peers ◄───────► Raft :5001 (log replication, leader election)
```

---

## FSM — Finite State Machine

The Metadata FSM (`fsm/fsm.go`) is the Raft state machine. Every mutation goes through `MetadataFSM.Apply(log)` on every node in the cluster.

### State Registers

| Register | Stores |
|---|---|
| FileIndex | file_id → FileRecord (name, size, chunk list, status) |
| ChunkRegistry | chunk_id → ChunkRecord (size, checksum, replica nodes) |
| NodeRegistry | node_id → NodeEntry (address, status, free space, last seen) |
| RepairJobRegistry | job_id → RepairJob (chunk_id, source, target, status) |

### Key Invariants

- Only leader proposes commands to Raft (followers only apply)
- `Apply()` never fails — validation happens before propose
- `LastSeen` never goes through Raft (too frequent — only death decisions are committed)
- Canonical replica list in FSM is source of truth; nodes conform to it
- `Apply()` is deterministic — no `time.Now()` or random inside

---

## Startup Sequence

1. Load configuration (defaults → JSON → env vars → validate)
2. Create Raft transport and BoltDB log/stable stores
3. If `Bootstrap == true`: create cluster with single voter (this node)
4. If joining: contact peers and request voting membership
5. Start Raft node — leader election if needed
6. Apply any committed-but-unapplied logs to FSM
7. Start gRPC server on `GRPCAddr`
8. Start the leader-local components (NodeWatcher, RepairScheduler, upload garbage collector, block-report worker). They act only while this node is a leader whose FSM has caught up: on every leadership gain a Raft barrier is applied first (`metadata/leadership`), then the node re-registers its gRPC address
9. Node ready for client requests

---

## Leader Election and Failover

| Event | Behavior |
|---|---|
| Leader heartbeat | Sent every `HeartbeatTimeout` (1s) to followers |
| Follower timeout | Starts election after `ElectionTimeout` (5s) |
| Leader failure | New leader elected within ~5-10s |
| Client redirect | Follower returns leader address in gRPC error detail |
| Watcher/Scheduler/GC | Act only on a leader whose FSM has applied every earlier entry (a Raft barrier per term); idle otherwise |

The `raft.LeaderCh()` channel is watched in a goroutine to detect leadership changes.

---

## Failure Detection — NodeWatcher

Runs on the Raft leader only. Sweeps the NodeRegistry at `WatcherInterval` (default 5s):

- **Alive → Suspect**: `now - LastSeen > SuspectTimeout` (10s)
- **Suspect → Dead**: `now - LastSeen > DeadTimeout` (30s)
- **Dead → triggers repair**: all chunks on the dead node are scanned; under-replicated chunks get repair jobs

---

## Repair Scheduling

Runs on the Raft leader only. Triggered when a node is marked dead, when a
chunk is committed with fewer than RF replicas (a write that met only the
quorum W), when a corrupt replica is reported, and by the periodic rescan.

1. Scan all chunks that had a replica on the dead node (or take the chunk that triggered the request)
2. For each chunk below `ReplicationFactor`, pick a source node (live replica) and a target node (PlacementStrategy — most free space)
3. Create RepairJob via Raft command
4. Piggyback repair instruction on next heartbeat response to the source node
5. Source node copies the chunk to the target node as a one-node `WriteChunk` pipeline
6. Source reports the result, echoing the target and dispatch token; metadata credits only a report for the job's current target and dispatch

### Piggyback Delivery

Repair jobs are piggybacked on heartbeat responses — metadata never opens connections to storage nodes for routine work.

---

## Reconciliation

Storage nodes send block reports: incrementally on every heartbeat (`added_chunk_ids`, `removed_chunk_ids`), and in full (`full_report`, `all_chunk_ids`, `report_time_unix_ms`) periodically, when the heartbeat response sets `request_full_report` (no full report from the node has reached the current leader yet, the node was revived from dead, or its queued reports overflowed; set on every response until a full report arrives), and on `RegisterNode` (`chunk_ids`). The RPC handlers only queue a report; a leader-local worker (`metadata/reconcile/`) applies the queued reports in order per node (a full report supersedes the node's older queued ones) with these rules:

| Reported chunk | Action |
|---|---|
| Unknown, or of a deleted file | Node deletes it |
| Complete, node not listed | Deleted if the chunk's alive replicas already meet the replication factor; listed again if the node is alive and the chunk is under-replicated; otherwise kept unlisted |
| Allocated (upload in flight) | Ignored |
| Lost | Listed again and marked complete (alive, suspect or draining node), then re-replicated |

A chunk the node reports removed, or that a full report lacks while the FSM lists it on the node, is evicted from the node and repaired. A full report only evicts chunks committed before `report_time_unix_ms` (clamped to the time the leader received it, against storage clocks running ahead), so a chunk committed while the report was in flight is kept.

Deletes go back on a later heartbeat response's `delete_chunk_ids`, each checked against the rules again just before it is sent, so a copy that has become needed meanwhile is kept; metadata never dials storage nodes. A node's pending deletes are dropped by its next full report and when it is found dead. Queued reports and deletes are dropped when leadership changes, and a new leader asks each node for a full report until one arrives. The FSM is always the source of truth.

---

## gRPC Service Methods (MetadataService)

| Method | Caller | Description |
|---|---|---|
| `CreateFile` | Client | Create file with chunk list; return a write pipeline (up to RF nodes, at least W) per chunk, plus W and RF |
| `GetFile` | Client | Return file metadata + chunk list with live node addresses |
| `DeleteFile` | Client | Delete file, enqueue eviction for all chunk replicas. Idempotent: an already-deleted or unknown ID succeeds |
| `ListFiles` | Client | List files with optional prefix filter |
| `CommitFile` | Client | Mark file as complete |
| `CommitChunk` | Client | Record the nodes that confirmed a chunk's write (≥ W on the first commit) with its checksum and size; queue repair if below RF |
| `ReplacePipelineNode` | Client | For a chunk of a file still being uploaded, pick up to `count` live nodes (RF when `count` ≤ 0, never more than RF), excluding the given node IDs, so the client can rebuild a pipeline after node failures. Proposes nothing. Returns W and RF too. `ResourceExhausted` when no node is available, `NotFound` when the chunk or upload is gone, `InvalidArgument` when the chunk belongs to another file |
| `GetChunkLocations` | Client | Return live node addresses for a chunk |
| `ReportCorruption` | Storage node | Remove node from replica list, trigger repair |
| `RegisterNode` | Storage node | Register or re-register node with inventory |
| `DeregisterNode` | Storage node | Mark node draining, trigger repair for its chunks |
| `Heartbeat` | Storage node | Update last seen time; return piggybacked repair jobs |
| `ReportRepairResult` | Storage node | Report repair job outcome |

## gRPC Service Methods (AdminService)

`AdminService` (`proto/metadata/v1/admin.proto`) is served on the same gRPC
port as `MetadataService`. It is read-only and meant for operators and the
web console. Every RPC is a leader-only read: it calls `verifyLeader` first,
so a follower answers with the usual `FailedPrecondition` redirect and
`leaderclient` follows it.

| Method | Description |
|---|---|
| `ClusterStatus` | Raft leader ID, term, commit and applied index; the members of the raft configuration (suffrage, leader flag, and the gRPC address and location they registered, empty until they do); every storage node sorted by ID, with status, free space, chunk count, location and the leader's last heartbeat time (`0` when this leader has not seen one); the chunk health counts; RF, W and the generation time |
| `ListRepairJobs` | Repair jobs with the given status (`pending`, `in-progress`, `done`, `failed`, `abandoned`; empty for all, anything else is `InvalidArgument`), newest first by update time. `limit` ≤ 0 means 100; it is capped at 1000 |
| `FileLayout` | A file of any status (including `creating`), by `file_id` or by `file_name` (exactly one, else `InvalidArgument`; unknown is `NotFound`), with each chunk in index order and its replicas' node address, status and location. Replicas are listed in the order the client confirmed them at commit, which is the write chain order; replicas added later by repair or block reports follow. A deleted file's purged chunks are omitted |

Chunk health classifies every chunk: `allocated` and `deleting` chunks have
their own buckets; a `lost` chunk, or a complete one with no replica on an
alive or suspect node, is lost; a complete chunk with fewer serving replicas
than RF is under-replicated; any other is healthy.

---

## Multi-Node Cluster Setup

### Node 1 (bootstrap)

```bash
export METADATA_NODE_ID=node-1
export METADATA_GRPC_ADDR=:4001
export METADATA_RAFT_ADDR=0.0.0.0:5001
export METADATA_RAFT_ADVERTISE=node-1:5001
export METADATA_RAFT_DIR=./data/metadata/raft
export METADATA_PEER_ADDRS="node-2:node-2:5002,node-3:node-3:5003"
export METADATA_BOOTSTRAP=true
export METADATA_REPLICATION_FACTOR=3
```

### Node 2

```bash
export METADATA_NODE_ID=node-2
export METADATA_GRPC_ADDR=:4002
export METADATA_RAFT_ADDR=0.0.0.0:5002
export METADATA_RAFT_ADVERTISE=node-2:5002
export METADATA_RAFT_DIR=./data/metadata/raft
export METADATA_PEER_ADDRS="node-1:node-1:5001,node-3:node-3:5003"
export METADATA_BOOTSTRAP=false
```

### Node 3

```bash
export METADATA_NODE_ID=node-3
export METADATA_GRPC_ADDR=:4003
export METADATA_RAFT_ADDR=0.0.0.0:5003
export METADATA_RAFT_ADVERTISE=node-3:5003
export METADATA_RAFT_DIR=./data/metadata/raft
export METADATA_PEER_ADDRS="node-1:node-1:5001,node-2:node-2:5002"
export METADATA_BOOTSTRAP=false
```

**Start order:** node-1 first (bootstrap, forms cluster solo), then node-2 and node-3 (join as voters, sync logs).

---

## Package Structure

| Package | Path | Responsibility |
|---|---|---|
| `main` | `metadata/cmd/main.go` | Entry point |
| `metadata` | `metadata/app.go` | `MetadataApp` root struct, Start/Stop |
| `metadata` | `metadata/config.go` | `NodeConfig` and loading |
| `metadata` | `metadata/raft.go` | `RaftNode` wrapper around hashicorp/raft |
| `fsm` | `metadata/fsm/fsm.go` | `MetadataFSM` — Apply, Snapshot, Restore |
| `fsm` | `metadata/fsm/commands.go` | All `MetadataCommand` types |
| `fsm` | `metadata/fsm/types.go` | `FileRecord`, `ChunkRecord`, `NodeEntry`, `RepairJob` |
| `placement` | `metadata/placement/strategy.go` | Node selection for chunk placement |
| `reconciler` | `metadata/reconcile/reconciler.go` | Block-report reconciliation |
| `scheduler` | `metadata/scheduler/repair_scheduler.go` | Repair job creation and dispatch |
| `leadership` | `metadata/leadership/readiness.go` | Gates leader-local work until a new leader's FSM has caught up |
| `server` | `metadata/server/server.go` | gRPC server setup |
| `server` | `metadata/server/handler.go` | Main handler with leader check |
| `server` | `metadata/server/file_handler.go` | File operations |
| `server` | `metadata/server/chunk_handlers.go` | Chunk operations |
| `server` | `metadata/server/node_handlers.go` | Node registration/heartbeat |
| `server` | `metadata/server/repair_handlers.go` | Repair reporting |
| `server` | `metadata/server/admin_handler.go` | AdminService: cluster status, repair jobs, file layout |
| `store` | `metadata/store/boltstore.go` | BoltDB Raft log/stable store |
| `watcher` | `metadata/watcher/node_watcher.go` | Heartbeat timeout detection |
