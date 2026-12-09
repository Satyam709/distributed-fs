# Storage Node

## Overview

The Storage Node is the data plane component of the distributed file system. It stores file chunks on disk, takes part in pipelined chain replication for durability (see [Write Path: the WriteChunk Pipeline](#write-path-the-writechunk-pipeline)), reports health to metadata nodes via heartbeats, and executes repair operations when instructed. Each storage node is identified by a persistent UUID and exposes one gRPC service, `StorageService`, used both by clients and by peer storage nodes: `WriteChunk` (pipelined writes and repair copies), `GetChunk`, `DeleteChunk` and `VerifyChunk`.

---

## Configuration

### Config Loading Priority

1. **Defaults** — struct defaults applied first
2. **JSON file** — loaded if `STORAGE_CONFIG` env var points to a valid path
3. **Environment variables** — `STORAGE_*` prefixed vars override corresponding fields
4. **Validate** — configuration is validated for correctness

### Environment Variables

| Variable | Type | Default | Description |
|---|---|---|---|
| `STORAGE_NODE_ID` | string | auto-generated UUID | Unique node identifier |
| `STORAGE_GRPC_ADDR` | string | `:4000` | gRPC listen address |
| `STORAGE_ADVERTISE_ADDR` | string | (empty) | Address advertised to metadata/peers for Docker/NAT |
| `STORAGE_METADATA_ADDRS` | string | `:3000` | Comma-separated metadata node addresses |
| `STORAGE_DATA_DIR` | string | `./data` | Root directory for chunk storage |
| `STORAGE_CAPACITY_BYTES` | uint64 | `0` | Maximum bytes of chunk data to store; `0` = limited only by filesystem free space |
| `STORAGE_REPLICATION_FACTOR` | int | `3` | Target replica count per chunk |
| `STORAGE_TIMEOUT` | duration | `120s` | General operation timeout |
| `STORAGE_HEARTBEAT_INTERVAL` | duration | `3s` | Interval between heartbeat messages; each heartbeat RPC may take one interval, but at least 2s and at most 10s |
| `STORAGE_FULL_BLOCK_REPORT_INTERVAL` | duration | `10m` | How often a heartbeat carries a full block report unprompted |
| `STORAGE_SHUTDOWN_TIMEOUT` | duration | `15s` | Time in-flight RPCs get to finish on shutdown before they are cancelled |
| `STORAGE_RPC_TIMEOUT` | duration | `10s` | Per-RPC call timeout |
| `STORAGE_RETRY_MAX_ATTEMPTS` | int | `5` | Maximum retry attempts |
| `STORAGE_RETRY_BASE_BACKOFF` | duration | `100ms` | Initial retry backoff |
| `STORAGE_RETRY_MAX_BACKOFF` | duration | `5s` | Maximum retry backoff |
| `STORAGE_PIPELINE_WINDOW` | int | `16` | Most WriteChunk packets a pipeline stage holds received but not yet acked upstream |
| `STORAGE_PIPELINE_ACK_TIMEOUT` | duration | `30s` | Base ack timeout of a pipeline stage: it waits `base + (d-1)*base/2` for a downstream ack (`d` downstream nodes), or `base` mid-chunk for the next upstream packet |
| `STORAGE_CONFIG` | string | — | Path to JSON config file |

### JSON Config Example

```json
{
  "grpc_addr": ":4000",
  "advertise_addr": "storage-1:4000",
  "metadata_addrs": ["metadata-1:4001"],
  "timeout": "120s",
  "heartbeat_interval": "3s",
  "full_block_report_interval": "10m",
  "shutdown_timeout": "15s",
  "data_dir": "/storage_node/data",
  "capacity_bytes": 0,
  "replication_factor": 3,
  "rpc_timeout": "10s",
  "retry_max_attempts": 5,
  "retry_base_backoff": "100ms",
  "retry_max_backoff": "5s",
  "pipeline_window": 16,
  "pipeline_ack_timeout": "30s"
}
```

---

## Architecture

```
┌──────────────────────────────────────────────────────────────┐
│                      Storage Node                            │
│                                                              │
│  ┌─────────────┐  ┌──────────────────┐  ┌────────────────┐   │
│  │ gRPC Server │  │ HeartbeatSender  │  │ ReplicationMgr │   │
│  │  (server/)  │  │  (service/)      │  │ (replication/) │   │
│  │ + pipeline  │  │                  │  │ repair copies  │   │
│  │   Stage     │  │                  │  │ over WriteChunk│   │
│  └──────┬──────┘  └────────┬─────────┘  └───────┬────────┘   │
│         │                  │                    │            │
│         │     ┌────────────┴──────────┐         │            │
│         │     │    MetaClient          │         │           │
│         │     │   (metaclient/)        │         │           │
│         │     └────────────┬──────────┘         │            │
│         │                  │                    │            │
│  ┌──────┴──────────────────┴────────────────────┴──────┐     │
│  │                 ChunkStore (store/)                  │    │
│  │  DiskChunkStore + BoltDB ChecksumIndex              │     │
│  └─────────────────────────────────────────────────────┘     │
│                                                              │
│  Disk Layout:                                                │
│  <DataDir>/node_id            (persisted UUID)               │
│  <DataDir>/xx/yy/chunk_id     (two-level sharded chunks)     │
│  <DataDir>/tmp/               (in-flight writes)             │
│  <DataDir>/checksum.db        (BoltDB checksum index)        │
└──────────────────────────────────────────────────────────────┘
```

---

## Startup Sequence

1. **Load configuration** — defaults → JSON file → environment variables → validate
2. **Load or generate NodeID** — read from `<DataDir>/node_id`, or generate UUID and persist
3. **Initialize chunk store** — create directory structure, open BoltDB checksum index
4. **Recover chunk store** — purge `<DataDir>/tmp/`, re-index chunk files that have no index entry, drop index entries whose file is missing, and recompute used space from the chunk files (logged as a recovery report)
5. **Connect to metadata** — dial configured metadata addresses
6. **Register with metadata** — send `RegisterNode` with address and chunk inventory
7. **Start heartbeat sender** — periodic heartbeat every 3s
8. **Start gRPC server** — bind to `GRPCAddr`, serve `StorageService` (its `WriteChunk` handler is the pipeline Stage)
9. **Start replication manager** — initialize peer connection pool

---

## Chunk Storage

### Directory Layout

Two-level prefix sharding to avoid inode limits at scale:

```
<DataDir>/
├── node_id              # persisted UUID
├── checksum.db          # BoltDB checksum index (chunk_id → SHA256, size, block CRCs)
├── tmp/                 # staging area for atomic writes
└── ab/
    └── 12/
        └── ab12fe93d4....chunk
```

### Write Strategy

1. Write incoming chunk data to a unique `<DataDir>/tmp/<chunk_id>.<uuid>.tmp` (chunks over 64 MiB are rejected)
2. Compute SHA256 checksum simultaneously during write (single pass)
3. `fsync` the temp file once, after the last frame
4. Reserve capacity, then atomically `rename` the temp file to its final sharded path and `fsync` the directories involved
5. Store the chunk's metadata (SHA256, size, block size and per-64 KiB-block CRC32C) in the BoltDB index

The atomic rename guarantees no reader ever sees a partial chunk. A crash
before step 5 leaves an unindexed chunk file, which startup recovery
re-indexes.

Every chunk write, pipelined or repair, ends in the same store commit, and
commits are idempotent: writing a chunk the node already holds with the
same SHA256 succeeds without rewriting it, while different content for an
existing chunk ID is rejected (a `CONFLICT` status in a `WriteChunk` ack).
Reads verify each block's CRC; a corrupt replica is quarantined and
reported to metadata.

### Checksum Index

BoltDB-backed key-value store at `<DataDir>/checksum.db`:
- **Written** after every chunk upload
- **Read** during chunk download for verification
- **Deleted** when a chunk is evicted

---

## Heartbeat and Repair

### Heartbeat Loop

Every 3 seconds, `HeartbeatSender` sends node health (free space, chunk count) to metadata. The heartbeat response may carry repair instructions piggybacked by the metadata node.

### Repair Execution

When a heartbeat response includes repair jobs, the node is the **source**:
it holds a good copy of the chunk and pushes it to the job's target.
1. `ReplicationManager` queues the job (deduplicated per chunk and target) for its worker pool
2. A worker reads the local copy (verifying block CRCs; a corrupt source is quarantined) and sends it to the target as a **one-node `WriteChunk` pipeline**, with a generation taken from the clock so it supersedes any older write in progress on the target
3. The copy succeeds only when the target's final ack confirms the chunk's recorded SHA256; failures are retried with exponential backoff (100ms base, 5s max, 5 attempts)
4. The result is reported to metadata (`ReportRepairResult`) with the job's target node ID and dispatch token, so a late result is never credited to a newer dispatch

---

## Write Path: the WriteChunk Pipeline

Chunks are written by **pipelined chain replication**. The writer (the
client, or a repair source) opens one `WriteChunk` stream to the first node
of a chain; every node (a *stage*) writes the chunk locally while forwarding
each packet to the next node, and acks flow back up the chain. There is no
primary fan-out: the old `PutChunk` and `ReplicateChunk` RPCs and the
`ReplicationService` are gone. Storage nodes never call `CommitChunk`; the
client commits a chunk with metadata once enough nodes confirmed it (see
[client.md](client.md#upload-recovery-loop-and-the-w-rule)).

The authoritative protocol rules are the comments in
`proto/storage/v1/storage.proto`; this section summarises them.

### Stream shape

| Message | Content |
|---|---|
| `WriteHeader` (first message) | `chunk_id`, `file_id`, `generation`, `downstream` (the nodes after the receiver, in chain order), `expected_size`, `expected_sha256` (32 bytes) |
| `DataPacket` (then, in order) | `seqno` 0, 1, 2, …; `offset` = bytes already sent; `data` of 1 to 64 KiB (`pipeline.PacketSize`); `crc32c` (Castagnoli) of `data`; `last` on the final packet only |

- Only the last packet may be empty. An **empty chunk** is a single packet:
  seqno 0, no data, `last=true`.
- A chain holds at most 8 nodes (`pipeline.MaxChainLength`: the receiver
  plus 7 downstream). A header with an empty chunk ID, a bad size or
  SHA256 length, an over-long chain, or a node listed twice (counting the
  receiver) fails the stream with `InvalidArgument` and no ack.
- Each stage checks every packet's seqno, offset, length and CRC32C, and
  that the packets add up to `expected_size`, before writing it. The chunk
  is committed only if its SHA256 equals `expected_sha256`.

### Acks

- One `WriteAck` per seqno, in order. It carries the statuses of this node
  first, then of every node downstream, in chain order.
- `OK` on a non-final ack means the node wrote the packet. `OK` on the
  **final ack** (the seqno of the last packet) means the chunk is
  **committed** in that node's store, and the status carries its `sha256`.
  A stage sends the final ack only once its own commit is done and the
  downstream outcome (final ack or failure) is known.
- The writer counts a node as *confirmed* only from the final ack: status
  `OK` with a `sha256` equal to the chunk's.

### Statuses and blame

| Status | Meaning | Blames the node it names |
|---|---|---|
| `OK` | Packet written; on the final ack, chunk committed | no |
| `ABORTED` | The node abandoned the write because something downstream failed (or no packet came from upstream within the ack timeout) | no |
| `ERROR` | Local failure: bad packet, write or finalize error | yes |
| `CHECKSUM_MISMATCH` | A packet failed its CRC32C, or the chunk failed its SHA256 | yes |
| `NO_SPACE` | Not enough free space for `expected_size` | yes |
| `CONFLICT` | The chunk is already stored with different content | yes |
| `STALE_GENERATION` | The node holds a write of this chunk with an equal or newer generation, or this write was superseded by one | yes |
| `UNREACHABLE` | Reported by the stage *upstream* of the named node: the stream to it broke, or it did not ack within the ack timeout | yes |

- An error ack carries the failing node's own status. Before the final
  packet, nodes upstream of the failure report `ABORTED` for themselves and
  nodes downstream of it are omitted. After an error ack the writer stops
  and the stream ends; its seqno is the packet in progress, or `-1` when
  the failure preceded any data.
- **At the final packet** every stage still completes its own finalize and
  reports its true outcome (`OK` with sha256, or its own failure code),
  merged with the downstream statuses; it never reports `ABORTED` there.
  So a chunk can be confirmed on the healthy prefix of a chain even when a
  later node failed, which is what lets the client commit at the write
  quorum W.
- The writer (`pipeline.Send`) reports every remote failure in its result,
  never as an error: a broken stream, an ack timeout, or a malformed or
  out-of-order ack become `UNREACHABLE` for the first node of the chain.
  The client drops the blamed nodes from the chain and excludes them when
  it asks metadata for replacements.

### Window, generation and timeouts

- **Window** (`STORAGE_PIPELINE_WINDOW`, default 16 packets): the most
  packets a stage holds received but not yet acked upstream. The writer has
  its own window (client `PIPELINE_WINDOW`, default 16). With 64 KiB
  packets that is up to 1 MiB in flight per hop.
- **Generation**: each node keeps at most one live write claim per chunk.
  A header with a **newer** generation supersedes an older write in
  progress (the old stream ends with `STALE_GENERATION`); an **equal or
  older** one is refused with `STALE_GENERATION` and ack seqno `-1`. Both the
  client and repair copies use clock-based generations (Unix nanoseconds):
  each client run of a chunk takes `max(previous + 1, now)`, so it is
  strictly increasing within a write and a resumed or retried write
  outranks a claim of an earlier attempt still being torn down. A committed chunk is
  protected by the store's idempotent commit, not by the generation.
- **Ack timeout** (`STORAGE_PIPELINE_ACK_TIMEOUT`, default 30s): the base
  of every ack wait. A stage waits for each downstream ack before reporting
  the next node `UNREACHABLE`, and, mid-chunk while it owes upstream no ack,
  waits base for the next packet from upstream before aborting. The writer
  applies its own base (client `PIPELINE_ACK_TIMEOUT`, default 30s) to the
  oldest unacked packet.
- **Effective timeouts grow up the chain.** A waiter on a sub-chain of `n`
  nodes waits `base + (n-1)*base/2` (`pipeline.ChainAckTimeout`): the
  writer waits on the whole chain (`n` = chain length), a stage on its
  downstream nodes (`n` = downstream length), and the tail waits on no one.
  For a 3-node chain with base 30s the writer waits 60s, the head 45s and
  the middle node 30s. So the deepest waiter, the one next to a hung node,
  always fires first, with a margin of base/2 per hop, and the hung node is
  the one blamed rather than a healthy node above it. This holds when the
  client and storage bases are equal (the defaults) or the client's is
  larger.
- A stage's upstream-silence timer only runs while no packet is unacked
  upstream. A healthy upstream node that stopped sending because its window
  is full of packets awaiting downstream acks is therefore never timed out;
  the stalled downstream is left to the downstream timer.
- Whatever the outcome, a stage aborts its partial write unless the chunk
  was committed, closes its downstream stream and releases its generation
  claim before sending its last ack.

---

## Shutdown

1. Stop heartbeat sender (the node is not deregistered)
2. Graceful stop gRPC server: in-flight RPCs, including `WriteChunk` streams, get up to `ShutdownTimeout`, then are cancelled
3. Stop the repair workers and close peer connections and the metadata client
4. Close BoltDB checksum index

---

## Package Structure

| Package | Path | Responsibility |
|---|---|---|
| `main` | `storage/cmd/main.go` | Entry point, wires components |
| `storage` | `storage/config.go` | Configuration struct and loading |
| `storage` | `storage/node.go` | `StorageNode` struct, Start/Stop lifecycle |
| `chunk` | `storage/chunk/writer.go` | `ChunkWriter` — streaming chunk writes |
| `metaclient` | `storage/metaclient/client.go` | gRPC client to metadata service |
| `pipeline` | `storage/pipeline/stage.go`, `coordinator.go` | WriteChunk Stage: writes locally, forwards downstream, acks upstream |
| `pipeline` | `storage/pipeline/registry.go` | Per-chunk generation claims |
| `pipeline` (shared) | `internal/pipeline/` | WriteChunk wire constants, `Send` (the writer side), statuses and blame |
| `replication` | `storage/replication/repair.go` | Repair worker pool: copies chunks to targets over WriteChunk |
| `replication` | `storage/replication/peer_dialer.go` | Peer connection pool with health checks |
| `replication` | `storage/replication/retry.go` | Exponential backoff retry policy |
| `server` | `storage/server/server.go` | gRPC server setup and handler registration |
| `service` | `storage/service/heartbeat.go` | Periodic heartbeat sender |
| `service` | `storage/service/register.go` | Startup registration with metadata |
| `store` | `storage/store/interface.go` | `ChunkStore` interface |
| `store` | `storage/store/disk.go` | `DiskChunkStore` implementation |
| `store` | `storage/store/memory.go` | In-memory store for tests |
| `store` | `storage/store/checksum_index.go` | BoltDB-backed checksum index |
