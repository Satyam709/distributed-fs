# Configuration Guide

## How Components Link Together

```
                                 ┌──────────────────────┐
                                 │   Metadata Cluster    │
                                 │   (Raft consensus)    │
                                 │                       │
                                 │  meta-1 :4001 :5001   │
                                 │  meta-2 :4002 :5002   │
                                 │  meta-3 :4003 :5003   │
                                 └──┬──────┬──────┬──────┘
                                    │      │      │
                          register  │      │      │  heartbeat
                          heartbeats│      │      │  repair results
                                    │      │      │
               ┌────────────────────┼──────┼──────┼────────────────┐
               │                    ▼      ▼      ▼                │
               │           ┌─────────────────────────┐             │
               │           │    Storage Nodes        │             │
               │           │                         │  WriteChunk │
         ┌─────┴──────┐    │  storage-1 :4000        │  pipeline:  │
         │   Client    │   │  storage-2 :4000        │  1 → 2 → 3  │
         │             │   │  storage-3 :4000        │             │
         │  dfs-cli    │──►│                         │             │
         │             │   └─────────────────────────┘             │
         └────────────┘   (client also calls metadata: CreateFile, │
                           CommitChunk, ReplacePipelineNode, ...)  │
```

The system uses three components connected via gRPC:

1. **Metadata Cluster** — storage nodes register, heartbeat and report repair results. Clients create/list/get files, get a write pipeline per chunk, replace failed pipeline nodes and commit chunks.
2. **Storage Nodes** — clients write chunks through a chain of storage nodes (`WriteChunk`: each node stores the chunk and forwards it to the next) and download chunks from any replica. Repair copies chunks between storage nodes over the same `WriteChunk` RPC.
3. **Client** — talks to metadata for file operations and to storage nodes for chunk operations; it commits each chunk once at least W nodes confirmed it.

---

## Configuration Methods

All components support two configuration methods (priority order):

1. **JSON config file** — set via `*_CONFIG` env var pointing to a file path
2. **Environment variables** — direct `*_PRESET` vars override specific fields

Environment variables take precedence over JSON file values. Defaults are applied first.

---

## Node Location (Metadata and Storage)

Metadata and storage nodes both read where they run from the same settings. Each node sends its location when it registers, and a re-register replaces it. The web console uses it to place nodes on its map.

| Setting | JSON key | Default | Purpose |
|---|---|---|---|
| `DFS_ZONE` | `zone` | empty | Free-form zone name, such as `blr-a` |
| `DFS_REGION` | `region` | empty | Free-form region name, such as `in-south` |
| `DFS_GEO` | `geo` | empty | Position as `"<lat>,<lon>"` in decimal degrees, such as `12.97,77.59` |

Every field is optional. In `DFS_GEO`, whitespace around either number is allowed. The latitude must be in [-90, 90] and the longitude in [-180, 180]. Any other value fails config validation at startup. An empty value means no geo: the node is listed as unplaced beside the map.

---

## Metadata Node Configuration

### Key Settings for Linking

| Setting | Purpose |
|---|---|
| `METADATA_PEER_ADDRS` | Lists other metadata nodes to form Raft cluster |
| `METADATA_BOOTSTRAP` | `true` for the first node in a new cluster |
| `METADATA_RAFT_ADVERTISE` | Advertised Raft address (required for Docker/multi-host) |
| `METADATA_GRPC_ADVERTISE` | Advertised gRPC address that followers hand out when redirecting clients and storage nodes to the leader (required for Docker/multi-host) |

### Replication and Write Quorum

| Setting | Default | Purpose |
|---|---|---|
| `METADATA_REPLICATION_FACTOR` | `3` | Target replica count per chunk (RF); at most 8, the maximum write chain length |
| `METADATA_MIN_WRITE_REPLICAS` | `2` | Write quorum W: the fewest nodes that must confirm a chunk before the client may commit it; below RF the chunk is then repaired up to RF. Must satisfy `1 ≤ W ≤ RF`, so a single-replica setup (RF 1) must also set W to 1. JSON key `min_write_replicas` |

### Failure Detection, Repair and Garbage Collection

Liveness is tracked by the leader alone, from heartbeats. A newly elected leader gives every node a fresh grace period, so a leader failover never makes healthy storage nodes look silent.

| Setting | Default | Purpose |
|---|---|---|
| `METADATA_SUSPECT_TIMEOUT` | `10s` | Silence before a node is marked suspect. A suspect node still serves reads and counts toward the replication factor |
| `METADATA_DEAD_TIMEOUT` | `30s` | Silence before a node is marked dead: its replicas are evicted and re-replicated. A draining node that goes silent becomes dead after this too. A dead node that heartbeats again is revived and its full block report restores its replicas |
| `METADATA_WATCHER_INTERVAL` | `5s` | How often the leader checks for silent nodes. Must satisfy watcher interval < suspect timeout < dead timeout |
| `METADATA_REPAIR_TICK_INTERVAL` | `5s` | Repair scheduler tick period |
| `METADATA_REPAIR_JOB_TIMEOUT` | `2m` | How long a dispatched repair job may go without a result before it is retried |
| `METADATA_MAX_REPAIR_ATTEMPTS` | `8` | Failures after which a repair job is abandoned |
| `METADATA_REPAIR_RESCAN_INTERVAL` | `60s` | Period of the full scan for under-replicated chunks |
| `METADATA_DONE_JOB_RETENTION` | `1h` | How long finished and abandoned repair jobs are kept |
| `METADATA_UPLOAD_LEASE_TTL` | `1h` | How long an uncommitted file may stay idle (no chunk committed) before it is deleted as abandoned |
| `METADATA_GC_INTERVAL` | `30s` | Period of the abandoned-upload collector |
| `METADATA_DELETE_BATCH_LIMIT` | `1000` | Most chunk deletions one heartbeat response carries |

Each of these must be positive. The JSON keys are the snake_case names (`suspect_timeout`, `repair_tick_interval`, `upload_lease_ttl`, ...). The former `METADATA_RECONCILE_DELAY` setting is gone: storage nodes are reconciled from the block reports their heartbeats carry.

### Typical Docker Deployment

```yaml
environment:
  - METADATA_NODE_ID=metadata-1
  - METADATA_GRPC_ADDR=:4001
  - METADATA_RAFT_ADDR=0.0.0.0:5001
  - METADATA_RAFT_ADVERTISE=metadata-1:5001
  - METADATA_GRPC_ADVERTISE=metadata-1:4001
  - METADATA_RAFT_DIR=/metadata-node/data/raft
  - METADATA_BOOTSTRAP=true
  - METADATA_PEER_ADDRS=metadata-2:metadata-2:5002,metadata-3:metadata-3:5003
  - METADATA_REPLICATION_FACTOR=3
```

Full config reference: [docs/metadata.md](metadata.md)

---

## Storage Node Configuration

### Key Settings for Linking

| Setting | Purpose |
|---|---|
| `STORAGE_METADATA_ADDRS` | Points to one or more metadata nodes |
| `STORAGE_ADVERTISE_ADDR` | Address metadata uses to reach this node (required for Docker/multi-host) |

### Capacity, Block Reports and Shutdown

| Setting | Default | Purpose |
|---|---|---|
| `STORAGE_CAPACITY_BYTES` | `0` | Most bytes of chunk data the node stores; `0` means only the free space of the filesystem holding `STORAGE_DATA_DIR` limits it |
| `STORAGE_HEARTBEAT_INTERVAL` | `3s` | Heartbeat period. Keep it well below `METADATA_SUSPECT_TIMEOUT`. Each heartbeat RPC may take one interval, but at least 2s and at most 10s |
| `STORAGE_FULL_BLOCK_REPORT_INTERVAL` | `10m` | How often a heartbeat carries a full block report unprompted. Other heartbeats carry only the chunks added and removed since the last one, and metadata asks for a full report when it needs one |
| `STORAGE_SHUTDOWN_TIMEOUT` | `15s` | Time in-flight RPCs get to finish on shutdown before they are cancelled |

The JSON keys are `capacity_bytes`, `heartbeat_interval`, `full_block_report_interval` and `shutdown_timeout`. Durations must be positive.

### Write Pipeline

| Setting | Default | Purpose |
|---|---|---|
| `STORAGE_PIPELINE_WINDOW` | `16` | Most `WriteChunk` packets (64 KiB each) a pipeline stage holds received but not yet acked upstream |
| `STORAGE_PIPELINE_ACK_TIMEOUT` | `30s` | Base ack timeout: a stage waits `base + (d-1)*base/2` for each downstream ack, `d` being its number of downstream nodes, before reporting the next node unreachable, and, mid-chunk while it owes upstream no ack, `base` for the next packet from upstream before aborting |

Effective ack timeouts grow up the chain: a waiter on a sub-chain of `n` nodes waits `base + (n-1)*base/2`. The deepest waiter, next to a hung node, therefore fires first (with a margin of base/2 per hop) and blames that node rather than a healthy one above it. Keep the client's `PIPELINE_ACK_TIMEOUT` equal to or larger than `STORAGE_PIPELINE_ACK_TIMEOUT` (both default to 30s).

The JSON keys are `pipeline_window` and `pipeline_ack_timeout`; both must be positive. See [storage.md](storage.md#write-path-the-writechunk-pipeline) for the protocol.

Shutting a storage node down does not deregister it, so a restart does not trigger re-replication: metadata marks a node that stays away dead after `METADATA_DEAD_TIMEOUT` and repairs then.

### Typical Docker Deployment

```yaml
environment:
  - STORAGE_NODE_ID=storage-1
  - STORAGE_GRPC_ADDR=:4000
  - STORAGE_ADVERTISE_ADDR=storage-1:4000
  - STORAGE_METADATA_ADDRS=metadata-1:4001
  - STORAGE_DATA_DIR=/storage_node/data
  - STORAGE_REPLICATION_FACTOR=3
```

Storage nodes connect to metadata on startup via `RegisterNode`. After registration, they send heartbeats every 3s. Metadata never connects to storage nodes directly — all communication is initiated by storage nodes.

Full config reference: [docs/storage.md](storage.md)

---

## Client Configuration

### Key Setting for Linking

| Setting | Purpose |
|---|---|
| `METADATA_ADDRS` | Comma-separated list of metadata node gRPC addresses |

### Upload Pipeline, Retries and Local Paths

| Setting | Default | Purpose |
|---|---|---|
| `PIPELINE_WINDOW` | `16` | Most `WriteChunk` packets in flight per chunk upload (> 0) |
| `PIPELINE_ACK_TIMEOUT` | `30s` | Base ack timeout (> 0): the oldest unacked packet may wait `base + (n-1)*base/2` for its ack on a chain of `n` nodes |
| `RETRY_ATTEMPTS` | `5` | Write attempts per chunk; failed nodes are replaced between attempts |
| `MANIFEST_DIR` | `<UserCacheDir>/dfs/manifests` (else `.dfs/manifests`) | Resumable-upload manifests (`dfs-cli upload --resume`) |
| `OUTPUT_DIR` | `.` | Default download directory; must exist |

`FRAME_SIZE` is gone: uploads now travel in fixed 64 KiB `WriteChunk` packets.

### Typical Usage

```bash
export METADATA_ADDRS="metadata-1:4001,metadata-2:4001,metadata-3:4001"
./bin/client/dfs-cli upload --file ./data.csv --name data.csv
```

The client discovers the Raft leader automatically and retries with redirect. It also connects directly to storage nodes based on chunk placements returned by metadata.

Full config reference: [docs/client.md](client.md)

---

## Web Console Configuration

The console (`dfs-console`) links to the cluster through the metadata nodes only; it finds the leader itself.

| Env var | Default | Purpose |
|---|---|---|
| `CONSOLE_HTTP_ADDR` | `:8080` | HTTP listen address |
| `CONSOLE_METADATA_ADDRS` | required | Comma-separated metadata gRPC addresses |
| `CONSOLE_ADMIN_PASSWORD_HASH` | required | bcrypt hash of the admin password, from `dfs-console hash-password` |
| `CONSOLE_SESSION_TTL` | `12h` | Session lifetime |
| `CONSOLE_POLL_INTERVAL` | `2s` | Cluster status poll interval for live events |
| `CONSOLE_MAX_UPLOAD_BYTES` | `1073741824` (1 GiB) | Largest browser upload |
| `CONSOLE_COOKIE_SECURE` | `false` | Set `true` behind TLS |

Full reference: [docs/console.md](console.md)

---

## Port Reference

| Component | Port | Protocol | Description |
|---|---|---|---|
| Metadata | 4001 (default) | gRPC | Client and storage node API |
| Metadata | 5001 (default) | TCP | Raft internal communication |
| Storage | 4000 (default) | gRPC | Client chunk reads/writes, `WriteChunk` forwarding between storage nodes, repair copies |
| Console | 8080 (default) | HTTP | Web console UI and JSON API |

In multi-node Docker deployments, the `run-cluster.sh` script auto-assigns ports:

| Node | gRPC Host Port | Raft Host Port |
|---|---|---|
| metadata-1 | 4001 | 5001 |
| metadata-2 | 4002 | 5002 |
| metadata-3 | 4003 | 5003 |
| storage-1 | 4101 → 4000 | — |
| storage-2 | 4102 → 4000 | — |
| storage-3 | 4103 → 4000 | — |
| storage-N | 4100+N → 4000 | — |

---

## Running the Cluster

The `scripts/run-cluster.sh` script dynamically generates a `docker-compose.yml` with all required environment variables pre-configured:

```bash
# 1 metadata + 3 storage
./scripts/run-cluster.sh -m 1 -s 3 up -d --build

# 3 metadata + 5 storage + client container
./scripts/run-cluster.sh -m 3 -s 5 -c up -d --build

# Add the web console on port 8080 (password: $CONSOLE_PASSWORD, default admin)
./scripts/run-cluster.sh -C up -d --build

# Native cluster without Docker (1 metadata + 3 storage + console)
./scripts/local-cluster.sh up
./scripts/local-cluster.sh down --wipe

# View generated compose file
cat scripts/docker-compose.yml

# Stop cluster
./scripts/run-cluster.sh down
```
