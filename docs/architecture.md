# Architecture

The system has four parts:

- a metadata cluster
- storage nodes
- clients (the `dfs-cli` CLI and the `client/dfsclient` SDK)
- the web console

File bytes travel only between clients and storage nodes, and between storage nodes. Metadata nodes never touch chunk data.

```
            clients (dfs-cli, SDK)            dfs-console (HTTP + SSE)
                │        │                          │
      metadata  │        │ chunks                   │ AdminService,
      RPCs      ▼        ▼                          ▼ files via SDK
   ┌──────────────────┐    ┌─────────┐   ┌─────────┐   ┌─────────┐
   │ metadata cluster │    │ storage │──▶│ storage │──▶│ storage │
   │ (Raft, 1-5 nodes)│◀───│  node   │   │  node   │   │  node   │
   └──────────────────┘    └─────────┘   └─────────┘   └─────────┘
        ▲     heartbeats, block reports, registration ▲
        └──────────────────────────────────────────────┘
```

## Code layout

| Path | Contents |
|---|---|
| `proto/` | gRPC service definitions. The generated code lives in `gen/`; regenerate it with `make proto-gen`. |
| `metadata/` | Metadata node: Raft setup, the FSM (`fsm/`), the gRPC handlers (`server/`), placement, the node watcher, the repair scheduler, block-report reconciliation and upload GC. |
| `storage/` | Storage node: the chunk store (`store/`), the write-pipeline stage (`pipeline/`), repair workers (`replication/`), heartbeats and registration (`service/`). |
| `client/` | The SDK (`dfsclient/`), its internals (chunking, manifests, upload and download), and the CLI. |
| `console/` | The `dfs-console` HTTP server, and its React UI in `console/web/`. |
| `internal/` | Shared packages: the write-pipeline wire protocol, the leader-following gRPC client, retry and checksum helpers, node location. |
| `integration/` | In-process cluster tests, including the chaos harness (`integration/chaos/`). |
| `cmd/dfs-bench/` | The benchmark tool. |

## Metadata cluster

The metadata nodes run [hashicorp/raft](https://github.com/hashicorp/raft). Raft's log and stable store are BoltDB files. Every change to cluster state is a command in the Raft log. Each node applies the log to an in-memory state machine (`metadata/fsm`), which holds:

| State | Contents |
|---|---|
| files | name, size, chunk list, status (`creating`, `complete`, `deleted`) |
| chunks | size, checksum, replica node list, status (`allocated`, `complete`, `lost`, `deleting`) |
| storage nodes | address, location, free space, status (`alive`, `suspect`, `dead`, `draining`) |
| metadata nodes | gRPC address and location of each Raft peer |
| repair jobs | chunk, source node, target node, status, attempts |

**Determinism.** `Apply` is deterministic: timestamps and random values come inside the command, never from the applying node. A command the FSM refuses returns an error to the proposer, and the state is left unchanged.

**Leader-only work.** Only the leader proposes commands. Followers answer clients with a redirect to the leader's gRPC address. `internal/leaderclient` follows these redirects and caches the leader. The node watcher, repair scheduler, upload garbage collector and block-report worker also run on the leader only.

**Catch-up after an election.** A new leader first applies a Raft barrier, so its state machine includes everything earlier leaders committed. Until that barrier completes, its reads and node RPCs wait. Without the barrier, a newly elected node could serve a stale read.

Storage-node heartbeats update a last-seen time kept only in the leader's memory. A heartbeat is not a Raft command. Only the status changes it leads to are written to the log.

See [metadata.md](metadata.md) for the RPCs, settings and multi-node setup.

## Storage nodes

A storage node keeps chunks in `<data_dir>/xx/yy/<chunk_id>`, a two-level directory tree. A BoltDB index stores each chunk's SHA-256, its size and a CRC32C for every 64 KiB block.

**Writing a chunk.**
1. The data goes to a temporary file.
2. The file is fsynced.
3. It is renamed into place. A crash therefore never leaves a partial chunk visible.

Reads verify the block CRCs. A replica that fails is quarantined and reported to metadata, which schedules a repair.

A node registers on startup and then sends a heartbeat every 3 s. The heartbeat carries its free space and the chunks it added or removed since the last one; now and then it sends a full report. The heartbeat response is how metadata reaches storage nodes, since metadata never dials them. A response can carry:

- repair jobs
- chunk deletions
- a request for a full block report

See [storage.md](storage.md).

## Writing a file

1. **Split.** The client splits the file into fixed-size chunks (4 MiB by default). Each chunk ID is `SHA256(file_id + chunk_index)`. The client records the upload in a local manifest so it can resume later.
2. **CreateFile.** The client calls `CreateFile`. For each chunk, metadata returns a pipeline: an ordered list of up to RF storage nodes, chosen by most free space. It also returns the write quorum W. The defaults are RF = 3 and W = 2. The file starts in status `creating`.
3. **Pipeline write.** For each chunk, the client opens one `WriteChunk` stream to the first node of its pipeline, with several chunks in flight at once. Each node writes the data locally and forwards it to the next node, and acknowledgements flow back up the chain. Packets are 64 KiB, each with its own CRC32C. The final acknowledgement confirms that a node has committed the chunk and that its SHA-256 matches.
4. **Failures.** If a node fails, the acknowledgements say which one. The client removes it, asks metadata for a replacement (`ReplacePipelineNode`) and rewrites the chunk.
5. **CommitChunk.** The client calls `CommitChunk` with the nodes that confirmed the chunk; at least W are needed. A chunk committed on fewer than RF nodes is queued for repair.
6. **CommitFile.** Once every chunk is committed, `CommitFile` makes the file visible to reads and to listings. An upload that is never finished is deleted by the GC when its lease expires.

The protocol is specified in the comments of `proto/storage/v1/storage.proto`. [storage.md](storage.md#write-path-the-writechunk-pipeline) summarises it, including the statuses, blame rules, window and timeouts.

## Reading a file

1. The client calls `GetFile` and receives the chunk list, with the addresses of the live replicas for each chunk.
2. It downloads the chunks in parallel. For each chunk it tries the replicas in order until one succeeds.
3. It checks each chunk's SHA-256, then writes and fsyncs the output file.

## Failure detection and repair

**Node status.** The leader's node watcher marks a storage node `suspect` after 10 s without a heartbeat, and `dead` after 30 s. Suspect nodes still serve and still count toward RF. A dead node's replicas are evicted.

**Repair jobs.** The repair scheduler creates a job for every chunk with fewer than RF serving replicas. A job names a source node that holds a good copy, and a target chosen by placement. Jobs come from four triggers:
- a node death
- a commit below RF
- a corruption report
- the periodic rescan

**Running a repair.**
1. The job reaches the source in a heartbeat response.
2. The source copies the chunk to the target as a one-node `WriteChunk` pipeline.
3. The source reports the result with `ReportRepairResult`, retrying for up to a minute if metadata is unreachable.

A job that gets no result within 2 minutes is failed and retried.

**Reconciliation.** Block reports are compared with the state machine. The state machine wins:
- Unknown or orphaned chunks on a node are deleted.
- A replica the state machine expects but the node lacks is evicted and then repaired.

**Deletes.** `DeleteFile` marks the file `deleted` and its chunks `deleting`. The chunk deletions then go to the nodes that hold them, in heartbeat responses.

## Web console

`dfs-console` is a separate binary. It reads the cluster through a leader-only `AdminService` on metadata, which provides three calls:
- `ClusterStatus`
- `ListRepairJobs`
- `FileLayout`

It polls every 2 s and streams changes to the browser over Server-Sent Events. Uploads, downloads and deletes go through the Go SDK. The UI is built with Vite and React, and embedded in the binary with `go:embed`. See [console.md](console.md).

## Correctness checks

[GUARANTEES.md](GUARANTEES.md) states the eight guarantees and the tests behind each one. The chaos harness in `integration/chaos` runs a seeded workload against an in-process cluster while it injects faults:
- node kills
- isolation
- slow links
- leader isolation
- corrupted bytes

After each run it checks that the history is linearizable (with [Porcupine](https://github.com/anishathalye/porcupine)), that downloads are correct, that replication converges, and that deleted data is reclaimed. Results and benchmarks are in [EVALUATION.md](EVALUATION.md).
