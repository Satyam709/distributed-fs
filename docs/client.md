# DFS CLI Client

## Overview

The DFS client (`dfs-cli`) is a command-line tool for interacting with the distributed file system. It handles file chunking, parallel chunk uploads through the storage nodes' `WriteChunk` pipeline (with node replacement and a write-quorum commit), parallel verified downloads, resumable uploads via local manifests, and transparent leader redirect for metadata operations. The CLI is a thin wrapper over the Go SDK in `client/dfsclient`. Built in Go using Cobra for CLI and gRPC for RPC.

---

## Configuration

### Config Loading

Configuration is loaded at startup from environment variables. There is no config file support for the client.

### Environment Variables

| Variable | Type | Default | Description |
|---|---|---|---|
| `METADATA_ADDRS` | string | `localhost:50050` | Comma-separated metadata node addresses |
| `CHUNK_SIZE` | int | `4194304` (4 MB) | Chunk size in bytes (64 KB – 64 MB) |
| `MAX_PARALLEL_UPLOADS` | int | `4` | Concurrent chunk upload streams |
| `MAX_PARALLEL_DOWNLOADS` | int | `4` | Concurrent chunk download streams |
| `MANIFEST_DIR` | string | `<UserCacheDir>/dfs/manifests` (falls back to `.dfs/manifests` when the OS has no user cache dir) | Directory for resumable-upload manifests; created on first upload. `UploadReader` also buffers its input under `<MANIFEST_DIR>/.tmp` |
| `OUTPUT_DIR` | string | `.` | Default download directory. It must already exist: downloads do not create it |
| `RETRY_ATTEMPTS` | int | `5` | Write attempts (pipeline runs) per chunk, ≥ 1 |
| `RETRY_BASE_BACKOFF` | duration | `100ms` | Initial backoff between a chunk's attempts |
| `RETRY_MAX_BACKOFF` | duration | `5s` | Maximum backoff between a chunk's attempts |
| `RPC_TIMEOUT` | duration | `10s` | Per-RPC call timeout |
| `PIPELINE_WINDOW` | int | `16` | Most `WriteChunk` packets (64 KiB each) in flight per chunk upload; must be > 0 |
| `PIPELINE_ACK_TIMEOUT` | duration | `30s` | Base ack timeout: the oldest unacked `WriteChunk` packet may wait `base + (n-1)*base/2` for its ack on a chain of `n` nodes before the chain's first node is reported unreachable; must be > 0 |

`OUTPUT_DIR` and `MANIFEST_DIR` are the SDK's `WithOutputDir` and
`WithManifestDir`; `PIPELINE_WINDOW` is `WithPipelineWindow`. Unparseable
values are ignored (the default stays) and out-of-range values are
rejected when the client is created.

### Connecting to a Cluster

Set the metadata addresses to point the client at your cluster:

```bash
export METADATA_ADDRS="10.0.0.1:4001,10.0.0.2:4001,10.0.0.3:4001"
```

The client auto-discovers the Raft leader and transparently retries against the leader on redirect.

---

## CLI Commands

### `upload`

Upload a local file into the DFS.

```
dfs-cli upload --file <path> [--name <filename>] [--resume]

Flags:
  -f, --file     Local file path to upload (required)
  -n, --name     Logical filename in the DFS (defaults to the file's base name,
                 so ./a/b/data.csv is stored as data.csv)
      --resume   Finish an interrupted upload of the file under the same name
```

**Examples:**

```bash
dfs-cli upload --file ./data.csv
dfs-cli upload --file ./data.csv --name reports/january.csv
dfs-cli upload --file ./data.csv --resume
```

Without `--resume` every upload starts afresh (new file ID), even if an
interrupted one exists. With `--resume` (SDK: `Client.ResumeUpload`) the
client finds the newest manifest for the same absolute source path and
DFS name and writes only the chunks not yet committed; see
[Resumable Uploads](#resumable-uploads). When there is no such manifest it
prints `no interrupted upload of <file> as <name>` and exits with status 1.

### `download`

Download a file from the DFS.

```
dfs-cli download --name <filename> [--out <path>]

Flags:
  -n, --name   DFS filename to download (required)
  -o, --out    Output file or directory (defaults to <OUTPUT_DIR>/<base name of --name>;
               an existing directory means <dir>/<base name of --name>)
```

The file appears at the output path only once it is complete (see
[Download Flow](#download-flow)).

**Example:**

```bash
dfs-cli download --name data.csv --out /tmp/retrieved.csv
```

### `list`

List files stored in the DFS.

```
dfs-cli list [--prefix <prefix>]

Flags:
  -p, --prefix   Filename prefix filter (optional)
```

**Examples:**

```bash
dfs-cli list
dfs-cli list --prefix reports/
```

Output is a table of file metadata (name, size, chunk count, creation time).

### `delete`

Delete a file by its file ID.

```
dfs-cli delete --id <file_id>

Flags:
  --id   UUID of the file to delete (required)
```

**Example:**

```bash
dfs-cli delete --id 550e8400-e29b-41d4-a716-446655440000
```

---

## Upload Flow

```
1. Chunking
   The file is split into fixed-size chunks (chunk_size).
   file_id = a new UUID per upload; chunk IDs = SHA256(file_id + chunk_index).
   An empty file is one chunk of 0 bytes.

2. Manifest
   <manifest_dir>/<file_id>.json is written before CreateFile. It records the
   source path, size and modification time, the chunk IDs, and per chunk
   whether it is committed.

3. Metadata
   MetadataService.CreateFile(file_id, name, size, chunk_size, chunk_ids)
   returns, per chunk, a write pipeline (an ordered chain of up to RF storage
   nodes; fewer when fewer nodes are live), plus the write quorum W and the
   replication factor RF. These are saved in the manifest.
   If a retried CreateFile answers AlreadyExists (the first try was applied
   but its response lost in a leader change), ReplacePipelineNode for the
   first chunk confirms the file is this upload's and still being uploaded,
   and supplies W and RF; if it is not, another file owns the name and the
   upload fails with ErrNameTaken.

4. Parallel chunk writes (max_parallel_uploads at a time)
   Each chunk goes through the upload recovery loop below: one WriteChunk
   stream to the chain's first node, which forwards to the rest (see
   storage.md, "Write Path"), then CommitChunk with the nodes that confirmed.
   A chunk is marked done in the manifest only after CommitChunk succeeds.

5. Commit
   After every chunk is committed: MetadataService.CommitFile(file_id).

6. Cleanup
   The manifest is deleted on success and kept on failure, for --resume,
   except when the upload can never resume: ErrUploadExpired, ErrNameTaken,
   or any failure of UploadReader, whose temp source file is removed.
```

### Upload recovery loop and the W rule

Each chunk is written by a loop of at most `RETRY_ATTEMPTS` attempts
(`client/internal/service/chunk_writer.go`):

1. **Top up the chain.** If the chain has fewer than RF nodes, ask metadata
   for the missing ones with `ReplacePipelineNode`, excluding every node in
   the chain and every node blamed so far. `ResourceExhausted` (no node
   available) is not fatal: the loop goes on with what it has. `NotFound`
   means the upload expired (see below).
2. **Check the quorum.** If the chain has fewer than W nodes, the chunk
   fails with `ErrInsufficientReplicas`.
3. **Write.** Send the chunk through the chain with the next generation,
   `max(previous + 1, now in Unix nanoseconds)`, so a retry or a resumed
   upload supersedes any write of an earlier attempt still running on a
   node.
4. **Commit at W.** If the final ack confirms the chunk (status `OK` with
   the chunk's SHA256) on **at least W nodes**, call `CommitChunk` with
   exactly those nodes. The chunk is done only once `CommitChunk`
   succeeds; that is the upload's acknowledgement guarantee: when
   `Upload` returns success, every chunk is committed in metadata on ≥ W
   nodes, each of which holds it with the recorded checksum and size.
   `CommitChunk` answering `ResourceExhausted` (a confirmed node died
   before the commit) counts as a failed attempt.
5. **Blame and retry.** Otherwise the nodes the acks blame (see the status
   table in storage.md) are dropped from the chain and excluded from later
   picks; after a backoff (`RETRY_BASE_BACKOFF` doubling up to
   `RETRY_MAX_BACKOFF`) the loop starts over at step 1.

A chunk committed on fewer than RF nodes (W ≤ n < RF) is under-replicated;
metadata queues it for repair right away, and repair copies it to further
nodes until it has RF replicas. W defaults to 2 with RF 3
(`METADATA_MIN_WRITE_REPLICAS`, see metadata.md).

An upload whose file metadata no longer exists (deleted, or its upload
lease expired) fails with `ErrUploadExpired`, whether `CommitChunk`,
`ReplacePipelineNode` or `CommitFile` finds it gone; its manifest is
deleted, since it can never be resumed.

### Resumable Uploads

An interrupted upload (crash, Ctrl-C, cancelled context, failed chunk)
keeps its manifest. `dfs-cli upload --file <path> --resume`
(`Client.ResumeUpload`) then:

- finds the newest manifest for the same absolute source path and DFS name
  (`ErrNoManifest` if none);
- refuses, before any RPC, if the source file's size or modification time
  changed (`ErrSourceChanged`), since that would mix old and new chunks;
- reports the chunks already committed as done, writes only the others
  (each through the recovery loop above), commits the file and deletes the
  manifest. If the interrupted run had already committed the file, it just
  deletes the manifest;
- re-runs `CreateFile` if the interrupted run died before it, and learns W
  and RF from `ReplacePipelineNode` if the `CreateFile` response was lost;
- fails with `ErrUploadExpired` (and deletes the manifest) if the cluster
  no longer knows the upload, for example after its lease expired.

---

## Download Flow

```
1. Metadata
   StatFile(name) returns the file and its ordered chunk list, each with its
   checksum and the addresses of its live replicas.

2. Temp file
   A temp file ".<name>.dfs-<random>" is created next to the output path and
   pre-allocated to the file size. The output directory must exist.

3. Parallel download (max_parallel_downloads at a time)
   Each chunk is fetched with StorageService.GetChunk (server streaming) from
   its replicas in turn, verified against its SHA256 (a mismatch or error
   moves on to the next replica) and written at its offset.

4. Atomic replace
   The temp file is fsynced and renamed over the output path.
```

Downloads are **atomic**: the output path only ever holds the previous file
or the complete new one. A failed download removes its temp file and leaves
any existing file untouched. Replacing an existing regular file keeps its
permission bits; a new file gets `0666` minus the umask, as `os.Create`
would. A 0-byte file downloads as an empty file.

---

## Error Handling

- **Upload**: each chunk is retried up to `RETRY_ATTEMPTS` times, replacing blamed nodes and committing at the write quorum W (see [Upload recovery loop](#upload-recovery-loop-and-the-w-rule)); a failed upload keeps its manifest for `--resume`
- **Replica failover**: If one replica fails or returns bad data during download, the next replica is tried
- **Leader redirect**: If metadata call hits a follower, client updates connection and retries against leader

---

## Architecture

```
┌──────────────────────────────────────────────────────┐
│                    dfs-cli (Cobra)                    │
│  upload │ download │ list │ delete                   │
└────────────────────┬─────────────────────────────────┘
                     │
┌────────────────────▼─────────────────────────────────┐
│                dfsclient.Client                      │
│  New(opts...) → Upload/ResumeUpload/Download/...    │
└────┬───────────────────────────────┬─────────────────┘
     │                               │
┌────▼──────────┐              ┌─────▼─────────────────┐
│ MetadataClient│              │   StorageClient        │
│ CreateFile    │              │   WriteChunk (bidi     │
│ StatFile      │              │     stream, pipeline)  │
│ ListFiles     │              │   GetChunk (stream)    │
│ DeleteFile    │              │                        │
│ CommitChunk   │              │                        │
│ CommitFile    │              │                        │
│ ReplacePipe-  │              │                        │
│   lineNode    │              │                        │
└────┬──────────┘              └─────┬──────────────────┘
     │                               │
┌────▼──────────┐              ┌─────▼──────────────────┐
│   Chunker     │              │  UploadService         │
│ Split file    │              │  DownloadService       │
│ Chunk ID gen  │              └─────┬──────────────────┘
└───────────────┘                    │
                          ┌──────────▼─────────────────┐
                          │        Manifest             │
                          │  Read/Write chunk status    │
                          │  Resume logic               │
                          └────────────────────────────┘
```

---

## Package Structure

| Path | Purpose |
|---|---|
| `client/cmd/dfs-cli/main.go` | Cobra CLI entry point |
| `client/dfsclient/client.go` | `Client` — top-level SDK API (`New`, `Upload`, `ResumeUpload`, `UploadReader`, `Download`, `List`, `Delete`) |
| `client/dfsclient/options.go` | Functional options for client construction |
| `client/dfsclient/types.go` | `ProgressInfo`, `UploadResult`, `DownloadResult`, `FileInfo` |
| `client/internal/chunker/chunker.go` | File splitting and chunk ID generation |
| `client/internal/dfsclientconfig/config.go` | Configuration struct and loading |
| `client/internal/manifest/manifest.go` | Local manifest for resumable uploads |
| `client/internal/metadataclient/client.go` | `MetadataClient` interface |
| `client/internal/metadataclient/grpc.go` | gRPC `MetadataClient` implementation |
| `client/internal/storageclient/client.go` | `StorageClient` interface |
| `client/internal/storageclient/grpc.go` | gRPC `StorageClient` implementation |
| `client/internal/service/upload.go` | `UploadService`: Upload, Resume, parallel chunk dispatch |
| `client/internal/service/chunk_writer.go` | Per-chunk recovery loop: pipeline write, node replacement, W-quorum commit |
| `client/internal/service/download.go` | `DownloadService`: parallel verified download, atomic replace |
| `client/internal/service/list.go` | `ListFiles` logic |
