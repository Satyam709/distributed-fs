# Evaluation

This file records measured results:

- the upload and download benchmark of the fan-out write path (tag `v0-fanout`) against the pipelined chain write path (this branch)
- the chaos acceptance run that judges the scenarios in [GUARANTEES.md](GUARANTEES.md)

Every number here comes from a real run on the machine described under "Setup".

## Fan-out vs pipeline benchmark

### What is compared

| Run | Ref | Write path |
|---|---|---|
| `fanout` | `v0-fanout` (`667e89b`) | The client streams each chunk to a primary storage node (`PutChunk`). The primary stores the whole chunk, then copies it to the other replicas concurrently (`ReplicateChunk`), and acks the client once they are done. |
| `pipeline` | `HEAD` (`5ab1ab9`) | The client opens one `WriteChunk` stream to the first node of the chunk's chain. Each node stores every 64 KiB packet and forwards it to the next node as it arrives. Each node fsyncs the chunk and verifies its SHA-256 before it acks, and the final ack carries every node's status. |

Downloads read each chunk from one replica in both refs.

### Setup

- **Machine:** a GCP VM with 2 vCPUs (AMD EPYC 7B13), 7.7 GiB RAM, a 100 GB persistent disk (ext4), Ubuntu 24.04, kernel 7.0.0-1017-gcp. Nothing else heavy ran during the benchmark.
- **Go:** go1.27.1 linux/amd64.
- **Cluster:** `scripts/bench.sh` builds each ref's own `metadata` and `storage` binaries and runs them natively on loopback: 1 metadata node (gRPC `127.0.0.1:15001`, raft `127.0.0.1:15002`) and 3 storage nodes (`127.0.0.1:15101`–`15103`). All 4 processes and the client share the 2 vCPUs and the one disk.
- **Settings:** each ref's defaults (RF 3 in both refs, and W 2 on `HEAD`), with one exception. On `v0-fanout`, `METADATA_RECONCILE_DELAY` is set to 24h. That ref's reconciler checks each storage node 30 s after it registers, against the chunk list the node reported when it registered. Every chunk committed in those 30 s is then marked missing on all of its replicas, and its download fails with "no replicas available". This happened in one of the first `make bench` attempts. The reconciler is not on the write or read path being measured, so the benchmark pushes it past the run. `HEAD` has no such setting. `scripts/bench.sh` sets a variable only when that ref's `metadata/config.go` or `storage/config.go` reads it.
- **Load:** `dfs-bench` with its defaults: 20 files of 64 MiB, chunk size = file size (so each file is one chunk, and file latency is chunk latency), 4 files in flight at once. It uploads every file with `UploadReader`, then downloads every file with `Download`.
- **Command:** `make bench`, which runs `scripts/bench.sh v0-fanout --label fanout`, then `scripts/bench.sh HEAD --label pipeline`, then prints the table below from `.bench/fanout.json` and `.bench/pipeline.json`.
- **No netem.** The runs used no `--netem`, so every hop is loopback with no added latency. Passwordless sudo exists on this VM, but `tc qdisc add dev lo root netem` is a root-level change to the loopback interface of a shared VM, and the comparison that needs latency (latency-aware vs naive chain ordering) waits for Plan 5. `make bench BENCH_ARGS="--netem 5ms"` runs the same benchmark with added delay.

### How it is measured

- **p50 and p99** are nearest-rank percentiles of the per-file durations: the element at index `ceil(p*N)-1` of the sorted durations. With N = 20, p99 is the slowest file.
- **MB/s** is the phase's total bytes (20 × 64 MiB) divided by the phase's wall-clock time, in MiB/s. It is not derived from the sum of the per-file durations, since 4 files run at once.
- **Upload time** includes `UploadReader` copying the payload to a temporary file first. Both refs do this the same way.
- Each file's first 8 bytes hold its index, so no two files are identical. Each download's size is checked against the upload's.

### Results

Two back-to-back `make bench` runs on 2026-12-06, A and B. `HEAD` was `5ab1ab9`, plus the uncommitted `dfs-bench` files, with no production code changed.

| Run | Write path | Upload p50 | Upload p99 | Upload MB/s | Download p50 | Download p99 | Download MB/s |
|---|---|---:|---:|---:|---:|---:|---:|
| A | fan-out | 13.41 s | 14.56 s | 19.0 | 0.997 s | 1.282 s | 254.1 |
| A | pipeline | 6.85 s | 6.87 s | 38.3 | 1.844 s | 2.987 s | 129.7 |
| B | fan-out | 13.26 s | 13.75 s | 19.4 | 1.022 s | 1.570 s | 217.8 |
| B | pipeline | 6.84 s | 6.89 s | 38.3 | 1.860 s | 3.333 s | 121.0 |

MB/s is MiB per second. The raw `dfs-bench` output of both runs follows. Durations are in nanoseconds.

<details>
<summary>Run A, fan-out (<code>.bench/fanout.json</code>)</summary>

```json
{
  "label": "fanout",
  "ref": "v0-fanout@667e89b",
  "upload": {
    "N": 20,
    "P50": 13409889742,
    "P99": 14564941160,
    "Mean": 13393956863,
    "MBps": 18.996293436724333
  },
  "download": {
    "N": 20,
    "P50": 997034792,
    "P99": 1282402247,
    "Mean": 1000268074,
    "MBps": 254.0579150895627
  },
  "files": 20,
  "size": 67108864,
  "concurrency": 4
}
```

</details>

<details>
<summary>Run A, pipeline (<code>.bench/pipeline.json</code>)</summary>

```json
{
  "label": "pipeline",
  "ref": "HEAD@5ab1ab9",
  "upload": {
    "N": 20,
    "P50": 6845615944,
    "P99": 6874186761,
    "Mean": 6687821212,
    "MBps": 38.26847301820351
  },
  "download": {
    "N": 20,
    "P50": 1844364596,
    "P99": 2986709376,
    "Mean": 1947198184,
    "MBps": 129.71475622954753
  },
  "files": 20,
  "size": 67108864,
  "concurrency": 4
}
```

</details>

<details>
<summary>Run B, fan-out (<code>.bench/fanout.json</code>)</summary>

```json
{
  "label": "fanout",
  "ref": "v0-fanout@667e89b",
  "upload": {
    "N": 20,
    "P50": 13261191165,
    "P99": 13754498082,
    "Mean": 13121587468,
    "MBps": 19.382683300013657
  },
  "download": {
    "N": 20,
    "P50": 1021945349,
    "P99": 1570167261,
    "Mean": 1143218402,
    "MBps": 217.8119044252002
  },
  "files": 20,
  "size": 67108864,
  "concurrency": 4
}
```

</details>

<details>
<summary>Run B, pipeline (<code>.bench/pipeline.json</code>)</summary>

```json
{
  "label": "pipeline",
  "ref": "HEAD@5ab1ab9",
  "upload": {
    "N": 20,
    "P50": 6839653024,
    "P99": 6887388620,
    "Mean": 6678505744,
    "MBps": 38.31201166357019
  },
  "download": {
    "N": 20,
    "P50": 1860370065,
    "P99": 3332902244,
    "Mean": 2018622212,
    "MBps": 120.9741903887888
  },
  "files": 20,
  "size": 67108864,
  "concurrency": 4
}
```

</details>

```mermaid
xychart-beta
    title "Upload throughput, 20 x 64 MiB files, 4 at once (MiB/s)"
    x-axis ["fan-out A", "fan-out B", "pipeline A", "pipeline B"]
    y-axis "MiB/s" 0 --> 45
    bar [19.0, 19.4, 38.3, 38.3]
```

### Interpretation

- **Uploads are about 2x faster with the pipeline.** Throughput rose from 19.0–19.4 to 38.3 MiB/s, and p50 fell from 13.3–13.4 s to 6.8 s. The fan-out path is store-and-forward. In the storage logs of an earlier fan-out attempt, made before the reconciler workaround (its upload path is the same), the primary took 4.6 s to receive and store a 64 MiB chunk. Only then did it start the two replica copies, which took another 6.8 s. The pipeline forwards each 64 KiB packet as it arrives, so the three writes overlap, and a chunk takes about as long as its slowest node.
- **Pipeline upload latency is much tighter.** Its p99 is within 1% of its p50 (6.87–6.89 s against 6.84–6.85 s). The fan-out p99 is 4–9% above its p50. In the fan-out path, the primary's replica copies compete with the next uploads for the same disk and CPU.
- **Downloads are slower on `HEAD`: 121–130 MiB/s against 218–254 MiB/s.** The write path does not explain this, since both refs read each chunk from one replica. Three read-path differences may. None of them was isolated, so their shares are unknown.
  - **Client fsync, likely the main cost.** The `HEAD` client fsyncs each downloaded file before renaming it into place (`client/internal/service/download.go`), so a download is never left half-written. `v0-fanout` does not. The client's temp dir is on the same ext4 persistent disk the storage nodes use, so each fsync of 64 MiB competes with the three other downloads for that disk. That also fits `HEAD`'s noisier download p99 (2.99–3.33 s).
  - **Server-side verification, cheap.** A `HEAD` storage node checks each 64 KiB block of a chunk against its stored CRC32C as it serves a read, so that a corrupt replica is reported and repaired (Guarantee 3). CRC32C is cheap next to a 64 MiB disk read. `v0-fanout`'s `GetChunk` does no check.
  - **Read hot-spotting.** The `HEAD` client tries a chunk's replicas in the order metadata returns them, with no shuffle. Placement returns them in sorted order, so most reads go to the same node. In run B, `storage-1` served 17 of the 20 `GetChunk` calls; the split was 17/2/1. On `v0-fanout` it was 10/7/3. On `HEAD`, one process does most of the read work, while the other two sit mostly idle.
- **Limits.** Everything shares 2 vCPUs and one disk over loopback, so the numbers measure the software path under contention, not a network. With real links between nodes, the pipeline also saves the primary's outbound bandwidth: each node sends a chunk once, where a fan-out primary sends it RF−1 times. Loopback cannot show that. Two runs show the spread above; there are not enough runs for confidence intervals.

### Pending Plan 5: latency-aware vs naive ordering

Plan 5 adds topology. Then chain order can follow measured latency or zones instead of the order placement returns. The benchmark for it will run `dfs-bench` against the same cluster shape with per-node delay (`--netem`, or the same delay injected per node), and compare latency-aware against naive chain ordering on upload p50, p99 and MB/s. Guarantee 2's zone-spread clause is pending Plan 5 for the same reason; see [GUARANTEES.md](GUARANTEES.md).

Related follow-ups, also for Plan 5:

- **Download replica order is never shuffled (read hot-spotting).** The client reads each chunk from its replicas in placement order (see "Interpretation" above). The fix, shuffling or latency-ordering the replicas, belongs with latency-aware ordering. This change leaves the client as it is.

## Chaos acceptance

**Command:** `make chaos SEEDS=1-20`, which runs the 7 scenarios with seeds 1 to 20, 140 runs in all (see [GUARANTEES.md, "The chaos harness"](GUARANTEES.md#the-chaos-harness)).

**Commit:** `4eafe57`, which includes all the final review fixes (see "The final review fixes" below).

**Result:** 140/140 runs passed, and `make chaos` exited 0. Every run's FSM samples covered 100% of the judged window (`liveness=100.0%`).

| Scenario | Passed | Ops per run | Ambiguous ops | Acknowledged Puts | Files verified at the end |
|---|---:|---:|---:|---:|---:|
| `kill-storage` | 20/20 | 3208–3502 | 0 | 326–363 | 21–29 |
| `isolate-storage` | 20/20 | 3261–3618 | 0 | 325–367 | 21–29 |
| `isolate-leader` | 20/20 | 1466–14987 | 28–37 | 93–156 | 0–9 |
| `kill-meta` | 20/20 | 2361–3438 | 0–26 | 185–335 | 10–23 |
| `slow-link` | 20/20 | 2489–3038 | 0 | 246–322 | 19–29 |
| `flip-byte` | 20/20 | 3066–3515 | 0 | 324–353 | 21–30 |
| `mixed` | 20/20 | 2518–3350 | 0–30 | 159–355 | 5–27 |
| **Total** | **140/140** | | | | |

- Ranges are min–max over the 20 seeds.
- "Files verified at the end" is the number of names `CheckDownloads` required to hold a file, each downloaded and matched against its Put's SHA-256. It excludes the pinned file, which is checked separately. No run had optional names (the `+0` in the summary lines).
- In `flip-byte`, 7 to 9 bytes were flipped per run. Every flipped chunk was still live at the end, except one in each of 3 seeds, whose chunk had been deleted (`flips_live=8/9`). Every live flip passed `CheckFlipsRepaired`.

### The final review fixes

The final review fixes, after `7134b7e`, changed the harness and the code under test. Node RPCs wait for a new leader's FSM to catch up. A storage node releases a repair's in-flight slot before it reports. The harness adds three checks: `CheckDeletesReclaimed`, `CheckNonVacuous`, and FSM sampling for `CheckNoFalseDeaths`. All three passed in every one of the 140 runs above.

`CheckNonVacuous` sets a floor of 20 acknowledged Puts and 200 definite operations per run. The lowest acknowledged-Put count was 93 (`isolate-leader` seed 6). The summary line prints total and ambiguous operations, not definite ones; the lowest total was 1466 operations, 37 of them ambiguous, in the same run. Both are far above the floor.

### Earlier acceptance runs

- **`5ab1ab9`, before the final review fixes: 140/140.** Its code is identical to `fcae7be`. It ran without the three checks above.
- **`9b8be89`: 139/140.** The one failure, `mixed` seed 5, was a production bug, not a harness fault. A storage node's report of a repair result was lost during a leader election, so metadata never recorded the repair. `fcae7be` fixed it: the storage node now retries the report until metadata records it.

### Per-seed counts for the leader-changing scenarios

These are the counts that [GUARANTEES.md](GUARANTEES.md) points to for Guarantee 1 (thin end-of-run coverage under `isolate-leader`) and Guarantee 8 (ambiguous operations), from the `4eafe57` run. "Ambig." is the number of ambiguous operations, and "Files" is the number of files `CheckDownloads` verified at the end.

| Seed | `isolate-leader` ambig. | `isolate-leader` files | `kill-meta` ambig. | `kill-meta` files | `mixed` ambig. | `mixed` files |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 28 | 8 | 21 | 10 | 11 | 20 |
| 2 | 34 | 2 | 22 | 11 | 0 | 22 |
| 3 | 33 | 4 | 10 | 19 | 6 | 19 |
| 4 | 36 | 0 | 15 | 15 | 8 | 27 |
| 5 | 28 | 7 | 17 | 12 | 0 | 21 |
| 6 | 37 | 7 | 14 | 17 | 9 | 26 |
| 7 | 31 | 6 | 9 | 20 | 0 | 21 |
| 8 | 34 | 2 | 4 | 22 | 0 | 23 |
| 9 | 34 | 1 | 6 | 21 | 0 | 26 |
| 10 | 33 | 2 | 4 | 22 | 17 | 18 |
| 11 | 34 | 4 | 12 | 19 | 5 | 22 |
| 12 | 28 | 7 | 15 | 14 | 10 | 19 |
| 13 | 31 | 4 | 17 | 17 | 16 | 16 |
| 14 | 34 | 5 | 7 | 20 | 4 | 22 |
| 15 | 32 | 5 | 6 | 18 | 10 | 21 |
| 16 | 31 | 4 | 26 | 12 | 14 | 15 |
| 17 | 29 | 7 | 21 | 11 | 11 | 19 |
| 18 | 29 | 9 | 0 | 23 | 10 | 19 |
| 19 | 29 | 5 | 6 | 22 | 5 | 22 |
| 20 | 30 | 2 | 14 | 17 | 30 | 5 |
