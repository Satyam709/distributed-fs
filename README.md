# distributed-fs

A distributed file system in Go. A Raft-replicated metadata cluster tracks files, chunks and nodes. Storage nodes hold the chunks and replicate them to each other in a write pipeline. A CLI, a Go SDK and a web console sit on top.

How it works: [docs/architecture.md](docs/architecture.md).

## Requirements

- Go 1.25+
- Node.js 24 and npm, only to build the web console UI
- Docker with Compose, only for the containerised cluster
- [buf](https://buf.build/docs/installation/), only to regenerate protobuf code
- golangci-lint v2, only for `make lint`

## Build

```bash
make build-all     # bin/metadata, bin/storage, bin/client/dfs-cli, bin/dfs-console
```

`build-all` builds the web UI with npm. To skip it, build the server binaries on their own: `make build-metadata build-storage build-client`.

## Run a local cluster

### Without Docker

```bash
scripts/local-cluster.sh up          # 1 metadata node, 3 storage nodes, the console
scripts/local-cluster.sh up -s 5     # 5 storage nodes
scripts/local-cluster.sh status
scripts/local-cluster.sh down        # stop; add --wipe to delete the data
```

| Process | Address |
|---|---|
| metadata (gRPC) | `127.0.0.1:4001` |
| storage nodes | `127.0.0.1:4101`, `4102`, … |
| console | http://127.0.0.1:8080, password `admin` (set `CONSOLE_PASSWORD` to change it) |

Data and logs go to `.local-cluster/`. The ports are fixed, so `up` fails if any of them is taken.

### With Docker Compose

```bash
scripts/run-cluster.sh -m 3 -s 5 -C up -d --build   # 3 metadata, 5 storage, console on :8080
docker compose -f scripts/docker-compose.yml logs -f
docker compose -f scripts/docker-compose.yml down
```

`-m` and `-s` set the node counts, `-C` adds the console and `-c` adds a client container. Any other arguments go to `docker compose`.

## Use it

```bash
export METADATA_ADDRS=127.0.0.1:4001

bin/client/dfs-cli upload --file ./data.csv --name reports/data.csv
bin/client/dfs-cli list --prefix reports/
bin/client/dfs-cli download --name reports/data.csv --out ./data.csv
bin/client/dfs-cli delete --id <file-id>              # the ID is printed by upload and list
bin/client/dfs-cli upload --file ./data.csv --resume  # finish an interrupted upload
```

Programs can use the SDK in `client/dfsclient` instead. The CLI is a thin wrapper over it.

## Test

```bash
make test-all              # unit tests
make integration-test      # in-process clusters, about 5 minutes
make chaos SEEDS=1-3       # fault-injection scenarios with a linearizability check
make console-web-check     # web UI lint, typecheck, tests and build
make lint fmt-check
```

## Docs

| Topic | File |
|---|---|
| Architecture | [docs/architecture.md](docs/architecture.md) |
| Configuration (all components) | [docs/configuration.md](docs/configuration.md) |
| Metadata node | [docs/metadata.md](docs/metadata.md) |
| Storage node and the write pipeline | [docs/storage.md](docs/storage.md) |
| Client and SDK | [docs/client.md](docs/client.md) |
| Web console | [docs/console.md](docs/console.md) |
| Guarantees and the tests that check them | [docs/GUARANTEES.md](docs/GUARANTEES.md) |
| Benchmarks and chaos results | [docs/EVALUATION.md](docs/EVALUATION.md) |

## Limitations

- Files are write-once: no appends or in-place updates.
- gRPC traffic is plaintext and unauthenticated; the console has a single admin password.
- Placement ignores zones and network distance.
