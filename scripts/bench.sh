#!/bin/bash
# Benchmark one git ref: build its metadata and storage nodes, run them
# natively on fixed loopback ports (1 metadata, 3 storage), run dfs-bench
# against them and write .bench/<label>.json. Everything the script starts
# (processes, worktree, data, netem qdisc) is torn down on every exit path.
set -Eeuo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BENCH_DIR="$ROOT_DIR/.bench"

META_GRPC_ADDR="127.0.0.1:15001"
META_RAFT_ADDR="127.0.0.1:15002"
STORAGE_ADDRS=("127.0.0.1:15101" "127.0.0.1:15102" "127.0.0.1:15103")
# Seconds to wait after every port is open, for the metadata node to elect
# itself and for the storage nodes to register and heartbeat.
SETTLE_SECONDS="${BENCH_SETTLE_SECONDS:-10}"

usage() {
    cat << EOF
Usage: $0 <ref> [--label L] [--netem DELAY]
       $0 compare A.json B.json

  <ref>           git ref to benchmark (HEAD builds the current working tree)
  --label L       name of the run and of .bench/L.json (default: the ref)
  --netem DELAY   add DELAY (e.g. 5ms) to every packet on lo with tc netem
                  for the run; needs passwordless sudo
  compare         print a markdown table comparing two result files (jq)

Environment:
  BENCH_FLAGS           extra dfs-bench flags, e.g. "-files 5 -size 8388608"
  BENCH_SETTLE_SECONDS  wait after startup before benchmarking (default 10)
EOF
}

# compare A B prints a markdown table of two dfs-bench result files.
compare() {
    command -v jq > /dev/null 2>&1 || {
        echo "Error: jq is required for the comparison table." >&2
        exit 1
    }
    jq -rs '
        def ms: . / 1e6 | . * 10 | round / 10;
        def r1: . * 10 | round / 10;
        "| run | ref | files x size | upload p50 (ms) | upload p99 (ms) | upload MB/s | download p50 (ms) | download p99 (ms) | download MB/s |",
        "|---|---|---|---:|---:|---:|---:|---:|---:|",
        (.[] | "| \(.label) | \(.ref) | \(.files) x \(.size / 1048576) MiB, c=\(.concurrency) | \(.upload.P50 | ms) | \(.upload.P99 | ms) | \(.upload.MBps | r1) | \(.download.P50 | ms) | \(.download.P99 | ms) | \(.download.MBps | r1) |")
    ' "$@"
}

port_open() {
    (exec 3<> "/dev/tcp/${1%:*}/${1##*:}") 2> /dev/null
}

# has_env FILE NAME succeeds when the Go config FILE reads env var NAME.
has_env() {
    grep -q "\"$2\"" "$1"
}

PIDS=()
WORKTREE=""
DATA_DIR=""
BIN_DIR=""
NETEM_ADDED=false

# any_alive succeeds while any process in PIDS is still running.
any_alive() {
    local pid
    for pid in "${PIDS[@]}"; do
        if kill -0 "$pid" 2> /dev/null; then return 0; fi
    done
    return 1
}

cleanup() {
    local status=$?
    trap - EXIT INT TERM HUP
    if [[ ${#PIDS[@]} -gt 0 ]]; then
        kill "${PIDS[@]}" 2> /dev/null || true
        # Storage nodes drain for up to their shutdown timeout (15s).
        for _ in $(seq 1 40); do
            any_alive || break
            sleep 0.5
        done
        kill -9 "${PIDS[@]}" 2> /dev/null || true
        wait "${PIDS[@]}" 2> /dev/null || true
    fi
    if [[ "$NETEM_ADDED" == true ]]; then
        sudo -n tc qdisc del dev lo root netem || echo "Warning: could not remove the netem qdisc on lo" >&2
    fi
    if [[ -n "$WORKTREE" ]]; then
        git -C "$ROOT_DIR" worktree remove --force "$WORKTREE" 2> /dev/null || rm -rf "$WORKTREE"
    fi
    if [[ -n "$DATA_DIR" ]]; then rm -rf "$DATA_DIR"; fi
    if [[ -n "$BIN_DIR" ]]; then rm -rf "$BIN_DIR"; fi
    exit "$status"
}

# start NAME BINARY ENV... launches BINARY in the background, logging to
# LOG_DIR/NAME.log, and records its PID for cleanup.
start() {
    local name="$1" bin="$2"
    shift 2
    env "$@" "$bin" > "$LOG_DIR/$name.log" 2>&1 < /dev/null &
    PIDS+=("$!")
}

# wait_port ADDR NAME PID waits up to 30s for PID to listen on ADDR.
wait_port() {
    local addr="$1" name="$2" pid="$3"
    for _ in $(seq 1 60); do
        if ! kill -0 "$pid" 2> /dev/null; then
            echo "Error: $name exited during startup; see $LOG_DIR/$name.log" >&2
            return 1
        fi
        if port_open "$addr"; then return 0; fi
        sleep 0.5
    done
    echo "Error: $name did not listen on $addr; see $LOG_DIR/$name.log" >&2
    return 1
}

REF=""
LABEL=""
NETEM=""
if [[ "${1:-}" == compare ]]; then
    shift
    [[ $# -eq 2 ]] || {
        usage >&2
        exit 1
    }
    compare "$@"
    exit 0
fi
while [[ $# -gt 0 ]]; do
    case "$1" in
        --label)
            LABEL="${2:?--label needs a value}"
            shift 2
            ;;
        --netem)
            NETEM="${2:?--netem needs a delay, e.g. 5ms}"
            shift 2
            ;;
        -h | --help)
            usage
            exit 0
            ;;
        -*)
            echo "Unknown option: $1" >&2
            usage >&2
            exit 1
            ;;
        *)
            [[ -z "$REF" ]] || {
                echo "Only one ref may be given." >&2
                exit 1
            }
            REF="$1"
            shift
            ;;
    esac
done
[[ -n "$REF" ]] || {
    usage >&2
    exit 1
}
# SAFE_REF and the label name files and directories under .bench that are
# deleted (rm -rf), so each must be one plain path component.
plain_component() {
    [[ "$1" =~ ^[A-Za-z0-9._-]+$ && "$1" != *..* && "$1" != . ]]
}
# Every other character of the ref (/, ~, ^, @, {, ...) becomes '-'.
SAFE_REF="$(printf '%s' "$REF" | tr -c 'A-Za-z0-9._-' '-')"
if ! plain_component "$SAFE_REF"; then
    echo "Error: ref $REF gives no safe directory name ($SAFE_REF); it must not contain '..'" >&2
    exit 1
fi
LABEL="${LABEL:-$SAFE_REF}"
if ! plain_component "$LABEL"; then
    echo "Error: --label must be letters, digits, '.', '_' or '-', without '..': $LABEL" >&2
    exit 1
fi
SHA="$(git -C "$ROOT_DIR" rev-parse --short "$REF^{commit}")"
# HEAD builds the working tree, so record whether it had local changes.
if [[ "$REF" == HEAD && -n "$(git -C "$ROOT_DIR" status --porcelain --untracked-files=no)" ]]; then
    SHA="$SHA-dirty"
fi

busy=()
for addr in "$META_GRPC_ADDR" "$META_RAFT_ADDR" "${STORAGE_ADDRS[@]}"; do
    if port_open "$addr"; then busy+=("$addr"); fi
done
if [[ ${#busy[@]} -gt 0 ]]; then
    echo "Error: already in use by another process: ${busy[*]}" >&2
    exit 1
fi

if [[ -n "$NETEM" ]] && ! sudo -n true 2> /dev/null; then
    echo "Error: --netem needs passwordless sudo to run 'tc qdisc add dev lo root netem'." >&2
    exit 1
fi

trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
trap 'exit 129' HUP
mkdir -p "$BENCH_DIR"

if [[ "$REF" == HEAD ]]; then
    SRC="$ROOT_DIR"
else
    SRC="$BENCH_DIR/$SAFE_REF"
    if [[ -e "$SRC" ]]; then
        git -C "$ROOT_DIR" worktree remove --force "$SRC" 2> /dev/null || rm -rf "$SRC"
    fi
    WORKTREE="$SRC"
    echo "==> worktree $SRC at $REF ($SHA)"
    # -f: a worktree removed by hand may still be registered at this path.
    git -C "$ROOT_DIR" worktree add -f --detach --quiet "$SRC" "$REF"
    mkdir -p "$SRC/cmd"
    rm -rf "$SRC/cmd/dfs-bench"
    cp -r "$ROOT_DIR/cmd/dfs-bench" "$SRC/cmd/dfs-bench"
fi

BIN_DIR="$BENCH_DIR/$SAFE_REF-bin"
DATA_DIR="$BENCH_DIR/$SAFE_REF-data"
LOG_DIR="$BENCH_DIR/$LABEL-logs"
rm -rf "$DATA_DIR" "$LOG_DIR"
mkdir -p "$BIN_DIR" "$DATA_DIR" "$LOG_DIR"

echo "==> building $REF ($SHA)"
(cd "$SRC" && go build -o "$BIN_DIR/metadata" ./metadata/cmd &&
    go build -o "$BIN_DIR/storage" ./storage/cmd &&
    go build -o "$BIN_DIR/dfs-bench" ./cmd/dfs-bench)

# Config env names differ between refs; set only the ones this ref reads.
META_CFG="$SRC/metadata/config.go"
STORAGE_CFG="$SRC/storage/config.go"
meta_env=(
    METADATA_NODE_ID=bench-meta-1
    METADATA_GRPC_ADDR="$META_GRPC_ADDR"
    METADATA_RAFT_ADDR="$META_RAFT_ADDR"
    METADATA_RAFT_DIR="$DATA_DIR/metadata-1/raft"
    METADATA_BOOTSTRAP=true
)
if has_env "$META_CFG" METADATA_GRPC_ADVERTISE; then meta_env+=(METADATA_GRPC_ADVERTISE="$META_GRPC_ADDR"); fi
if has_env "$META_CFG" METADATA_RAFT_ADVERTISE; then meta_env+=(METADATA_RAFT_ADVERTISE="$META_RAFT_ADDR"); fi
# v0-fanout's reconciler checks each storage node, RECONCILE_DELAY (30s)
# after it registers, against the chunk list it reported at registration.
# Chunks committed in between are then marked missing on every replica and
# their downloads fail. Push it past the benchmark; it is not on the write
# or read path being measured.
if has_env "$META_CFG" METADATA_RECONCILE_DELAY; then meta_env+=(METADATA_RECONCILE_DELAY=24h); fi

if [[ -n "$NETEM" ]]; then
    echo "==> netem: delay $NETEM on lo"
    sudo -n tc qdisc add dev lo root netem delay "$NETEM"
    NETEM_ADDED=true
fi

echo "==> starting 1 metadata + ${#STORAGE_ADDRS[@]} storage nodes (logs: $LOG_DIR)"
start metadata-1 "$BIN_DIR/metadata" "${meta_env[@]}"
wait_port "$META_GRPC_ADDR" metadata-1 "${PIDS[-1]}"

for i in "${!STORAGE_ADDRS[@]}"; do
    n=$((i + 1))
    addr="${STORAGE_ADDRS[$i]}"
    storage_env=(
        STORAGE_NODE_ID="bench-storage-$n"
        STORAGE_GRPC_ADDR="$addr"
        STORAGE_METADATA_ADDRS="$META_GRPC_ADDR"
        STORAGE_DATA_DIR="$DATA_DIR/storage-$n"
    )
    if has_env "$STORAGE_CFG" STORAGE_ADVERTISE_ADDR; then storage_env+=(STORAGE_ADVERTISE_ADDR="$addr"); fi
    start "storage-$n" "$BIN_DIR/storage" "${storage_env[@]}"
done
for i in "${!STORAGE_ADDRS[@]}"; do
    wait_port "${STORAGE_ADDRS[$i]}" "storage-$((i + 1))" "${PIDS[$((i + 1))]}"
done
sleep "$SETTLE_SECONDS"

echo "==> dfs-bench ($LABEL)"
# shellcheck disable=SC2086 # BENCH_FLAGS is a list of flags
"$BIN_DIR/dfs-bench" -meta "$META_GRPC_ADDR" -label "$LABEL" -ref "$REF@$SHA" \
    -out "$BENCH_DIR/$LABEL.json" ${BENCH_FLAGS:-}
echo "==> wrote $BENCH_DIR/$LABEL.json"
cat "$BENCH_DIR/$LABEL.json"
