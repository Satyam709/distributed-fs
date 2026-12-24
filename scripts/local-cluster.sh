#!/bin/bash
# Run a DFS cluster natively (no Docker): 1 metadata node, N storage nodes
# and the web console, all on 127.0.0.1. State lives in ./.local-cluster/.
set -Eeuo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
STATE_DIR="$ROOT_DIR/.local-cluster"
PID_FILE="$STATE_DIR/pids"
LOG_DIR="$STATE_DIR/logs"

STORAGE_NODE_COUNT=3
WIPE=false

METADATA_GRPC_ADDR="127.0.0.1:4001"
METADATA_RAFT_ADDR="127.0.0.1:5001"
STORAGE_BASE_PORT=4100
CONSOLE_ADDR="127.0.0.1:8080"

# Sample node locations, cycled over the storage nodes: "zone|region|lat,lon".
# scripts/run-cluster.sh uses the same list.
CITIES=(
    "blr-a|in-south|12.97,77.59"       # Bengaluru
    "fra-a|eu-central|50.11,8.68"      # Frankfurt
    "iad-a|us-east|38.03,-78.48"       # Virginia
    "gru-a|sa-east|-23.55,-46.63"      # São Paulo
    "nrt-a|ap-northeast|35.68,139.69"  # Tokyo
    "syd-a|ap-southeast|-33.87,151.21" # Sydney
)
METADATA_LOCATION="bom-a|in-west|19.08,72.88" # Mumbai

usage() {
    cat <<EOF
Usage: $0 up [-s N] | down [--wipe] | status

Commands:
  up        Build bin/metadata, bin/storage and bin/dfs-console (with the
            web UI), then start 1 metadata node, N storage nodes and the
            console on http://$CONSOLE_ADDR
  down      Stop every process started by 'up'
  status    Show which processes are running

Options:
  -s, --storage-count N   Number of storage nodes for 'up' (default: 3)
  --wipe                  With 'down': also delete $STATE_DIR (data and logs)
  -h, --help              Show this help message

Environment:
  CONSOLE_PASSWORD        Console admin password (default: admin)
EOF
}

# binary_for NAME prints the binary a pid-file entry named NAME runs.
binary_for() {
    case "$1" in
        metadata-*) echo "$ROOT_DIR/bin/metadata" ;;
        storage-*) echo "$ROOT_DIR/bin/storage" ;;
        dfs-console) echo "$ROOT_DIR/bin/dfs-console" ;;
        *) return 1 ;;
    esac
}

# ours NAME PID succeeds only when PID is alive and still runs the binary
# NAME was started with. The pid file can outlive its processes (a crash or
# reboot), and a reused PID must never be signalled.
ours() {
    local name="$1" pid="$2" bin args
    [[ "$pid" =~ ^[0-9]+$ ]] || return 1
    bin="$(binary_for "$name")" || return 1
    args="$(ps -o args= -p "$pid" 2> /dev/null)" || return 1
    [[ "${args%% *}" == "$bin" ]]
}

# running_pids prints the PIDs from the pid file that are still ours.
running_pids() {
    [[ -f "$PID_FILE" ]] || return 0
    local name pid
    while read -r name pid; do
        if ours "$name" "$pid"; then echo "$pid"; fi
    done < "$PID_FILE"
}

# location_env ENTRY prints DFS_ZONE=.. DFS_REGION=.. DFS_GEO=.. for env(1).
location_env() {
    local zone region geo
    IFS='|' read -r zone region geo <<< "$1"
    echo "DFS_ZONE=$zone" "DFS_REGION=$region" "DFS_GEO=$geo"
}

# port_open HOST:PORT succeeds when something accepts TCP connections there.
port_open() {
    (exec 3<> "/dev/tcp/${1%:*}/${1##*:}") 2> /dev/null
}

# pid_of NAME prints the PID the pid file records for NAME.
pid_of() {
    awk -v n="$1" '$1 == n { print $2 }' "$PID_FILE"
}

# wait_port HOST:PORT NAME waits up to 30s for NAME to listen on HOST:PORT.
# It fails as soon as NAME's process is gone, and also when the port opens
# but the process is not alive and ours a second later: an open port alone
# may belong to someone else (check_ports_free catches that before startup).
wait_port() {
    local addr="$1" name="$2" pid
    pid="$(pid_of "$name")"
    for _ in $(seq 1 60); do
        if ! ours "$name" "$pid"; then
            echo "Error: $name (pid $pid) exited during startup; see $LOG_DIR/$name.log" >&2
            return 1
        fi
        if port_open "$addr"; then
            # A process that lost the port to someone else exits on its
            # failed bind; give it a moment to do so before trusting it.
            sleep 1
            if ours "$name" "$pid"; then return 0; fi
            echo "Error: $addr is open but $name (pid $pid) is not running; see $LOG_DIR/$name.log" >&2
            return 1
        fi
        sleep 0.5
    done
    echo "Error: $name did not start listening on $addr; see $LOG_DIR/$name.log" >&2
    return 1
}

# check_ports_free fails, naming them, if any address 'up' would listen on
# is already taken by another process.
check_ports_free() {
    local addr busy=()
    for addr in "$METADATA_GRPC_ADDR" "$METADATA_RAFT_ADDR" "$CONSOLE_ADDR" \
        $(for i in $(seq 1 "$STORAGE_NODE_COUNT"); do echo "127.0.0.1:$((STORAGE_BASE_PORT + i))"; done); do
        if port_open "$addr"; then busy+=("$addr"); fi
    done
    if [[ ${#busy[@]} -gt 0 ]]; then
        echo "Error: already in use by another process: ${busy[*]}" >&2
        return 1
    fi
}

# start NAME BINARY ENV... launches BINARY detached, logging to LOG_DIR.
start() {
    local name="$1" bin="$2"
    shift 2
    # setsid detaches the process so it outlives this script's session.
    env "$@" setsid "$bin" > "$LOG_DIR/$name.log" 2>&1 < /dev/null &
    echo "$name $!" >> "$PID_FILE"
    echo "  started $name (pid $!)"
}

build() {
    if ! command -v npm > /dev/null 2>&1 && [[ -s "$HOME/.nvm/nvm.sh" ]]; then
        # shellcheck disable=SC1091
        source "$HOME/.nvm/nvm.sh"
    fi
    echo "Building binaries..."
    make -C "$ROOT_DIR" build-metadata build-storage build-console
}

cmd_up() {
    if [[ -n "$(running_pids)" ]]; then
        echo "Error: the local cluster is already running; run '$0 down' first." >&2
        exit 1
    fi
    check_ports_free || exit 1
    build

    mkdir -p "$LOG_DIR"
    : > "$PID_FILE"
    # If anything below fails, stop what was already started.
    trap 'echo "Startup failed; stopping started processes." >&2; cmd_down' ERR

    echo "Starting metadata-1..."
    # shellcheck disable=SC2046 # location_env yields separate words
    start metadata-1 "$ROOT_DIR/bin/metadata" \
        METADATA_NODE_ID=metadata-1 \
        METADATA_GRPC_ADDR="$METADATA_GRPC_ADDR" \
        METADATA_GRPC_ADVERTISE="$METADATA_GRPC_ADDR" \
        METADATA_RAFT_ADDR="$METADATA_RAFT_ADDR" \
        METADATA_RAFT_ADVERTISE="$METADATA_RAFT_ADDR" \
        METADATA_RAFT_DIR="$STATE_DIR/metadata-1/raft" \
        METADATA_BOOTSTRAP=true \
        $(location_env "$METADATA_LOCATION")
    wait_port "$METADATA_GRPC_ADDR" metadata-1

    echo "Starting $STORAGE_NODE_COUNT storage nodes..."
    local i addr
    for i in $(seq 1 "$STORAGE_NODE_COUNT"); do
        addr="127.0.0.1:$((STORAGE_BASE_PORT + i))"
        # shellcheck disable=SC2046
        start "storage-$i" "$ROOT_DIR/bin/storage" \
            STORAGE_NODE_ID="storage-$i" \
            STORAGE_GRPC_ADDR="$addr" \
            STORAGE_ADVERTISE_ADDR="$addr" \
            STORAGE_METADATA_ADDRS="$METADATA_GRPC_ADDR" \
            STORAGE_DATA_DIR="$STATE_DIR/storage-$i" \
            $(location_env "${CITIES[$(((i - 1) % ${#CITIES[@]}))]}")
    done
    for i in $(seq 1 "$STORAGE_NODE_COUNT"); do
        wait_port "127.0.0.1:$((STORAGE_BASE_PORT + i))" "storage-$i"
    done

    echo "Starting dfs-console..."
    local hash
    hash="$(printf '%s\n' "${CONSOLE_PASSWORD:-admin}" | "$ROOT_DIR/bin/dfs-console" hash-password)"
    start dfs-console "$ROOT_DIR/bin/dfs-console" \
        CONSOLE_HTTP_ADDR="$CONSOLE_ADDR" \
        CONSOLE_METADATA_ADDRS="$METADATA_GRPC_ADDR" \
        CONSOLE_ADMIN_PASSWORD_HASH="$hash"
    wait_port "$CONSOLE_ADDR" dfs-console
    trap - ERR

    echo ""
    echo "Local cluster is up."
    echo "  Console:  http://$CONSOLE_ADDR (password: \$CONSOLE_PASSWORD, default admin)"
    echo "  Metadata: $METADATA_GRPC_ADDR"
    echo "  Logs:     $LOG_DIR"
    echo "Stop it with: $0 down [--wipe]"
}

cmd_down() {
    local pids
    pids="$(running_pids)"
    if [[ -n "$pids" ]]; then
        echo "Stopping $(echo "$pids" | wc -l) processes..."
        # shellcheck disable=SC2086 # one PID per word
        kill $pids 2> /dev/null || true
        # Storage nodes drain for up to STORAGE_SHUTDOWN_TIMEOUT (15s).
        for _ in $(seq 1 40); do
            [[ -z "$(running_pids)" ]] && break
            sleep 0.5
        done
        pids="$(running_pids)"
        if [[ -n "$pids" ]]; then
            echo "Force-killing: $pids"
            # shellcheck disable=SC2086
            kill -9 $pids 2> /dev/null || true
        fi
    else
        echo "No local cluster processes are running."
    fi
    rm -f "$PID_FILE"
    if [[ "$WIPE" == "true" ]]; then
        rm -rf "$STATE_DIR"
        echo "Wiped $STATE_DIR"
    fi
}

cmd_status() {
    if [[ ! -f "$PID_FILE" ]]; then
        echo "The local cluster is not running."
        return 0
    fi
    local name pid
    while read -r name pid; do
        if ours "$name" "$pid"; then
            printf '  %-12s pid %-8s running\n' "$name" "$pid"
        elif kill -0 "$pid" 2> /dev/null; then
            printf '  %-12s pid %-8s stale (pid reused by another process; ignored)\n' "$name" "$pid"
        else
            printf '  %-12s pid %-8s stopped\n' "$name" "$pid"
        fi
    done < "$PID_FILE"
    echo "Console: http://$CONSOLE_ADDR"
}

COMMAND=""
while [[ $# -gt 0 ]]; do
    case "$1" in
        up | down | status)
            COMMAND="$1"
            shift
            ;;
        -s | --storage-count)
            STORAGE_NODE_COUNT="${2:?-s needs a number}"
            shift 2
            ;;
        --wipe)
            WIPE=true
            shift
            ;;
        -h | --help)
            usage
            exit 0
            ;;
        *)
            echo "Unknown argument: $1" >&2
            usage >&2
            exit 1
            ;;
    esac
done

if ! [[ "$STORAGE_NODE_COUNT" =~ ^[1-9][0-9]*$ ]]; then
    echo "Error: the storage node count must be a positive integer." >&2
    exit 1
fi

case "$COMMAND" in
    up) cmd_up ;;
    down) cmd_down ;;
    status) cmd_status ;;
    *)
        usage >&2
        exit 1
        ;;
esac
