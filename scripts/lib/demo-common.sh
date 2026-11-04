#!/usr/bin/env bash
set -euo pipefail

DEMO_ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
DEMO_SUPPORT="$DEMO_ROOT/scripts/lib/demo-support.py"
DEMO_STACK_CREATED=0
DEMO_TMP=""

support() { python3 "$DEMO_SUPPORT" "$@"; }
now_ms() { support clock; }
field() { support field "$1"; }
fail() { printf 'FAIL: %s\n' "$*" >&2; exit 1; }
assert_equal() { [[ "$1" == "$2" ]] || fail "$3: expected '$2', got '$1'"; }
run_bounded() { support run "$DEMO_COMMAND_TIMEOUT_SECONDS" "$@"; }
dc() { run_bounded docker compose -p "$DEMO_PROJECT" -f "$DEMO_TMP/compose.json" "$@"; }
client_cli() { run_bounded "$DEMO_JAVA" -jar "$DEMO_CLIENT_JAR" "$@"; }

cleanup_demo() {
    local code=$?
    local keep_config=0
    trap - EXIT INT TERM
    if [[ "$DEMO_STACK_CREATED" == 1 ]]; then
        if [[ "$code" != 0 ]]; then dc logs --no-color --tail 60 >&2 || true; fi
        if ! dc down --remove-orphans; then
            printf 'Cleanup failed; config retained. Run: docker compose -p %s -f %s/compose.json down --remove-orphans\n' "$DEMO_PROJECT" "$DEMO_TMP" >&2
            code=1
            keep_config=1
        fi
    fi
    if [[ -n "$DEMO_TMP" && "$keep_config" == 0 ]]; then rm -rf -- "$DEMO_TMP"; fi
    exit "$code"
}

init_demo() {
    cd "$DEMO_ROOT"
    command -v python3 >/dev/null || fail 'Python 3 is required'
    command -v docker >/dev/null || fail 'Docker Compose is required'
    DEMO_JAVA=${DEMO_JAVA:-${JAVA_HOME:+$JAVA_HOME/bin/}java}
    DEMO_CLIENT_JAR=${DEMO_CLIENT_JAR:-$DEMO_ROOT/client/target/client-1.0-SNAPSHOT.jar}
    [[ -f "$DEMO_CLIENT_JAR" ]] || fail 'Build first: mvn clean package -DskipTests'
    DEMO_TIMEOUT_SECONDS=${DEMO_TIMEOUT_SECONDS:-90}
    DEMO_COMMAND_TIMEOUT_SECONDS=${DEMO_COMMAND_TIMEOUT_SECONDS:-180}
    DEMO_TASK_SLEEP_MS=${DEMO_TASK_SLEEP_MS:-15000}
    [[ "$DEMO_TIMEOUT_SECONDS" =~ ^[1-9][0-9]*$ ]] || fail 'DEMO_TIMEOUT_SECONDS must be positive'
    [[ "$DEMO_COMMAND_TIMEOUT_SECONDS" =~ ^[1-9][0-9]*$ ]] || fail 'DEMO_COMMAND_TIMEOUT_SECONDS must be positive'
    [[ "$DEMO_TASK_SLEEP_MS" =~ ^[0-9]+$ ]] && (( DEMO_TASK_SLEEP_MS >= 5000 && DEMO_TASK_SLEEP_MS <= 60000 )) \
        || fail 'DEMO_TASK_SLEEP_MS must be 5000..60000'
    DEMO_RUN_ID=${DEMO_RUN_ID:-$(support run-id)}
    DEMO_PROJECT=${DEMO_PROJECT:-nam06-demo-$DEMO_RUN_ID}
    [[ "$DEMO_PROJECT" =~ ^[a-z0-9][a-z0-9_-]*$ ]] || fail 'Invalid Compose project name'
    DEMO_RESULTS=${DEMO_RESULTS:-$DEMO_ROOT/results/nam06-recovery-metrics.csv}
    run_bounded docker info >/dev/null || fail 'Docker daemon unavailable; no runtime verification performed'
    DEMO_TMP=$(mktemp -d "${TMPDIR:-/tmp}/nam06-demo.XXXXXX")
    trap cleanup_demo EXIT
    trap 'exit 130' INT
    trap 'exit 143' TERM
    run_bounded docker compose -f "$DEMO_ROOT/docker-compose.yml" config --format json \
        | support compose "$DEMO_PROJECT" "$DEMO_TMP/compose.json"
    [[ -z "$(dc ps -aq)" ]] || fail "Project $DEMO_PROJECT already has containers; refusing to modify it"
    printf '[setup] Building isolated project %s (3 schedulers, 3 workers)\n' "$DEMO_PROJECT"
    dc build scheduler-1 worker-1
    DEMO_STACK_CREATED=1
    dc up -d --no-build
    dc ps
    wait_until 'six demo containers running' all_containers_running
    SCHEDULER_ADDRESSES=""
    local number address
    for number in 1 2 3; do
        address=$(dc port "scheduler-$number" 50051)
        [[ -n "$address" ]] || fail "Missing scheduler-$number host port"
        SCHEDULER_ADDRESSES="${SCHEDULER_ADDRESSES}${SCHEDULER_ADDRESSES:+,}node-$number@$address"
    done
    export SCHEDULER_ADDRESSES
    export CLIENT_RPC_TIMEOUT_MS=500 CLIENT_RETRY_TIMEOUT_MS=2000 CLIENT_RETRY_BACKOFF_MS=100
    wait_for_ready_leader
    wait_until 'all workers registered with ready leader' all_workers_registered
    printf '[setup] ready_leader=%s\n' "$DEMO_LEADER"
}

wait_until() {
    local description=$1
    shift
    local deadline=$(( $(now_ms) + DEMO_TIMEOUT_SECONDS * 1000 ))
    while ! "$@"; do
        (( $(now_ms) < deadline )) || fail "Timed out: $description"
        sleep 0.2
    done
}

ready_leader_found() {
    local excluded=${1:-} entry id endpoint message
    local -a entries
    IFS=',' read -r -a entries <<< "$SCHEDULER_ADDRESSES"
    for entry in "${entries[@]}"; do
        id=${entry%%@*}
        [[ "$id" != "$excluded" ]] || continue
        endpoint=${entry#*@}
        # NOT_FOUND from this single endpoint proves a ready leader served the probe.
        if message=$(SCHEDULER_ADDRESSES="$id@$endpoint" CLIENT_RETRY_TIMEOUT_MS=400 CLIENT_RPC_TIMEOUT_MS=300 \
            client_cli status nam06-readiness-probe 2>&1); then
            continue
        elif [[ "$message" == *"error=NOT_FOUND"* ]]; then
            DEMO_LEADER=$id
            return 0
        fi
    done
    return 1
}
wait_for_ready_leader() { wait_until 'ready scheduler leader' ready_leader_found "${1:-}"; }

all_containers_running() {
    local services service
    services=$(dc ps --status running --services)
    for service in scheduler-1 scheduler-2 scheduler-3 worker-1 worker-2 worker-3; do
        printf '%s\n' "$services" | grep -Fx -- "$service" >/dev/null || return 1
    done
}

service_for_node() {
    case "$1" in
        node-1) printf 'scheduler-1\n' ;;
        node-2) printf 'scheduler-2\n' ;;
        node-3) printf 'scheduler-3\n' ;;
        *) fail "Unknown configured scheduler ID: $1" ;;
    esac
}

log_contains() {
    local service=$1 needle=$2 offset=${3:-0} text
    text=$(dc logs --no-color "$service")
    printf '%s\n' "$text" | tail -n "+$((offset + 1))" | grep -F -- "$needle" >/dev/null
}
all_workers_registered() {
    local worker
    for worker in worker-1 worker-2 worker-3; do
        log_contains "$worker" "WORKER_REGISTERED leaderId=$DEMO_LEADER" || return 1
    done
}
scheduler_log_contains() {
    dc logs --no-color scheduler-1 scheduler-2 scheduler-3 | grep -F -- "$1" >/dev/null
}

read_task() {
    local id=$1 error
    if DEMO_STATUS=$(client_cli status "$id" 2>"$DEMO_TMP/client-error"); then return 0; fi
    error=$(cat "$DEMO_TMP/client-error")
    case "$error" in
        *error=UNAVAILABLE*|*error=DEADLINE_EXCEEDED*) return 1 ;;
        *) fail "Status query failed: $error" ;;
    esac
}
task_matches() {
    local id=$1 wanted=$2 attempt=$3 state
    read_task "$id" || return 1
    state=$(printf '%s' "$DEMO_STATUS" | field status)
    [[ "$state" != FAILED ]] || fail "Task failed: $DEMO_STATUS"
    [[ "$state" == "$wanted" ]] || return 1
    assert_equal "$(printf '%s' "$DEMO_STATUS" | field attempt)" "$attempt" 'attempt'
}
wait_task() { wait_until "task $1 reaches $2 attempt $3" task_matches "$1" "$2" "$3"; }
submit_task() {
    local key=$1 payload=$2
    DEMO_SUBMISSION=$(client_cli submit "$key" "$payload")
    DEMO_TASK_ID=$(printf '%s' "$DEMO_SUBMISSION" | field task_id)
    [[ -n "$DEMO_TASK_ID" ]] || fail 'Empty task ID'
    printf '[submit] %s\n' "$DEMO_SUBMISSION"
}
worker_pid() {
    local container
    container=$(dc ps -q "$1")
    [[ -n "$container" ]] || fail "Worker $1 is not running"
    run_bounded docker inspect --format '{{.State.Pid}}' "$container"
}
metric() {
    local scenario=$1 name=$2 started=$3 old=$4 new=$5 worker=$6 attempt=$7
    local elapsed=$(( $(now_ms) - started ))
    support append "$DEMO_RESULTS" "$scenario" "$DEMO_RUN_ID" "$name" "$elapsed" "$old" "$new" "$worker" "$attempt"
    printf '[measurement] %s=%s\n' "$name" "$elapsed"
}
