#!/usr/bin/env bash
set -euo pipefail
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/lib/demo-common.sh"
init_demo
submit_task "worker-failure-$DEMO_RUN_ID" "SLEEP $DEMO_TASK_SLEEP_MS"
wait_task "$DEMO_TASK_ID" RUNNING 1
original=$(printf '%s' "$DEMO_STATUS" | field worker)
printf '[failure] task_id=%s original_worker=%s attempt=1; killing worker\n' "$DEMO_TASK_ID" "$original"
killed=$(now_ms)
dc kill -s SIGKILL "$original"
wait_until 'committed unavailable-worker requeue' scheduler_log_contains "TASK_REQUEUED reason=WORKER_UNAVAILABLE taskId=$DEMO_TASK_ID"
metric worker-failure worker_kill_to_requeue_ms "$killed" "$DEMO_LEADER" "$DEMO_LEADER" "$original" 1
wait_task "$DEMO_TASK_ID" RUNNING 2
replacement=$(printf '%s' "$DEMO_STATUS" | field worker)
[[ "$replacement" != "$original" ]] || fail 'Task returned to killed worker'
metric worker-failure worker_kill_to_attempt2_running_ms "$killed" "$DEMO_LEADER" "$DEMO_LEADER" "$replacement" 2
printf '[recovery] original_worker=%s replacement_worker=%s attempt=2\n' "$original" "$replacement"
wait_task "$DEMO_TASK_ID" COMPLETED 2
assert_equal "$(printf '%s' "$DEMO_STATUS" | field result)" "Slept $DEMO_TASK_SLEEP_MS ms" 'result'
metric worker-failure worker_kill_to_completion_ms "$killed" "$DEMO_LEADER" "$DEMO_LEADER" "$replacement" 2
printf '[PASS] worker failure: %s\n' "$DEMO_STATUS"
printf '[evidence] Stale attempt-1 replay rejection is covered by FullSystemProcessIT; no demo backdoor is used.\n'
