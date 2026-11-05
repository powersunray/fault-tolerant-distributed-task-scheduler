#!/usr/bin/env bash
set -euo pipefail
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/lib/demo-common.sh"
init_demo
submit_task "normal-$DEMO_RUN_ID" 'FIBONACCI 10'
wait_task "$DEMO_TASK_ID" COMPLETED 1
worker=$(printf '%s' "$DEMO_STATUS" | field worker)
assert_equal "$(printf '%s' "$DEMO_STATUS" | field result)" 55 'Fibonacci result'
wait_until 'committed start acknowledged by worker' log_contains "$worker" "RUNNING taskId=$DEMO_TASK_ID attempt=1"
printf '[normal] RUNNING acknowledged by %s; %s\n' "$worker" "$DEMO_STATUS"
duplicate=$(client_cli submit "normal-$DEMO_RUN_ID" 'FIBONACCI 10')
assert_equal "$(printf '%s' "$duplicate" | field task_id)" "$DEMO_TASK_ID" 'idempotent task ID'
printf '[PASS] normal: ready_leader=%s worker=%s attempt=1 status=COMPLETED result=55 duplicate_task_id=%s\n' \
    "$DEMO_LEADER" "$worker" "$DEMO_TASK_ID"
