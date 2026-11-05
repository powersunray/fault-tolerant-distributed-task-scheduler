#!/usr/bin/env bash
set -euo pipefail
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/lib/demo-common.sh"
init_demo
submit_task "leader-failure-$DEMO_RUN_ID" "SLEEP $DEMO_TASK_SLEEP_MS"
wait_task "$DEMO_TASK_ID" RUNNING 1
wait_for_ready_leader
old_leader=$DEMO_LEADER
worker=$(printf '%s' "$DEMO_STATUS" | field worker)
pid_before=$(worker_pid "$worker")
offset=$(dc logs --no-color "$worker" | wc -l | tr -d ' ')
read_task "$DEMO_TASK_ID" || fail 'Task unavailable before failure injection'
assert_equal "$(printf '%s' "$DEMO_STATUS" | field status)" RUNNING 'state before leader failure'
printf '[failure] old_leader=%s task_id=%s worker=%s worker_pid=%s attempt_before=1\n' "$old_leader" "$DEMO_TASK_ID" "$worker" "$pid_before"
killed=$(now_ms)
dc kill -s SIGKILL "$(service_for_node "$old_leader")"
wait_for_ready_leader "$old_leader"
new_leader=$DEMO_LEADER
metric leader-failure leader_kill_to_new_leader_ms "$killed" "$old_leader" "$new_leader" "$worker" 1
wait_until 'worker re-registers with replacement leader' log_contains "$worker" "WORKER_REGISTERED leaderId=$new_leader" "$offset"
metric leader-failure leader_kill_to_worker_reregister_ms "$killed" "$old_leader" "$new_leader" "$worker" 1
assert_equal "$(worker_pid "$worker")" "$pid_before" 'surviving worker PID'
wait_task "$DEMO_TASK_ID" COMPLETED 1
assert_equal "$(printf '%s' "$DEMO_STATUS" | field worker)" "$worker" 'surviving worker'
assert_equal "$(printf '%s' "$DEMO_STATUS" | field result)" "Slept $DEMO_TASK_SLEEP_MS ms" 'result'
metric leader-failure leader_kill_to_completion_ms "$killed" "$old_leader" "$new_leader" "$worker" 1
printf '[PASS] leader failure: old_leader=%s new_leader=%s worker=%s attempt_before=1 attempt_after=1 final_result=%s\n' \
    "$old_leader" "$new_leader" "$worker" "$(printf '%s' "$DEMO_STATUS" | field result)"
