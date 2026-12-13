#!/usr/bin/env bash
# 端到端演示：模拟上游向 TASK_SCHEDULE 投递任务，然后观察任务状态与资源池
#   ./scripts/demo.sh            投递全部演示任务并等待结束
#   ./scripts/demo.sh T1001 ...  只投递指定任务
set -euo pipefail
cd "$(dirname "$0")/.."

API="${API:-http://localhost:18080}"
TASKS=("$@")
if [ ${#TASKS[@]} -eq 0 ]; then
  TASKS=(T1001 T1002 T1003 T1004 T1005 T2001-FAIL-ALGO-B T2002-STALL-ALGO-A T2003-MISSING-OSS T9999-NOT-IN-BIZ)
fi

psql_q() {
  docker compose exec -T postgres psql -U sched -d sched -At -F ' | ' -c "$1"
}

echo ">>> publish ${#TASKS[@]} task messages via ${API}"
for t in "${TASKS[@]}"; do
  curl -sf -X POST "${API}/scheduler/v1/dev/tasks/${t}/publish" >/dev/null && echo "    published ${t}"
done

in_list=$(printf "'%s'," "${TASKS[@]}"); in_list="${in_list%,}"
echo ">>> waiting for tasks to reach COMPLETED / FAILED (Ctrl-C to stop watching)"
for i in $(seq 1 120); do
  pending=$(psql_q "SELECT count(*) FROM (SELECT unnest(ARRAY[${in_list}]) AS id) x
                     LEFT JOIN sched_task t ON t.task_id = x.id
                     WHERE t.status IS NULL OR t.status IN ('WAITING','RUNNING')")
  printf '\r    %3ds  unfinished=%s ' $((i * 5)) "$pending"
  [ "$pending" = "0" ] && break
  sleep 5
done
echo

echo ">>> sched_task"
docker compose exec -T postgres psql -U sched -d sched -c \
  "SELECT task_id, stage, status, fail_type, manager_pod, executor_pod, input_size_bytes AS size,
          to_char(finished_at - started_at, 'MI:SS') AS took
     FROM sched_task WHERE task_id IN (${in_list}) ORDER BY task_id"

echo ">>> sched_task_exec_record"
docker compose exec -T postgres psql -U sched -d sched -c \
  "SELECT task_id, stage, pod_name, result, fail_type, timeout_sec, to_char(end_time - start_time, 'MI:SS') AS took
     FROM sched_task_exec_record WHERE task_id IN (${in_list}) ORDER BY id"

echo ">>> pools"
curl -s "${API}/scheduler/v1/pools" | python3 -c '
import json, sys
for p in json.load(sys.stdin)["data"]:
    print("    %-8s total=%s counts=%s applyWaiting=%s" % (p["pool"], p["total"], p["counts"], p["applyWaiting"]))
    for f in p.get("frozenPods") or []:
        print("        FROZEN %s task=%s failType=%s" % (f["podName"], f.get("taskId"), f.get("failType")))
'
