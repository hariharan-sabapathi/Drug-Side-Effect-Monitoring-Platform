#!/usr/bin/env bash
# Trigger one DAG run per quarter, oldest first. max_active_runs=1 runs them one
# after another.
#
#   scripts/backfill.sh 2025q4 2026q3            # quarters 2025q4..2026q3
#   FORCE=true scripts/backfill.sh 2025q4 2025q4 # reprocess one quarter
#
# Runs the Airflow CLI inside the scheduler container (docker compose).
set -euo pipefail

if [[ $# -ne 2 ]]; then
  echo "usage: $0 <first_quarter> <last_quarter>   e.g. $0 2025q4 2026q3" >&2
  exit 1
fi
FIRST="$1"; LAST="$2"; FORCE="${FORCE:-false}"
DAG=drug_events_quarterly_pipeline

re='^([0-9]{4})q([1-4])$'
[[ "$FIRST" =~ $re ]] || { echo "bad quarter: $FIRST" >&2; exit 1; }
y=${BASH_REMATCH[1]}; q=${BASH_REMATCH[2]}
[[ "$LAST" =~ $re ]] || { echo "bad quarter: $LAST" >&2; exit 1; }
ly=${BASH_REMATCH[1]}; lq=${BASH_REMATCH[2]}

airflow_cli() {
  if command -v airflow >/dev/null 2>&1 && [[ "${USE_LOCAL_AIRFLOW:-false}" == "true" ]]; then
    airflow "$@"
  else
    docker compose exec -T airflow-scheduler airflow "$@"
  fi
}

# Wait until the scheduler has registered the DAG (first start can take ~30 s).
for i in $(seq 1 30); do
  if airflow_cli dags unpause "$DAG" >/dev/null 2>&1; then break; fi
  [[ $i -eq 30 ]] && { echo "DAG $DAG not found. Is Airflow running? (docker compose ps)" >&2; exit 1; }
  echo "waiting for Airflow to register $DAG ..."; sleep 5
done
while (( y < ly || (y == ly && q <= lq) )); do
  quarter="${y}q${q}"
  echo "triggering $DAG for $quarter (force_reload=$FORCE)"
  airflow_cli dags trigger "$DAG" --conf "{\"quarter\": \"$quarter\", \"force_reload\": $FORCE}"
  sleep 2   # distinct logical dates
  if (( q == 4 )); then y=$((y + 1)); q=1; else q=$((q + 1)); fi
done
echo "done. Watch progress at http://localhost:8080 (DAG $DAG)."
