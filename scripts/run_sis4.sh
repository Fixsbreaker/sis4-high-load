#!/usr/bin/env bash
# Runs every SIS #4 experiment in order (about 95 minutes) and draws the charts.
# Needs the cluster of scripts/k8s_up.sh. Each experiment replaces its own results/ folder.
set -euo pipefail
cd "$(dirname "$0")/.."
export PATH="$PATH:$(go env GOPATH)/bin"
scripts/k8s_build.sh
run() { echo "=== $* ($(date +%H:%M:%S))"; "$@" 2>&1 | grep '^#' || true; }
if [ "${SKIP_CAPACITY:-}" != 1 ]; then
  for r in 1 2 3; do run scripts/exp_capacity.sh e1_capacity_r$r; done
  for r in 1 2 3; do run scripts/exp_capacity.sh e1_capacity_gmp1_r$r 1; done
fi
run scripts/exp_hpa.sh e2_hpa
run scripts/exp_hpa.sh e3_no_recycle -max-conn-age=0
run scripts/exp_limit.sh
run scripts/exp_cache.sh
for s in redis_hang redis_hang_noguard kafka_down postgres_down pod_kill rolling_restart overload_shed overload_noshed; do
  run scripts/exp_resilience.sh $s
done
python3 scripts/charts.py
