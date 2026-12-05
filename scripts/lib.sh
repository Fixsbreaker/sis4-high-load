#!/usr/bin/env bash
# Helpers shared by the experiment scripts. Source it; do not run it.
#
# Every experiment writes into results/<name>/:
#   load.csv     the load generator's report, one row per kind every 5 s (client-side latency)
#   load.err     its failure messages
#   hpa.csv      the HPA as Kubernetes sees it, every 5 s (replicas, CPU utilization)
#   prom_*.csv   series exported from Prometheus for the same time range (scripts/collect.py)
#   events.txt   what the script did and when (outages, restarts)
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
export PATH="$PATH:$(go env GOPATH)/bin"
kubectl config use-context kind-polls >/dev/null
NS=polls
K="kubectl -n $NS"

PF_PID=""
prom_forward() {
  if [ -z "$PF_PID" ]; then
    $K port-forward svc/prometheus 19090:9090 >/dev/null 2>&1 &
    PF_PID=$!
    until curl -sf http://127.0.0.1:19090/-/ready >/dev/null; do sleep 0.5; done
  fi
}
cleanup() {
  [ -n "$PF_PID" ] && kill "$PF_PID" 2>/dev/null || true
  [ -n "${HPA_PID:-}" ] && kill "$HPA_PID" 2>/dev/null || true
  $K delete pod -l role=loadgen --wait=false >/dev/null 2>&1 || true
}
trap cleanup EXIT

event() { # event <dir> <text>
  echo "$(date +%s) $2" | tee -a "$1/events.txt" >&2
}

# reset_state <dir>: every experiment starts from empty Redis and PostgreSQL tables, so runs
# are comparable (an earlier queue filled Redis to its maxmemory). Records Redis persistence
# counters before the run.
reset_state() {
  local dir=$1
  $K exec redis-0 -- redis-cli FLUSHALL >/dev/null
  $K exec redis-0 -- redis-cli BGREWRITEAOF >/dev/null
  $K exec postgres-0 -- psql -U postgres -d polls_app -qc 'TRUNCATE votes, poll_options, polls' >/dev/null
  sleep 3
  redis_info "$dir/redis_before.txt"
}

redis_info() {
  $K exec redis-0 -- sh -c 'redis-cli INFO persistence; redis-cli INFO stats; redis-cli INFO memory; redis-cli INFO cpu' |
    grep -E "total_forks|latest_fork_usec|aof_rewrites|rdb_saves|used_memory:|used_cpu_(sys|user)(_main_thread)?:|total_commands_processed" >"$1"
}

# start_load <dir> <loadtest args...>: runs the load generator as a pod on the control-plane
# node, away from the API pods' nodes (all nodes still share the VM's 10 CPUs).
start_load() {
  local dir=$1; shift
  local args="" a
  for a in "$@"; do args="$args\"$a\","; done
  $K delete pod loadgen --ignore-not-found --wait=true >/dev/null
  reset_state "$dir"
  $K apply -f - >/dev/null <<EOF
apiVersion: v1
kind: Pod
metadata: {name: loadgen, labels: {role: loadgen}, annotations: {prometheus.io/scrape: "false"}}
spec:
  restartPolicy: Never
  nodeSelector: {node-role.kubernetes.io/control-plane: ""}
  tolerations: [{key: node-role.kubernetes.io/control-plane, effect: NoSchedule}]
  containers:
    - name: loadgen
      image: polls-sis4:dev
      imagePullPolicy: Never
      command: [/loadtest]
      args: ["-url=http://polls-api:8080", "-pg=postgres://postgres@postgres:5432/polls_app?sslmode=disable", ${args%,}]
      resources: {requests: {cpu: "1", memory: 256Mi}, limits: {memory: 2Gi}}
EOF
  $K wait --for=condition=Ready pod/loadgen --timeout=60s >/dev/null
  LOAD_START=$(date +%s)
  echo "$LOAD_START" >"$dir/start"
}

# wait_load <dir>: waits for the generator to finish and saves its output.
wait_load() {
  local dir=$1
  local phase
  while true; do
    phase=$($K get pod loadgen -o jsonpath='{.status.phase}')
    [ "$phase" = Succeeded ] || [ "$phase" = Failed ] && break
    sleep 2
  done
  LOAD_END=$(date +%s)
  echo "$LOAD_END" >"$dir/end"
  redis_info "$dir/redis_after.txt"
  $K logs loadgen -c loadgen >"$dir/load.out" 2>&1
  grep -v '^  t=' "$dir/load.out" >"$dir/load.csv" || true
  grep '^  t=' "$dir/load.out" >"$dir/load.err" || true
  grep '^#' "$dir/load.csv" >&2 || true
}

# sample_hpa <dir>: in the background, records the API HPA every 5 s.
sample_hpa() {
  local dir=$1
  echo "t,hpa,current_replicas,desired_replicas,cpu_utilization_pct,ready_pods" >"$dir/hpa.csv"
  (
    while true; do
      local now ready
      now=$(date +%s)
      ready=$($K get deploy polls-api -o jsonpath='{.status.readyReplicas}')
      $K get hpa -o jsonpath='{range .items[*]}{.metadata.name},{.status.currentReplicas},{.status.desiredReplicas},{.status.currentMetrics[0].resource.current.averageUtilization}{"\n"}{end}' |
        sed "s/^/$now,/; s/$/,$ready/" >>"$dir/hpa.csv"
      sleep 5
    done
  ) &
  HPA_PID=$!
}

stop_hpa() { [ -n "${HPA_PID:-}" ] && kill "$HPA_PID" 2>/dev/null || true; HPA_PID=""; }

# collect <dir>: exports the Prometheus series of the experiment's time range.
collect() {
  local dir=$1
  prom_forward
  python3 scripts/collect.py --prom http://127.0.0.1:19090 --start "$(cat "$dir/start")" --end "$(cat "$dir/end")" --out "$dir"
}

# api_args <flag=value...>: replaces flags of the API container and waits for the rollout.
api_args() {
  local base=(-redis=redis:6379 -kafka=kafka-0.kafka.polls.svc.cluster.local:9092
    "-pg-primary=postgres://postgres@postgres:5432/polls_app?sslmode=disable" -pg-pool=4)
  local json="" a
  for a in "${base[@]}" "$@"; do json="$json\"$a\","; done
  $K patch deploy polls-api --type=json -p "[{\"op\":\"replace\",\"path\":\"/spec/template/spec/containers/0/args\",\"value\":[${json%,}]}]" >/dev/null
  $K rollout status deploy/polls-api --timeout=300s >/dev/null
}

# fixed_replicas <n>: turns the API HPA off by pinning min = max = n.
fixed_replicas() {
  $K patch hpa polls-api -p "{\"spec\":{\"minReplicas\":$1,\"maxReplicas\":$1}}" >/dev/null
  $K scale deploy polls-api --replicas="$1" >/dev/null
  $K rollout status deploy/polls-api --timeout=300s >/dev/null
}

# autoscale: restores the HPA of k8s/app/api.yaml.
autoscale() {
  $K patch hpa polls-api -p '{"spec":{"minReplicas":2,"maxReplicas":6}}' >/dev/null
}

# settle: waits until the API is back at 2 replicas and quiet, so experiments start alike.
settle() {
  local i
  for i in $(seq 1 120); do
    [ "$($K get deploy polls-api -o jsonpath='{.status.readyReplicas}')" = "2" ] && break
    sleep 5
  done
  sleep 15
}
