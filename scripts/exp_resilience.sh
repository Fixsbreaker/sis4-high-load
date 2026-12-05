#!/usr/bin/env bash
# E4. Failure injection under the SIS #1 peak load (3,000 votes/s + 15,000 reads/s), 3 API
# pods fixed (HPA off, so that only the failure changes). The fault starts at t = 30 s.
#
#   exp_resilience.sh redis_hang          Redis stops answering for 20 s (CLIENT PAUSE ALL): guards on
#   exp_resilience.sh redis_hang_noguard  the same with no timeouts, breakers or bulkheads
#   exp_resilience.sh kafka_down          Kafka broker stopped for 30 s
#   exp_resilience.sh postgres_down       PostgreSQL stopped for 30 s (only the worker uses it)
#   exp_resilience.sh pod_kill            one API pod killed (SIGKILL, no drain)
#   exp_resilience.sh rolling_restart     all API pods replaced one by one (SIGTERM, drain)
#   exp_resilience.sh overload_shed       1 pod offered 2x its capacity, load shedding on
#   exp_resilience.sh overload_noshed     the same with no bulkheads
source "$(dirname "$0")/lib.sh"
SCEN=$1
D=results/e4_$SCEN; rm -rf $D; mkdir -p $D
NO_GUARDS=(-guards=false -vote-limit=0 -read-limit=0 -write-limit=0 -vote-timeout=0 -read-timeout=0)
LOAD=(-polls 1000 -stages 120s:3000:15000)
REPLICAS=3
case $SCEN in
  redis_hang_noguard) api_args "${NO_GUARDS[@]}" ;;
  overload_noshed) api_args -vote-limit=0 -read-limit=0 -write-limit=0; REPLICAS=1 ;;
  overload_shed) api_args; REPLICAS=1 ;;
  *) api_args ;;
esac
case $SCEN in overload_*)
  # 1 pod serves about 14,000 requests/s (E1); offer 2x that. The client may open up to 2,000
  # connections, so that the waiting happens in the server, where shedding acts.
  LOAD=(-polls 1000 -max-conns 2000 -stages 30s:1000:5000,60s:4800:24000,30s:1000:5000) ;;
esac
fixed_replicas $REPLICAS
sleep 20
start_load $D "${LOAD[@]}"
sleep 30
case $SCEN in
  redis_hang*)
    # CLIENT PAUSE ALL: Redis keeps accepting connections but answers no command for 20 s,
    # like a stalled server. (DEBUG SLEEP is disabled by default in Redis 7.)
    event $D "redis paused 20 s"
    [ "$($K exec redis-0 -- redis-cli CLIENT PAUSE 20000 ALL)" = OK ] || { echo "CLIENT PAUSE failed" >&2; exit 1; }
    sleep 20
    event $D "redis answering again" ;;
  kafka_down)
    event $D "kafka scaled to 0"
    $K scale sts kafka --replicas=0 >/dev/null
    $K wait --for=delete pod/kafka-0 --timeout=60s >/dev/null || true
    sleep 30
    event $D "kafka scaled to 1"
    $K scale sts kafka --replicas=1 >/dev/null
    $K rollout status sts/kafka --timeout=180s >/dev/null
    event $D "kafka ready" ;;
  postgres_down)
    event $D "postgres scaled to 0"
    $K scale sts postgres --replicas=0 >/dev/null
    $K wait --for=delete pod/postgres-0 --timeout=60s >/dev/null || true
    sleep 30
    event $D "postgres scaled to 1"
    $K scale sts postgres --replicas=1 >/dev/null
    $K rollout status sts/postgres --timeout=180s >/dev/null
    event $D "postgres ready" ;;
  pod_kill)
    POD=$($K get pod -l app=polls-api -o jsonpath='{.items[0].metadata.name}')
    event $D "SIGKILL $POD"
    $K delete pod "$POD" --grace-period=0 --force >/dev/null 2>&1 ;;
  rolling_restart)
    event $D "rollout restart"
    $K rollout restart deploy/polls-api >/dev/null
    $K rollout status deploy/polls-api --timeout=300s >/dev/null
    event $D "rollout done" ;;
esac
wait_load $D
collect $D
api_args
autoscale
