#!/usr/bin/env bash
# E1. Capacity of ONE API pod (1 CPU, Guaranteed QoS), HPA off. The offered load rises in
# 30 s steps at the SIS #1 mix of 1 vote per 5 reads. This gives the per-pod capacity and the
# CPU utilization at which latency starts to rise: the inputs of the HPA target (README §8.1).
#   exp_capacity.sh [name] [GOMAXPROCS]   e.g. exp_capacity.sh e1_capacity_gmp1 1
# Without GOMAXPROCS, Go 1.25 derives it from the CPU limit: 2 for a limit of 1 CPU.
source "$(dirname "$0")/lib.sh"
D=results/${1:-e1_capacity}; rm -rf $D; mkdir -p $D
if [ -n "${2:-}" ]; then $K set env deploy/polls-api GOMAXPROCS=$2 >/dev/null; else $K set env deploy/polls-api GOMAXPROCS- >/dev/null; fi
api_args
fixed_replicas 1
sleep 10
start_load $D -polls 1000 -stages \
  30s:300:1500,30s:600:3000,30s:900:4500,30s:1200:6000,30s:1500:7500,30s:1800:9000,30s:2100:10500,30s:2400:12000,30s:2700:13500,30s:3000:15000
wait_load $D
collect $D
$K set env deploy/polls-api GOMAXPROCS- >/dev/null
autoscale
