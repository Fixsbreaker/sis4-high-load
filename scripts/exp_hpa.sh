#!/usr/bin/env bash
# E2/E3. Horizontal pod autoscaling under a ramp: 3,600 -> 9,000 -> 18,000 (SIS #1 peak) ->
# 24,000 -> 30,000 requests/s, then back down, at 1 vote per 5 reads.
#   exp_hpa.sh e2_hpa                       connections recycled after 30 s (default)
#   exp_hpa.sh e3_no_recycle -max-conn-age=0   keep-alive connections never closed
source "$(dirname "$0")/lib.sh"
NAME=${1:-e2_hpa}; shift || true
D=results/$NAME; rm -rf $D; mkdir -p $D
api_args "$@"
autoscale
settle
sample_hpa $D
start_load $D -polls 1000 -stages \
  60s:600:3000,90s:1500:7500,90s:3000:15000,120s:4000:20000,120s:5000:25000,90s:1000:5000,150s:600:3000
wait_load $D
stop_hpa
collect $D
