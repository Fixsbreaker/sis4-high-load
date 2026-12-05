#!/usr/bin/env bash
# E5. What the L1 cache buys. 2 API pods fixed, 2,000 votes/s + 10,000 reads/s for 90 s,
# with the L1 cache on (1 s) and off, and with uniform and Zipf-skewed poll popularity.
source "$(dirname "$0")/lib.sh"
for variant in "uniform 1s 0" "uniform 0 0" "zipf 1s 1.1" "zipf 0 1.1"; do
  set -- $variant
  D=results/e5_cache_${1}_ttl$2; rm -rf $D; mkdir -p $D
  api_args -l1-ttl=$2
  fixed_replicas 2
  sleep 20
  start_load $D -polls 1000 -zipf $3 -stages 90s:2000:10000
  wait_load $D
  collect $D
done
api_args
autoscale
