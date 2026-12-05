#!/usr/bin/env bash
# E6. Where does the whole system stop scaling? HPA on (2-6 pods), load rising past the SIS #1
# upper bound (3,000 votes/s + 30,000 reads/s = 33,000 req/s) in 60 s steps to 54,000 req/s.
# The answer is read from CPU per container (cAdvisor) at each step: README §9.7.
source "$(dirname "$0")/lib.sh"
D=results/e6_limit; rm -rf $D; mkdir -p $D
api_args
autoscale
settle
sample_hpa $D
start_load $D -polls 1000 -max-inflight 8000 -stages \
  60s:3000:15000,90s:5000:25000,90s:6000:30000,90s:7000:35000,90s:8000:40000,90s:9000:45000
wait_load $D
stop_hpa
collect $D
