#!/usr/bin/env python3
"""Exports the Prometheus series of one experiment into CSV files (one per query).

Each file is in long form: t (unix seconds), labels, value. Rates use a 15 s window, three
scrapes at the 5 s interval; a shorter window would be noisy, a longer one would smear the
scale-up timeline.
"""
import argparse
import csv
import json
import os
import urllib.parse
import urllib.request

QUERIES = {
    # per pod: request rate by route, and server-side latency
    "rps_by_pod": 'sum by (pod) (rate(polls_http_requests_total{route=~"get|vote"}[15s]))',
    "rps_by_code": 'sum by (route, code) (rate(polls_http_requests_total{route=~"get|vote"}[15s]))',
    "server_p99_ms": '1000 * histogram_quantile(0.99, sum by (le, route) (rate(polls_http_request_duration_seconds_bucket{route=~"get|vote"}[15s])))',
    "server_p50_ms": '1000 * histogram_quantile(0.50, sum by (le, route) (rate(polls_http_request_duration_seconds_bucket{route=~"get|vote"}[15s])))',
    # CPU of the service and worker processes, from their own metrics (5 s resolution)
    "proc_cpu_cores": 'sum by (pod, app) (rate(process_cpu_seconds_total{app=~"polls-api|polls-worker"}[15s]))',
    # CPU of every container of the namespace from cAdvisor, which updates only about every
    # 12 s, hence the 45 s window; and how often each container was throttled by its limit
    "cpu_cores": 'sum by (pod) (rate(container_cpu_usage_seconds_total{namespace="polls", container!=""}[45s]))',
    "throttled_ratio": 'sum by (pod) (rate(container_cpu_cfs_throttled_periods_total{namespace="polls", container!=""}[45s])) / sum by (pod) (rate(container_cpu_cfs_periods_total{namespace="polls", container!=""}[45s]))',
    # dependencies
    "dep_p99_ms": '1000 * histogram_quantile(0.99, sum by (le, dep, op) (rate(polls_dependency_duration_seconds_bucket[15s])))',
    "dep_calls": 'sum by (dep, op, result) (rate(polls_dependency_calls_total[15s]))',
    "breaker_state": 'max by (dep) (polls_breaker_state)',
    "cache": 'sum by (cache, result) (rate(polls_cache_requests_total[15s]))',
    "degraded": 'sum by (source) (rate(polls_degraded_responses_total[15s]))',
    "shed": 'sum by (class) (rate(polls_shed_total[15s]))',
    "conn_recycled": 'sum(rate(polls_conn_recycled_total[15s]))',
    "go_goroutines": 'sum by (pod) (go_goroutines{app="polls-api"})',
    # worker
    "worker_lag": 'max(polls_worker_consumer_lag)',
    "worker_votes": 'sum by (result) (rate(polls_worker_votes_total[15s]))',
    "worker_write_p99_ms": '1000 * histogram_quantile(0.99, sum by (le) (rate(polls_worker_batch_write_seconds_bucket[30s])))',
}


def query_range(prom, expr, start, end, step):
    params = urllib.parse.urlencode({"query": expr, "start": start, "end": end, "step": step})
    with urllib.request.urlopen(f"{prom}/api/v1/query_range?{params}", timeout=60) as resp:
        body = json.load(resp)
    if body.get("status") != "success":
        raise RuntimeError(f"{expr}: {body}")
    return body["data"]["result"]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--prom", required=True)
    ap.add_argument("--start", type=int, required=True)
    ap.add_argument("--end", type=int, required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--step", default="5")
    args = ap.parse_args()
    os.makedirs(args.out, exist_ok=True)
    for name, expr in QUERIES.items():
        series = query_range(args.prom, expr, args.start, args.end + 15, args.step)
        with open(os.path.join(args.out, f"prom_{name}.csv"), "w", newline="") as f:
            w = csv.writer(f)
            w.writerow(["t", "labels", "value"])
            for s in series:
                labels = ";".join(f"{k}={v}" for k, v in sorted(s["metric"].items()))
                for t, v in s["values"]:
                    w.writerow([int(float(t)), labels, v])


if __name__ == "__main__":
    main()
