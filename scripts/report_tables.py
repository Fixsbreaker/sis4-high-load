#!/usr/bin/env python3
"""Prints the Markdown tables of the README from results/. Writes results/summary.md too."""
import csv, collections, io, os, statistics, sys

R = "results"
out = io.StringIO()


def p(*a):
    print(*a, file=out)


def complete(d):
    return os.path.exists(os.path.join(R, d, "prom_worker_write_p99_ms.csv"))


def load(d):
    lines = open(os.path.join(R, d, "load.csv")).read().splitlines()
    began = next((int(l.split()[2]) for l in lines if l.startswith("# began")), None)
    summary = [l for l in lines if l.startswith("# ")]
    rows = list(csv.DictReader(l for l in lines if not l.startswith("#")))
    return began, rows, summary


def prom(d, name):
    o = collections.defaultdict(list)
    path = os.path.join(R, d, f"prom_{name}.csv")
    if os.path.exists(path):
        for r in csv.DictReader(open(path)):
            if r["value"] not in ("NaN", "+Inf"):
                o[r["labels"]].append((int(r["t"]), float(r["value"])))
    return o


def by_stage(rows, skip=1):
    st = collections.OrderedDict()
    for r in rows:
        st.setdefault(int(r["stage"]), {"read": [], "vote": []})[r["kind"]].append(r)
    return {s: {k: v[skip:] or v for k, v in kv.items()} for s, kv in st.items()}


def f(rows, c):
    return [float(r[c]) for r in rows]


def med(x):
    x = [v for v in x if v == v]
    return statistics.median(x) if x else float("nan")


def window_mean(points, lo, hi):
    v = [x for t, x in points if lo <= t <= hi]
    return statistics.mean(v) if v else float("nan")


def stage_bounds(began, rows):
    b = {}
    for r in rows:
        t = began + float(r["t_s"])
        s = int(r["stage"])
        lo, hi = b.get(s, (t, t))
        b[s] = (min(lo, t - 5), max(hi, t))
    return b


def api_cpu(d):
    summed = collections.defaultdict(float)
    for k, pts in prom(d, "proc_cpu_cores").items():
        if "polls-api" in k:
            for t, v in pts:
                summed[t] += v
    return sorted(summed.items())


def thr(d):
    return [pts for k, pts in prom(d, "throttled_ratio").items() if "polls-api" in k]


def capacity_table(runs, title):
    per = collections.defaultdict(lambda: collections.defaultdict(list))
    for d in runs:
        began, rows, _ = load(d)
        st, bounds, cpu, th = by_stage(rows), stage_bounds(began, rows), api_cpu(d), thr(d)
        for s, kv in st.items():
            lo, hi = bounds[s]
            lo += 10
            x = per[s]
            x["offered"].append(int(kv["read"][0]["offered_per_s"]) + int(kv["vote"][0]["offered_per_s"]))
            x["ok"].append(statistics.mean(f(kv["read"], "ok_per_s")) + statistics.mean(f(kv["vote"], "ok_per_s")))
            x["shed"].append(sum(f(kv["read"], "shed")) + sum(f(kv["vote"], "shed")))
            x["err"].append(sum(f(kv["read"], "failed")) + sum(f(kv["vote"], "failed")) + sum(f(kv["read"], "missed")) + sum(f(kv["vote"], "missed")))
            x["cpu"].append(window_mean(cpu, lo, hi))
            x["thr"].append(med([window_mean(t, lo, hi) for t in th]))
            x["rp50"].append(med(f(kv["read"], "p50_ms")))
            x["rp99"].append(med(f(kv["read"], "p99_ms")))
            x["vp99"].append(med(f(kv["vote"], "p99_ms")))
    p(f"\n### {title} (median of {len(runs)} run(s))\n")
    p("| Offered req/s | Served req/s | 503 (sum) | Errors (sum) | API CPU (cores) | Throttled periods | Read p50 ms | Read p99 ms | Vote p99 ms |")
    p("| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |")
    for s, x in per.items():
        p(f"| {med(x['offered']):,.0f} | {med(x['ok']):,.0f} | {med(x['shed']):,.0f} | {med(x['err']):,.0f} | {med(x['cpu']):.2f} | {100*med(x['thr']):.0f}% | {med(x['rp50']):.2f} | {med(x['rp99']):.1f} | {med(x['vp99']):.1f} |")
    return per


def hpa_table(d):
    began, rows, summary = load(d)
    st, bounds = by_stage(rows, 2), stage_bounds(began, rows)
    hpa = [h for h in csv.DictReader(open(os.path.join(R, d, "hpa.csv"))) if h["hpa"] == "polls-api"]
    cpu = prom(d, "cpu_cores")
    def comp(name, lo, hi):
        return sum(window_mean(v, lo, hi) for k, v in cpu.items() if name in k and window_mean(v, lo, hi) == window_mean(v, lo, hi))
    p(f"\n### {d}\n")
    p("| Stage | Offered req/s | Served req/s | 503 | Errors | Pods (end of stage) | HPA CPU % | Read p50 / p99 ms | Vote p50 / p99 ms | CPU: API / Redis / Kafka / loadgen / all |")
    p("| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |")
    for s, kv in st.items():
        lo, hi = bounds[s]
        hs = [h for h in hpa if lo <= int(h["t"]) <= hi]
        pods = hs[-1]["ready_pods"] if hs else "?"
        util = med([float(h["cpu_utilization_pct"]) for h in hs if h["cpu_utilization_pct"]])
        allcpu = sum(window_mean(v, lo + 10, hi) for v in cpu.values() if window_mean(v, lo + 10, hi) == window_mean(v, lo + 10, hi))
        p(f"| {s} | {int(kv['read'][0]['offered_per_s']) + int(kv['vote'][0]['offered_per_s']):,} | "
          f"{statistics.mean(f(kv['read'], 'ok_per_s')) + statistics.mean(f(kv['vote'], 'ok_per_s')):,.0f} | "
          f"{sum(f(kv['read'], 'shed')) + sum(f(kv['vote'], 'shed')):,.0f} | {sum(f(kv['read'], 'failed')) + sum(f(kv['vote'], 'failed')) + sum(f(kv['read'], 'missed')):,.0f} | {pods} | {util:.0f} | "
          f"{med(f(kv['read'], 'p50_ms')):.2f} / {med(f(kv['read'], 'p99_ms')):.1f} | {med(f(kv['vote'], 'p50_ms')):.2f} / {med(f(kv['vote'], 'p99_ms')):.1f} | "
          f"{comp('polls-api', lo + 10, hi):.2f} / {comp('redis', lo + 10, hi):.2f} / {comp('kafka', lo + 10, hi):.2f} / {comp('loadgen', lo + 10, hi):.2f} / {allcpu:.2f} |")
    for l in summary:
        p(f"    {l}")
    # scale-up timeline: when did offered load step up, when did the HPA react, when were pods ready
    p("\nScale events (seconds after the load started):\n")
    prev_cur, prev_ready = None, None
    for h in hpa:
        t = int(h["t"]) - began
        if h["current_replicas"] != prev_cur or h["ready_pods"] != prev_ready:
            p(f"- t={t}: HPA replicas {h['current_replicas']} (desired {h['desired_replicas']}), ready {h['ready_pods']}, CPU {h['cpu_utilization_pct']}%")
            prev_cur, prev_ready = h["current_replicas"], h["ready_pods"]


def pod_balance(d):
    began, rows, _ = load(d)
    bounds = stage_bounds(began, rows)
    rps = prom(d, "rps_by_pod")
    p(f"\nPer-pod request rate, {d} (coefficient of variation = stdev/mean across pods):\n")
    p("| Stage | Pods serving | Req/s per pod (min – max) | CV |")
    p("| ---: | ---: | ---: | ---: |")
    for s, (lo, hi) in bounds.items():
        vals = [window_mean(v, hi - 30, hi) for v in rps.values()]
        vals = [v for v in vals if v == v and v > 50]
        if len(vals) > 1:
            p(f"| {s} | {len(vals)} | {min(vals):,.0f} – {max(vals):,.0f} | {statistics.pstdev(vals)/statistics.mean(vals):.2f} |")


def failure_table(names):
    p("\n### Failure injection\n")
    p("| Scenario | Fault window | Reads 200 / degraded / 503 / errors | Votes 200 / 503 / errors | Read p99 in fault (max of 5 s) | Vote p99 in fault | Recovered after fault end |")
    p("| :--- | ---: | ---: | ---: | ---: | ---: | ---: |")
    for d in names:
        if not os.path.exists(os.path.join(R, d, "load.csv")):
            continue
        began, rows, summary = load(d)
        ev = [(int(l.split()[0]), l.split(" ", 1)[1].strip()) for l in open(os.path.join(R, d, "events.txt"))] if os.path.exists(os.path.join(R, d, "events.txt")) else []
        if ev:
            lo, hi = ev[0][0] - began, ev[-1][0] - began
        else:  # overload: the 2nd stage
            st = by_stage(rows, 0)
            lo, hi = float(st[2]["read"][0]["t_s"]) - 5, float(st[2]["read"][-1]["t_s"])
        inw = lambda r: lo <= float(r["t_s"]) <= hi + 5
        R_ = [r for r in rows if r["kind"] == "read" and inw(r)]
        V_ = [r for r in rows if r["kind"] == "vote" and inw(r)]
        s = lambda rs, c: sum(f(rs, c))
        bad_after = [r for r in rows if float(r["t_s"]) > hi + 5 and (float(r["shed"]) + float(r["failed"]) + float(r["missed"]) > 0 or float(r["p99_ms"]) > 100 or float(r["degraded"]) > 0)]
        last_bad = max([float(r["t_s"]) for r in bad_after], default=hi)
        rec = f"{max(0, last_bad - hi):.0f} s" if bad_after else "≤ 5 s"
        p(f"| {d[3:]} | {hi - lo:.0f} s | {s(R_, 'ok_per_s') * 5:,.0f} / {s(R_, 'degraded'):,.0f} / {s(R_, 'shed'):,.0f} / {s(R_, 'failed') + s(R_, 'missed'):,.0f} | "
          f"{s(V_, 'ok_per_s') * 5:,.0f} / {s(V_, 'shed'):,.0f} / {s(V_, 'failed') + s(V_, 'missed'):,.0f} | {max(f(R_, 'p99_ms'), default=0):.1f} ms | {max(f(V_, 'p99_ms'), default=0):.1f} ms | {rec} |")
    for d in names:
        if os.path.exists(os.path.join(R, d, "load.csv")):
            _, _, summary = load(d)
            p(f"\n`{d}`\n")
            for l in summary:
                p(f"    {l}")
            br = prom(d, "breaker_state")
            for k, pts in br.items():
                opened = [t for t, v in pts if v >= 2]
                if opened:
                    p(f"    breaker {k}: open in {len(opened)} of {len(pts)} samples (5 s)")
            lag = prom(d, "worker_lag")
            for k, pts in lag.items():
                if pts:
                    p(f"    worker lag max {max(v for _, v in pts):,.0f} events")


def cache_table():
    names = [d for d in sorted(os.listdir(R)) if d.startswith("e5_cache_") and complete(d)]
    if not names:
        return
    p("\n### L1 cache on and off (2 pods, 12,000 req/s)\n")
    p("| Popularity | L1 TTL | Read p50 / p99 ms | Vote p99 ms | L1 hit ratio | Redis get_poll calls/s | Redis CPU | API CPU (both pods) | API CPU per 1,000 req/s |")
    p("| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |")
    for d in names:
        began, rows, _ = load(d)
        st = by_stage(rows, 2)[1]
        lo, hi = stage_bounds(began, rows)[1]
        lo += 15
        cache = prom(d, "cache")
        hit = sum(window_mean(v, lo, hi) for k, v in cache.items() if "cache=l1" in k and "result=hit" in k)
        miss = sum(window_mean(v, lo, hi) for k, v in cache.items() if "cache=l1" in k and "result=miss" in k)
        calls = prom(d, "dep_calls")
        gp = sum(window_mean(v, lo, hi) for k, v in calls.items() if "op=get_poll" in k)
        cpu = prom(d, "cpu_cores")
        redis = sum(window_mean(v, lo, hi) for k, v in cpu.items() if "redis" in k)
        api = window_mean(api_cpu(d), lo, hi)
        ok = statistics.mean(f(st["read"], "ok_per_s")) + statistics.mean(f(st["vote"], "ok_per_s"))
        _, pop, ttl = d.split("_", 2)[1:] if False else (None, d.split("_")[2], d.split("_")[3].replace("ttl", ""))
        p(f"| {pop} | {ttl} | {med(f(st['read'], 'p50_ms')):.2f} / {med(f(st['read'], 'p99_ms')):.1f} | {med(f(st['vote'], 'p99_ms')):.1f} | "
          f"{hit / (hit + miss) if hit + miss else 0:.1%} | {gp:,.0f} | {redis:.2f} | {api:.2f} | {api / ok * 1000:.3f} |")


if __name__ == "__main__":
    caps = sorted(d for d in os.listdir(R) if d.startswith("e1_capacity_r") and complete(d))
    gmp1 = sorted(d for d in os.listdir(R) if d.startswith("e1_capacity_gmp1_r") and complete(d))
    if caps:
        capacity_table(caps, "E1. One API pod, GOMAXPROCS default (2)")
    if gmp1:
        capacity_table(gmp1, "E1b. One API pod, GOMAXPROCS=1")
    for d in ("e2_hpa", "e2_hpa_rdb", "e3_no_recycle", "e6_limit"):
        if complete(d):
            hpa_table(d)
            pod_balance(d)
    cache_table()
    failure_table([d for d in sorted(os.listdir(R)) if d.startswith("e4_") and complete(d)])
    text = out.getvalue()
    print(text)
    with open(os.path.join(R, "summary.md"), "w") as fh:
        fh.write("# Measured results\n\nGenerated by `scripts/report_tables.py` from `results/*/`.\n" + text)
