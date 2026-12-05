#!/usr/bin/env python3
"""Per-stage view of one experiment: load.csv (client side) joined with the Prometheus series
(server side) over the same seconds. The first 10 s of each stage are skipped.

usage: analyze.py results/<exp> [stage durations in s, comma-separated]"""
import csv, collections, os, statistics, sys

d = sys.argv[1]
lines = open(os.path.join(d, 'load.csv')).read().splitlines()
began = next((int(l.split()[2]) for l in lines if l.startswith('# began')), None)
rows = list(csv.DictReader(l for l in lines if not l.startswith('#')))
if began is None:  # runs before the "# began" line: the run ended at end - 1 s
    began = int(open(os.path.join(d, 'end')).read()) - int(float(rows[-1]['t_s'])) - 1
stages = collections.OrderedDict()
for r in rows:
    s = int(r['stage'])
    t = began + float(r['t_s'])
    lo, hi = stages.get(s, (t, t))
    stages[s] = (min(lo, t - 5), max(hi, t))

def series(name):
    p = os.path.join(d, f'prom_{name}.csv')
    out = collections.defaultdict(list)
    if os.path.exists(p):
        for r in csv.DictReader(open(p)):
            if r['value'] not in ('NaN', '+Inf'):
                out[r['labels']].append((int(r['t']), float(r['value'])))
    return out

def mean_in(points, lo, hi):
    v = [x for t, x in points if lo + 10 <= t <= hi]
    return statistics.mean(v) if v else float('nan')

cpu, proc, thr, rps, lag = series('cpu_cores'), series('proc_cpu_cores'), series('throttled_ratio'), series('rps_by_pod'), series('worker_lag')
dep, cache = series('dep_p99_ms'), series('cache')
short = lambda l: l.split('pod=')[-1].split(';')[0].replace('polls-api-', 'api-')[:22]
print(f"{'stage':>5} | " + ' | '.join(['api pods', 'api cpu (proc) each', 'redis', 'kafka', 'pg', 'worker', 'loadgen', 'api throttled', 'redis vote p99', 'redis get p99', 'kafka p99', 'lag']))
for s, (lo, hi) in stages.items():
    api = {k: mean_in(v, lo, hi) for k, v in proc.items() if 'polls-api' in k}
    api = {k: v for k, v in api.items() if v == v and v > 0.01}
    c = lambda name: next((mean_in(v, lo, hi) for k, v in cpu.items() if name in k), float('nan'))
    t = [mean_in(v, lo, hi) for k, v in thr.items() if 'polls-api' in k]
    t = [x for x in t if x == x]
    dp = lambda op: next((mean_in(v, lo, hi) for k, v in dep.items() if f'op={op}' in k), float('nan'))
    lg = next((max([x for tt, x in v if lo <= tt <= hi] or [float('nan')]) for v in lag.values()), float('nan'))
    print(f"{s:>5} | {len(api):>2} | " + ' '.join(f'{v:.2f}' for v in api.values()) +
          f" | {c('redis'):.2f} | {c('kafka'):.2f} | {c('postgres'):.2f} | {c('worker'):.2f} | {c('loadgen'):.2f} | "
          f"{(statistics.mean(t) if t else float('nan')):.2f} | {dp('vote'):.1f} | {dp('get_poll'):.1f} | {dp('publish'):.1f} | {lg:.0f}")
