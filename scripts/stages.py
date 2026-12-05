#!/usr/bin/env python3
"""Summarises a load.csv per stage: offered vs served, errors, and client-side latency.
The first report interval of each stage is skipped (transition from the previous stage);
p95/p99 per stage are the median of the 5 s interval values."""
import csv, statistics, sys, collections
rows = [r for r in csv.DictReader(l for l in open(sys.argv[1]) if not l.startswith('#'))]
skip = int(sys.argv[2]) if len(sys.argv) > 2 else 1
st = collections.OrderedDict()
for r in rows:
    st.setdefault((int(r['stage']), r['kind']), []).append(r)
print("stage kind offered ok/s shed failed missed degraded p50 p95 p99(med) p99(max)")
for (s, k), rs in st.items():
    rs = rs[skip:] or rs
    f = lambda c: [float(x[c]) for x in rs]
    print(f"{s:>2} {k:4} {rs[0]['offered_per_s']:>6} {statistics.mean(f('ok_per_s')):>7.0f} {sum(f('shed')):>6.0f} {sum(f('failed')):>7.0f} {sum(f('missed')):>6.0f} {sum(f('degraded')):>6.0f} "
          f"{statistics.median(f('p50_ms')):>6.2f} {statistics.median(f('p95_ms')):>6.2f} {statistics.median(f('p99_ms')):>7.2f} {max(f('p99_ms')):>8.2f}")
