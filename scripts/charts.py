#!/usr/bin/env python3
"""Draws the charts of the README from results/*/ into results/charts/*.png."""
import csv, collections, os, statistics
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

R = "results"
OUT = os.path.join(R, "charts")
os.makedirs(OUT, exist_ok=True)
plt.rcParams.update({"figure.dpi": 110, "font.size": 9, "axes.grid": True, "grid.alpha": 0.3})
BLUE, ORANGE, GREEN, RED, GREY, PURPLE = "#2a6fdb", "#e8833a", "#2e9e5b", "#d64545", "#888888", "#8a5cc7"


def load(d):
    lines = open(os.path.join(R, d, "load.csv")).read().splitlines()
    began = next((int(l.split()[2]) for l in lines if l.startswith("# began")), None)
    rows = list(csv.DictReader(l for l in lines if not l.startswith("#")))
    if began is None:
        began = int(open(os.path.join(R, d, "end")).read()) - int(float(rows[-1]["t_s"])) - 1
    by = collections.defaultdict(list)
    for r in rows:
        by[r["kind"]].append(r)
    return began, by


def prom(d, name):
    out = collections.defaultdict(list)
    p = os.path.join(R, d, f"prom_{name}.csv")
    if os.path.exists(p):
        for r in csv.DictReader(open(p)):
            if r["value"] not in ("NaN", "+Inf"):
                out[r["labels"]].append((int(r["t"]), float(r["value"])))
    return out


def events(d):
    p = os.path.join(R, d, "events.txt")
    if not os.path.exists(p):
        return []
    return [(int(l.split()[0]), l.split(" ", 1)[1].strip()) for l in open(p) if l.strip()]


def col(rows, c):
    return [float(r[c]) for r in rows]


def t_of(rows):
    return [float(r["t_s"]) for r in rows]


def capacity_points(d):
    began, by = load(d)
    summed = collections.defaultdict(float)
    for k, pts in prom(d, "proc_cpu_cores").items():
        if "polls-api" in k:
            for t, v in pts:
                summed[t] += v
    api = sorted(summed.items())
    stages = collections.OrderedDict()
    for r in by["read"]:
        stages.setdefault(int(r["stage"]), []).append(r)
    votes = collections.defaultdict(list)
    for r in by["vote"]:
        votes[int(r["stage"])].append(r)
    pts = []
    for s, rs in stages.items():
        rs, vs = rs[1:], votes[s][1:]
        lo, hi = began + float(rs[0]["t_s"]) + 5, began + float(rs[-1]["t_s"])
        pts.append(((int(rs[0]["offered_per_s"]) + int(vs[0]["offered_per_s"])) / 1000,
                    statistics.mean([v for t, v in api if lo <= t <= hi]),
                    statistics.median(col(rs, "p99_ms")), statistics.median(col(vs, "p99_ms"))))
    return pts


def capacity():
    runs = sorted(d for d in os.listdir(R) if d.startswith("e1_capacity_r") and os.path.exists(os.path.join(R, d, "prom_cpu_cores.csv")))
    per = [capacity_points(d) for d in runs]
    n = min(len(p) for p in per)
    m = [[statistics.median(p[i][j] for p in per) for j in range(4)] for i in range(n)]
    xs, cpu, p99r, p99v = zip(*m)
    fig, ax = plt.subplots(figsize=(7.5, 3.8))
    ax.plot(xs, cpu, "o-", color=BLUE, label=f"API pod CPU, cores (median of {len(runs)} runs)")
    ax.axhline(0.6, color=BLUE, ls=":", lw=1)
    ax.text(xs[0], 0.62, "HPA target 60%", color=BLUE, fontsize=8)
    ax.set_xlabel("offered load, thousand requests/s (1 vote : 5 reads)")
    ax.set_ylabel("CPU cores (limit 1)", color=BLUE)
    ax.set_ylim(0, 1.1)
    ax2 = ax.twinx()
    ax2.plot(xs, p99r, "s-", color=ORANGE, label="read p99, GOMAXPROCS 2 (default)")
    ax2.plot(xs, p99v, "^-", color=RED, label="vote p99, GOMAXPROCS 2 (default)")
    g_runs = sorted(d for d in os.listdir(R) if d.startswith("e1_capacity_gmp1_r") and os.path.exists(os.path.join(R, d, "prom_cpu_cores.csv")))
    if g_runs:
        gp = [capacity_points(d) for d in g_runs]
        k = min(len(x) for x in gp)
        g = [[statistics.median(x[i][j] for x in gp) for j in range(4)] for i in range(k)]
        ax2.plot([x[0] for x in g], [x[2] for x in g], "s--", color=ORANGE, alpha=0.5, label=f"read p99, GOMAXPROCS 1 ({len(g_runs)} runs)")
        ax.plot([x[0] for x in g], [x[1] for x in g], "o--", color=BLUE, alpha=0.4, label="CPU, GOMAXPROCS 1")
    ax2.axhline(100, color=GREY, ls="--", lw=1)
    ax2.text(xs[-1], 110, "100 ms budget", fontsize=7, color=GREY, ha="right")
    ax2.set_yscale("log")
    ax2.set_ylabel("p99 ms (client, median of 5 s windows)")
    ax2.grid(False)
    h1, l1 = ax.get_legend_handles_labels()
    h2, l2 = ax2.get_legend_handles_labels()
    ax.legend(h1 + h2, l1 + l2, loc="upper left", fontsize=7)
    ax.set_title("E1. One API pod (1 CPU): CPU and tail latency vs offered load")
    fig.tight_layout()
    fig.savefig(os.path.join(OUT, "e1_capacity.png"))
    plt.close(fig)


def hpa_timeline(d, title, fname):
    began, by = load(d)
    hpa = list(csv.DictReader(open(os.path.join(R, d, "hpa.csv"))))
    hpa = [h for h in hpa if h["hpa"] == "polls-api"]
    fig, axs = plt.subplots(3, 1, figsize=(8, 7), sharex=True)
    r, v = by["read"], by["vote"]
    offered = [float(a["offered_per_s"]) + float(b["offered_per_s"]) for a, b in zip(r, v)]
    ok = [float(a["ok_per_s"]) + float(b["ok_per_s"]) for a, b in zip(r, v)]
    bad = [(float(a["shed"]) + float(b["shed"]) + float(a["failed"]) + float(b["failed"])) / 5 for a, b in zip(r, v)]
    t = t_of(r)
    axs[0].step(t, [o / 1000 for o in offered], where="post", color=GREY, label="offered")
    axs[0].plot(t, [o / 1000 for o in ok], color=GREEN, label="served (200)")
    axs[0].plot(t, [b / 1000 for b in bad], color=RED, label="503 + errors")
    axs[0].set_ylabel("thousand req/s")
    axs[0].legend(fontsize=8, loc="upper left")
    ht = [int(h["t"]) - began for h in hpa]
    axs[1].step(ht, [int(h["current_replicas"] or 0) for h in hpa], where="post", color=BLUE, label="API replicas (HPA current)")
    axs[1].step(ht, [int(h["ready_pods"] or 0) for h in hpa], where="post", color=PURPLE, ls="--", label="ready pods")
    axs[1].set_ylabel("pods")
    ax1b = axs[1].twinx()
    ax1b.plot(ht, [float(h["cpu_utilization_pct"] or "nan") for h in hpa], color=ORANGE, label="CPU utilization seen by HPA")
    ax1b.axhline(60, color=ORANGE, ls=":", lw=1)
    ax1b.set_ylabel("% of request", color=ORANGE)
    ax1b.grid(False)
    h1, l1 = axs[1].get_legend_handles_labels()
    h2, l2 = ax1b.get_legend_handles_labels()
    axs[1].legend(h1 + h2, l1 + l2, fontsize=8, loc="upper left")
    axs[2].plot(t, col(r, "p99_ms"), color=ORANGE, label="read p99")
    axs[2].plot(t, col(v, "p99_ms"), color=RED, label="vote p99")
    axs[2].plot(t, col(r, "p50_ms"), color=ORANGE, ls=":", label="read p50")
    axs[2].axhline(100, color=GREY, ls="--", lw=1)
    axs[2].text(t[0], 110, "SIS #1 budget: p99 < 100 ms", fontsize=8, color=GREY)
    axs[2].set_yscale("log")
    axs[2].set_ylabel("ms (client, 5 s windows)")
    axs[2].set_xlabel("seconds since the load started")
    axs[2].legend(fontsize=8, loc="upper left")
    axs[0].set_title(title)
    fig.tight_layout()
    fig.savefig(os.path.join(OUT, fname))
    plt.close(fig)


def pod_share(d, title, fname):
    began, _ = load(d)
    rps = prom(d, "rps_by_pod")
    fig, ax = plt.subplots(figsize=(8, 3.2))
    for k, pts in sorted(rps.items()):
        pts = [(t - began, v) for t, v in pts if v > 1]
        if pts:
            ax.plot([p[0] for p in pts], [p[1] / 1000 for p in pts], lw=1.2, label=k.replace("pod=polls-api-", ""))
    ax.set_ylabel("thousand req/s per pod")
    ax.set_xlabel("seconds since the load started")
    ax.legend(fontsize=7, ncol=3, loc="upper left")
    ax.set_title(title)
    fig.tight_layout()
    fig.savefig(os.path.join(OUT, fname))
    plt.close(fig)


def cpu_stack(d, title, fname):
    began, _ = load(d)
    cpu = prom(d, "cpu_cores")
    groups = collections.OrderedDict((g, collections.defaultdict(float)) for g in ["polls-api", "loadgen", "kafka", "redis", "polls-worker", "postgres", "prometheus"])
    for k, pts in cpu.items():
        for g in groups:
            if g in k:
                for t, v in pts:
                    groups[g][t] += v
    ts = sorted(set(t for g in groups.values() for t in g))
    fig, ax = plt.subplots(figsize=(8, 3.4))
    ax.stackplot([t - began for t in ts], *[[groups[g].get(t, 0) for t in ts] for g in groups],
                 labels=list(groups), colors=[BLUE, GREY, ORANGE, RED, GREEN, PURPLE, "#cccccc"], alpha=0.85)
    ax.axhline(10, color="black", ls="--", lw=1)
    ax.text(0, 10.2, "10 CPUs of the Docker VM (kubelets, API server, etcd, kernel networking are not in this chart)", fontsize=7)
    ax.set_ylim(0, 11.5)
    ax.set_ylabel("CPU cores (cAdvisor)")
    ax.set_xlabel("seconds since the load started")
    ax.legend(fontsize=7, loc="lower right", ncol=4)
    ax.set_title(title)
    fig.tight_layout()
    fig.savefig(os.path.join(OUT, fname))
    plt.close(fig)


def failure(d, title, fname):
    began, by = load(d)
    r, v = by["read"], by["vote"]
    t = t_of(r)
    fig, axs = plt.subplots(2, 1, figsize=(8, 5), sharex=True)
    for rows, name, c in ((r, "read", ORANGE), (v, "vote", RED)):
        axs[0].plot(t_of(rows), [x / 1000 for x in col(rows, "ok_per_s")], color=c, label=f"{name} 200/s")
        axs[0].plot(t_of(rows), [x / 5000 for x in col(rows, "shed")], color=c, ls="--", label=f"{name} 503/s")
        axs[0].plot(t_of(rows), [(a + b) / 5000 for a, b in zip(col(rows, "failed"), col(rows, "missed"))], color=c, ls=":", label=f"{name} errors+timeouts/s")
        axs[1].plot(t_of(rows), col(rows, "p99_ms"), color=c, label=f"{name} p99 (200 only)")
    deg = [x / 5000 for x in col(r, "degraded")]
    if any(deg):
        axs[0].plot(t, deg, color=PURPLE, label="reads answered degraded/s")
    for et, text in events(d):
        for ax in axs:
            ax.axvline(et - began, color=GREY, ls="-.", lw=0.8)
        axs[0].text(et - began, axs[0].get_ylim()[1] * 0.92, text[:28], fontsize=7, rotation=90, va="top", color=GREY)
    axs[0].set_ylabel("thousand/s")
    axs[0].legend(fontsize=7, ncol=2, loc="lower left")
    axs[1].set_yscale("log")
    axs[1].set_ylabel("p99 ms")
    axs[1].set_xlabel("seconds since the load started")
    axs[1].legend(fontsize=7, loc="upper left")
    axs[0].set_title(title)
    fig.tight_layout()
    fig.savefig(os.path.join(OUT, fname))
    plt.close(fig)


if __name__ == "__main__":
    import sys
    done = []
    for name, fn in [
        ("e1_capacity_r1", capacity),
        ("e2_hpa", lambda: hpa_timeline("e2_hpa", "E2. HPA under a ramp to 30,000 req/s (connections recycled after 30 s)", "e2_hpa.png")),
        ("e2_hpa", lambda: pod_share("e2_hpa", "E2. Requests per API pod (connections recycled after 30 s)", "e2_pod_share.png")),
        ("e2_hpa_rdb", lambda: hpa_timeline("e2_hpa_rdb", "E2 before the Redis fix: RDB snapshots on, Redis limited to 1 CPU", "e2_hpa_rdb.png")),
        ("e3_no_recycle", lambda: hpa_timeline("e3_no_recycle", "E3. The same ramp, keep-alive connections never closed", "e3_hpa.png")),
        ("e3_no_recycle", lambda: pod_share("e3_no_recycle", "E3. Requests per API pod, connections never recycled\n(the 3rd pod, added at t ≈ 200 s, never received a request, so it has no line)", "e3_pod_share.png")),
        ("e6_limit", lambda: hpa_timeline("e6_limit", "E6. Past the SIS #1 range: 18,000 to 54,000 req/s, HPA 2-6 pods", "e6_limit.png")),
        ("e6_limit", lambda: cpu_stack("e6_limit", "E6. Where the 10 CPUs go", "e6_cpu.png")),
    ]:
        if os.path.exists(os.path.join(R, name, "load.csv")):
            fn()
            done.append(name)
    for d in sorted(os.listdir(R)):
        if d.startswith("e4_") and os.path.exists(os.path.join(R, d, "load.csv")):
            failure(d, f"E4. {d[3:].replace('_', ' ')}", f"{d}.png")
            done.append(d)
    print("charts:", ", ".join(done))
