#!/usr/bin/env python3
"""Plot MiniKafka benchmark results written by `bench -out` (or by
scripts/bench-docker.sh).

    python3 scripts/plot_bench.py docs/bench-results/results.csv
    python3 scripts/plot_bench.py results.csv --setup docker --outdir docs/bench-results

Writes, for one setup (default: the most recent one in the CSV):

    throughput.png  committed msg/s vs. broker count, 1 vs. 3 copies,
                    fsync on and fsync off side by side
    latency.png     p50 and p99 send-to-consume latency vs. broker count
    results.md      every median as a table (for the summary or slides)

Only the "median" rows are used; if a configuration was run more than once,
the last one wins. Needs matplotlib (pip install matplotlib).
"""
import argparse
import csv
import os
import sys

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

# Light theme for slides. Categorical slots 1-2 (blue, orange) of the
# validated palette; orange sits below 3:1 on white, so every line also has
# a direct label and its own marker, and results.md has every number.
SURFACE = "#ffffff"
INK = "#191919"
INK_2 = "#666666"
GRID = "#e7e7e7"
AXIS = "#c2c2c2"
SERIES = {1: ("#257de0", "o"), 3: ("#f47230", "s")}
COPIES = {1: "1 copy", 3: "3 copies"}


def load(paths):
    rows = {}
    order = []
    for path in paths:
        with open(path, newline="") as f:
            for r in csv.DictReader(f):
                if r["run"] != "median":
                    continue
                key = (r["setup"], r["mode"], int(r["brokers"]), int(r["rf"]), r["fsync"] == "true")
                rows[key] = r
                if r["setup"] not in order:
                    order.append(r["setup"])
                else:
                    order.remove(r["setup"])
                    order.append(r["setup"])
    return rows, order


def style(ax):
    ax.set_facecolor(SURFACE)
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    for side in ("left", "bottom"):
        ax.spines[side].set_color(AXIS)
    ax.tick_params(colors=INK_2, labelsize=10)
    ax.grid(axis="y", color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)


def legend(ax):
    """One-row legend above the plot, under the panel title, clear of data."""
    ax.legend(frameon=False, fontsize=10, labelcolor=INK_2, loc="lower left",
              bbox_to_anchor=(0, 1.0), ncol=4, borderaxespad=0.2, handlelength=1.6)


def human(v):
    if v >= 1e6:
        return f"{v / 1e6:.1f}M"
    if v >= 1e3:
        return f"{v / 1e3:.0f}k"
    return f"{v:.0f}"


def line(ax, xs, ys, rf, fmt, label_end=True):
    color, marker = SERIES.get(rf, ("#00b894", "^"))
    ax.plot(xs, ys, color=color, linewidth=2, marker=marker, markersize=8,
            markeredgecolor=SURFACE, markeredgewidth=1.5, label=COPIES.get(rf, f"{rf} copies"))
    if label_end and xs:
        ax.annotate(f"{COPIES.get(rf, rf)}  {fmt(ys[-1])}", (xs[-1], ys[-1]),
                    xytext=(8, 0), textcoords="offset points", va="center",
                    color=INK, fontsize=10)


def brokers_axis(ax, counts):
    ax.set_xticks(counts)
    ax.set_xlabel("Brokers", color=INK_2, fontsize=10)
    lo, hi = min(counts), max(counts)
    pad = max(1, (hi - lo)) * 0.15
    ax.set_xlim(lo - pad, hi + pad * 4)  # room for end labels


def plot_throughput(rows, setup, outdir):
    panels = [(True, "fsync on (crash-safe)"), (False, "fsync off")]
    present = [p for p in panels if any(k[0] == setup and k[1] == "throughput" and k[4] == p[0] for k in rows)]
    if not present:
        return None
    fig, axes = plt.subplots(1, len(present), figsize=(6.2 * len(present), 4.2), facecolor=SURFACE, squeeze=False)
    for ax, (fsync, title) in zip(axes[0], present):
        style(ax)
        counts = sorted({k[2] for k in rows if k[0] == setup and k[1] == "throughput" and k[4] == fsync})
        for rf in sorted({k[3] for k in rows if k[0] == setup and k[1] == "throughput" and k[4] == fsync}):
            pts = sorted((k[2], float(r["value1"])) for k, r in rows.items()
                         if k[0] == setup and k[1] == "throughput" and k[3] == rf and k[4] == fsync)
            line(ax, [p[0] for p in pts], [p[1] for p in pts], rf, human)
        brokers_axis(ax, counts)
        top = max(float(r["value1"]) for k, r in rows.items()
                  if k[0] == setup and k[1] == "throughput" and k[4] == fsync)
        ax.set_ylim(0, top * 1.15)
        ax.yaxis.set_major_formatter(matplotlib.ticker.FuncFormatter(lambda v, _: human(v)))
        ax.set_title(title, loc="left", color=INK, fontsize=12, fontweight="bold", pad=26)
        ax.set_ylabel("Committed messages/s (Acks=All)", color=INK_2, fontsize=10)
        legend(ax)
    fig.suptitle(f"Throughput ({setup}); each panel has its own scale", x=0.01, ha="left", color=INK_2, fontsize=10)
    fig.tight_layout()
    path = os.path.join(outdir, "throughput.png")
    fig.savefig(path, dpi=200, facecolor=SURFACE)
    plt.close(fig)
    return path


def plot_latency(rows, setup, outdir):
    fsync = True
    keys = [k for k in rows if k[0] == setup and k[1] == "latency" and k[4] == fsync]
    if not keys:
        fsync = False
        keys = [k for k in rows if k[0] == setup and k[1] == "latency"]
    if not keys:
        return None
    fig, axes = plt.subplots(1, 2, figsize=(12.4, 4.2), facecolor=SURFACE, sharey=True)
    counts = sorted({k[2] for k in keys})
    for ax, (col, title) in zip(axes, [("value1", "p50"), ("value2", "p99")]):
        style(ax)
        for rf in sorted({k[3] for k in keys}):
            pts = sorted((k[2], float(rows[k][col])) for k in keys if k[3] == rf)
            line(ax, [p[0] for p in pts], [p[1] for p in pts], rf, lambda v: f"{v:.1f} ms")
        brokers_axis(ax, counts)
        ax.set_title(f"{title} latency", loc="left", color=INK, fontsize=12, fontweight="bold", pad=26)
        ax.set_ylabel("Send to consumer (ms)", color=INK_2, fontsize=10)
        legend(ax)
    # Both panels share one scale, set after both are drawn.
    top = max(max(float(rows[k]["value1"]), float(rows[k]["value2"])) for k in keys)
    axes[0].set_ylim(0, top * 1.15)
    fig.suptitle(f"Latency ({setup}, fsync {'on' if fsync else 'off'}, one message per ms)",
                 x=0.01, ha="left", color=INK_2, fontsize=10)
    fig.tight_layout()
    path = os.path.join(outdir, "latency.png")
    fig.savefig(path, dpi=200, facecolor=SURFACE)
    plt.close(fig)
    return path


def write_table(rows, setup, outdir):
    configs = sorted({(k[2], k[3], k[4]) for k in rows if k[0] == setup},
                     key=lambda c: (not c[2], c[1], c[0]))
    lines = [f"# Benchmark results ({setup})", "",
             "Medians of each configuration's runs. Throughput is committed messages/s with Acks=All;",
             "latency is the time from send until a consumer has the message.", "",
             "| Brokers | Copies | fsync | Throughput (msg/s) | p50 latency (ms) | p99 latency (ms) |",
             "|---:|---:|---|---:|---:|---:|"]
    for n, rf, fs in configs:
        t = rows.get((setup, "throughput", n, rf, fs))
        lat = rows.get((setup, "latency", n, rf, fs))
        lines.append("| {} | {} | {} | {} | {} | {} |".format(
            n, rf, "on" if fs else "off",
            f"{float(t['value1']):,.0f}" if t else "",
            f"{float(lat['value1']):.2f}" if lat else "",
            f"{float(lat['value2']):.2f}" if lat else ""))
    path = os.path.join(outdir, "results.md")
    with open(path, "w") as f:
        f.write("\n".join(lines) + "\n")
    return path


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("csv", nargs="+", help="CSV file(s) written by bench -out")
    ap.add_argument("--setup", help="which setup label to plot (default: the most recent)")
    ap.add_argument("--outdir", help="where to write the charts (default: next to the first CSV)")
    args = ap.parse_args()

    rows, setups = load(args.csv)
    if not rows:
        sys.exit("no median rows found")
    setup = args.setup or setups[-1]
    if setup not in setups:
        sys.exit(f"setup {setup!r} not in the CSV (have: {', '.join(setups)})")
    outdir = args.outdir or os.path.dirname(os.path.abspath(args.csv[0]))
    os.makedirs(outdir, exist_ok=True)
    for path in (plot_throughput(rows, setup, outdir), plot_latency(rows, setup, outdir), write_table(rows, setup, outdir)):
        if path:
            print("wrote", path)


if __name__ == "__main__":
    main()
