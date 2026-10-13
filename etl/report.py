"""Tables and figures for REPORT.md, from the raw results.  python -m etl.report

Prints the report's Markdown tables and writes its SVG figures to figures/.
"""
import json
import math
import os
from statistics import mean, median

RUNS = {  # the runs the report is based on: Azure Standard_D4s_v5, P30 disk, Docker Compose
    "matrix": "results/raw/20261002T170614Z_matrix",
    "late_commit": "results/raw/20261002T195551Z_late_commit",
    "cost": "results/raw/20261002T203510Z_cost",
}
METHODS = ["full_reload", "hash_naive", "hash_sentinel", "hash_injective", "ts_clock", "cdc_default_aware",
           "cdc_full_aware"]
CHURNS = [0.001, 0.01, 0.1, 0.3, 0.6, 1.0]


def load(name):
    with open(os.path.join(RUNS[name], "results.jsonl")) as f:
        return [json.loads(line) for line in f]


def table(header, rows):
    out = ["| " + " | ".join(header) + " |", "|" + " --- |" * len(header)]
    out += ["| " + " | ".join(str(c) for c in row) + " |" for row in rows]
    print("\n".join(out) + "\n")


def secs(x):
    return f"{x:.2f}" if x < 10 else f"{x:.0f}"


# --- figures: static SVG on a light surface (a printed report), one y-axis, legend on top ---

INK, INK2, MUTED, GRID, AXIS, SURFACE = "#0b0b0b", "#52514e", "#898781", "#e1e0d9", "#c3c2b7", "#fcfcfb"
SERIES = ["#2a78d6", "#eb6834", "#1baf7a", "#eda100", "#e87ba4"]  # validated categorical order, light mode


def line_chart(path, series, x_ticks, y_ticks, x_title, y_title, log_x=False, log_y=False):
    """series: {name: [(x, y), ...]}; ticks: [(value, label), ...]."""
    w, h, left, right, top, bottom = 720, 420, 72, 24, 56, 64
    fx = (lambda v: math.log10(v)) if log_x else float
    fy = (lambda v: math.log10(v)) if log_y else float
    x0, x1 = fx(x_ticks[0][0]), fx(x_ticks[-1][0])
    y0, y1 = fy(y_ticks[0][0]), fy(y_ticks[-1][0])
    px = lambda v: left + (fx(v) - x0) / (x1 - x0) * (w - left - right)
    py = lambda v: h - bottom - (fy(v) - y0) / (y1 - y0) * (h - top - bottom)
    s = [f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {w} {h}" width="{w}" height="{h}"'
         f' font-family="system-ui, -apple-system, Segoe UI, sans-serif" font-size="12">',
         f'<rect width="{w}" height="{h}" fill="{SURFACE}"/>']
    for v, label in y_ticks:
        s.append(f'<line x1="{left}" x2="{w - right}" y1="{py(v):.1f}" y2="{py(v):.1f}" stroke="{GRID}"/>')
        s.append(f'<text x="{left - 8}" y="{py(v) + 4:.1f}" text-anchor="end" fill="{MUTED}">{label}</text>')
    s.append(f'<line x1="{left}" x2="{w - right}" y1="{h - bottom}" y2="{h - bottom}" stroke="{AXIS}"/>')
    for v, label in x_ticks:
        s.append(f'<text x="{px(v):.1f}" y="{h - bottom + 18}" text-anchor="middle" fill="{MUTED}">{label}</text>')
    s.append(f'<text x="{(left + w - right) / 2}" y="{h - 16}" text-anchor="middle" fill="{INK2}">{x_title}</text>')
    s.append(f'<text transform="translate(16 {(top + h - bottom) / 2}) rotate(-90)" text-anchor="middle"'
             f' fill="{INK2}">{y_title}</text>')
    lx = left
    for (name, points), color in zip(series.items(), SERIES):
        s.append(f'<line x1="{lx}" x2="{lx + 18}" y1="22" y2="22" stroke="{color}" stroke-width="2"/>'
                 f'<circle cx="{lx + 9}" cy="22" r="4" fill="{color}" stroke="{SURFACE}" stroke-width="2"/>')
        s.append(f'<text x="{lx + 24}" y="26" fill="{INK}">{name}</text>')
        lx += 24 + 7 * len(name) + 20
        d = " ".join(f"{'M' if i == 0 else 'L'}{px(x):.1f},{py(y):.1f}" for i, (x, y) in enumerate(points))
        s.append(f'<path d="{d}" fill="none" stroke="{color}" stroke-width="2" stroke-linejoin="round"/>')
        s += [f'<circle cx="{px(x):.1f}" cy="{py(y):.1f}" r="4" fill="{color}" stroke="{SURFACE}" stroke-width="2"/>'
              for x, y in points]
    s.append("</svg>")
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        f.write("\n".join(s) + "\n")


# --- sections ---

def matrix():
    rows = load("matrix")
    columns = {"Full reload": ["full_reload"], "Hash, naive": ["hash_naive"], "Hash, sentinel": ["hash_sentinel"],
               "Hash, injective": ["hash_injective"], "Timestamp, now()": ["ts_now"],
               "Timestamp, clock_timestamp()": ["ts_clock"], "Timestamp, 10 s lookback": ["ts_clock_lookback10s"],
               "CDC, default + naive": ["cdc_default_naive"],
               "CDC, other three": ["cdc_default_aware", "cdc_full_naive", "cdc_full_aware"]}
    out = []
    for condition in dict.fromkeys(r["condition"] for r in rows):
        cells = [f"`{condition}`", next(r["changes"] for r in rows if r["condition"] == condition)]
        for strategies in columns.values():
            rs = [r for r in rows if r["condition"] == condition and r["strategy"] in strategies]
            missed = max(r["missed_insert"] + r["missed_update"] + r["missed_delete"] for r in rs)
            wrong = max(r["misapplied"] for r in rs)
            cells.append("ok" if not missed + wrong else f"{missed} missed" if missed else f"{wrong} misapplied")
        out.append(cells)
    print("### Matrix: rows left wrong after the final sync\n")
    table(["Condition", "Changes", *columns], out)


def late_commit():
    rows = load("late_commit")

    def cell(stamp, think, hold, interval, mult):
        rs = [r for r in rows if r["stamp"] == stamp and r["think"] == think and r["hold"] == hold
              and r["interval"] == interval and r["hold"] < 5
              and math.isclose(r["lookback"], mult * (hold + (think if stamp == "now()" else 0)), abs_tol=1e-9)]
        assert len(rs) == 3, (stamp, think, hold, interval, mult, len(rs))
        return rs

    def rng(rs):
        m = [r["missed_update"] + r["misapplied"] for r in rs]
        return f"{min(m)}" if min(m) == max(m) else f"{min(m)}–{max(m)}"

    print("### Late commit: rows missed out of 200, by lookback (min–max over 3 repeats)\n")
    out = []
    for stamp in ("clock_timestamp()", "now()"):
        for think in (0.0, 0.5):
            for hold in (0.05, 0.2, 1.0):
                for interval in (0.05, 0.5):
                    gap = hold + (think if stamp == "now()" else 0)
                    out.append([f"`{stamp}`", think, hold, interval, f"{gap:g}",
                                *(rng(cell(stamp, think, hold, interval, m)) for m in (0, 0.5, 1, 2))])
    table(["Stamp", "Think (s)", "Hold (s)", "Interval (s)", "Nominal gap (s)", "No lookback", "0.5 × gap",
           "1 × gap", "2 × gap"], out)
    idle = [r["missed_update"] + r["misapplied"] for r in rows if r["hold"] >= 5]
    print(f"Idle in transaction (hold 5 s, lookback 2 s): {idle}\n")
    print("Largest observed commit minus stamp (s), per nominal gap:",
          sorted({(round(r["hold"] + (r["think"] if r["stamp"] == "now()" else 0), 2),
                   round(r["max_commit_minus_stamp"], 2)) for r in rows}), "\n")

    print("### Late commit: rows written to the target per run, by lookback (mean of 3; clock_timestamp(), think 0)\n")
    out = []
    for hold in (0.05, 0.2, 1.0):
        for interval in (0.05, 0.5):
            out.append([hold, interval, *(round(mean(r["tgt_rows_written"] for r in cell("clock_timestamp()", 0.0, hold,
                                                                                         interval, m)))
                                          for m in (0, 1, 2))])
    table(["Hold (s)", "Interval (s)", "No lookback", "1 × gap", "2 × gap"], out)

    series = {f"Hold {hold:g} s": [(m, mean(r["missed_update"] + r["misapplied"]
                                         for r in cell("clock_timestamp()", 0.0, hold, 0.05, m)))
                                    for m in (0, 0.5, 1, 2)] for hold in (0.05, 0.2, 1.0)}
    line_chart("figures/late_commit_lookback.svg", series,
               [(0, "none"), (0.5, "0.5 × gap"), (1, "1 × gap"), (2, "2 × gap")],
               [(v, str(v)) for v in (0, 50, 100, 150, 200)],
               "Lookback window, as a multiple of the gap between stamp and commit",
               "Rows missed of 200 (mean of 3 repeats)")


def cost():
    rows = load("cost")
    m = [r for r in rows if "sync" in r]
    med = {(n, s, c): median(r["sync"]["seconds"] for r in m if r["rows"] == n and r["strategy"] == s
                             and r["churn"] == c)
           for n in (10_000, 100_000, 1_000_000) for s in METHODS for c in CHURNS}
    checks = [r for r in rows if "check" in r]
    print(f"Correctness checks clean: {sum(not any(r['check'].values()) for r in checks)} of {len(checks)}\n")
    for n in (10_000, 100_000, 1_000_000):
        print(f"### Cost: median seconds per sync, {n:,} rows\n")
        table(["Churn", *METHODS], [[f"{c:.1%}".replace(".0%", "%"), *(secs(med[n, s, c]) for s in METHODS)]
                                    for c in CHURNS])

    print("### Cost: churn at which each method first takes at least as long as a full reload\n")
    out = []
    for n in (10_000, 100_000, 1_000_000):
        row = [f"{n:,}"]
        for s in METHODS[1:]:
            first = next((c for c in CHURNS if med[n, s, c] >= med[n, "full_reload", c]), None)
            before = CHURNS[CHURNS.index(first) - 1] if first and first != CHURNS[0] else None
            row.append("never" if first is None else f"{before:.1%}–{first:.0%}".replace(".0%", "%")
                       if before else f"≤ {first:.1%}")
        out.append(row)
    table(["Rows", *METHODS[1:]], out)

    print("### Cost: WAL written by the source workload per updated row (median, churn ≥ 10%)\n")
    table(["Method running", "Replica identity", "WAL bytes per update"],
          [[s, "FULL" if s == "cdc_full_aware" else "DEFAULT",
            round(median(r["workload"]["wal_bytes"] / r["changes"] for r in m if r["strategy"] == s and r["churn"] >= 0.1))]
           for s in METHODS])

    print("### Cost: server CPU seconds per sync at 0.1% churn (the cost of hashing the table)\n")
    table(["Rows", *METHODS[1:4]], [[f"{n:,}", *(f"{median(r['sync']['server_cpu_seconds'] for r in m if r['rows'] == n and r['strategy'] == s and r['churn'] == 0.001):.2f}" for s in METHODS[1:4])]
                                    for n in (10_000, 100_000, 1_000_000)])

    first = [r["sync"]["seconds"] for r in m if r["strategy"].startswith("cdc") and r["churn"] == 0.001 and r["rep"] == 0]
    print(f"First CDC sync after setup, seconds per size and identity: {[round(x, 1) for x in first]}\n")

    names = {"full_reload": "Full reload", "hash_injective": "Hash, injective", "ts_clock": "Timestamp",
             "cdc_default_aware": "CDC, default", "cdc_full_aware": "CDC, full"}
    line_chart("figures/cost_1m.svg", {label: [(c, max(med[1_000_000, s, c], 0.05)) for c in CHURNS]
                                       for s, label in names.items()},
               [(c, f"{c:.1%}".replace(".0%", "%")) for c in CHURNS],
               [(v, f"{v:g} s") for v in (0.1, 1, 10, 100, 1000)],
               "Share of rows changed since the last sync (log scale)",
               "Median seconds per sync, 1,000,000 rows (log scale)", log_x=True, log_y=True)


if __name__ == "__main__":
    matrix()
    late_commit()
    cost()
