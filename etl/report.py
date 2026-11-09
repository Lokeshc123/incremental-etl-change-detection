"""Tables and figures for REPORT.md, from the raw results.  python -m etl.report

Rewrites the generated blocks of REPORT.md (between <!-- generated:NAME --> and <!-- /generated -->) and the
PNG figures in figures/. Prose outside those blocks is written by hand. Also prints a few values the prose cites.
"""
import json
import math
import os
import re
from statistics import NormalDist, mean, median

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

RUNS = {  # the runs the report is based on: Azure Standard_D4s_v5, Docker Compose; see results/ENVIRONMENT.md
    "matrix": "results/raw/20261002T170614Z_matrix",
    "late_commit": "results/raw/20261002T195551Z_late_commit",
    "cost": "results/raw/20261002T203510Z_cost",
}
REPORT = "REPORT.md"
NAMES = {"full_reload": "Full reload", "hash_naive": "Hash, naive", "hash_sentinel": "Hash, sentinel",
         "hash_injective": "Hash, injective", "ts_clock": "Timestamp", "cdc_default_aware": "CDC, default",
         "cdc_full_aware": "CDC, full"}
METHODS = list(NAMES)
CHURNS = [0.001, 0.01, 0.1, 0.3, 0.6, 1.0]
SIZES = (10_000, 100_000, 1_000_000)
Z95 = NormalDist().inv_cdf(0.975)


# --- interval estimates for rates. Timed results have 3 runs, too few for a confidence interval: their
# medians are shown with the range of the runs instead (est). ---

def wilson(k, n, z=Z95):
    """95% Wilson score interval for the proportion k/n."""
    if n <= 0 or not 0 <= k <= n:
        raise ValueError((k, n))
    p, z2 = k / n, z * z
    centre = (p + z2 / (2 * n)) / (1 + z2 / n)
    half = z * math.sqrt(p * (1 - p) / n + z2 / (4 * n * n)) / (1 + z2 / n)
    return (0.0 if k == 0 else centre - half), (1.0 if k == n else centre + half)


def rule_of_three(n):
    """Approximate 95% upper bound on a rate after zero events in n trials."""
    if n <= 0:
        raise ValueError(n)
    return 3 / n


# --- formatting ---

def secs(x):
    return f"{x:.2f}" if x < 10 else f"{x:.0f}"


def est(xs, f=secs):
    """Median, with the range of the runs (min to max) in brackets unless all values round the same."""
    m, lo, hi = f(median(xs)), f(min(xs)), f(max(xs))
    return m if lo == hi else f"{m} [{lo}–{hi}]"


def pct(x):
    return "100%" if x == 1 else f"{100 * x:.1f}%" if x >= 0.01 else f"{100 * x:.2g}%"


def rate(k, n):
    """'k/n = rate [Wilson interval]', or the rule-of-three bound when k is 0."""
    if k == 0:
        return f"0 of {n:,}", "0%", f"≤ {pct(rule_of_three(n))}"
    lo, hi = wilson(k, n)
    return f"{k:,} of {n:,}", pct(k / n), f"{pct(lo)}–{pct(hi)}"


def churn(c):
    return f"{c:.1%}".replace(".0%", "%")


def table(header, rows):
    out = ["| " + " | ".join(header) + " |", "|" + " --- |" * len(header)]
    return "\n".join(out + ["| " + " | ".join(str(c) for c in row) + " |" for row in rows])


def load(name):
    with open(os.path.join(RUNS[name], "results.jsonl")) as f:
        return [json.loads(line) for line in f]


# --- figures: PNG on white, colour-blind-safe order (validated), a distinct marker per series as second encoding ---

SERIES = ["#2a78d6", "#eb6834", "#1baf7a", "#eda100", "#e87ba4"]
MARKERS = ["o", "s", "^", "D", "v"]


def figure(path, series, xlabel, ylabel, xticks, log=False, aside=None, aside_text="", whiskers=True):
    """series: {label: (xs, centres, lows, highs)}. Thin faint whiskers show the range, so they don't read as lines.

    aside: {label: [(x, y), ...]}, single runs kept out of the whiskers and drawn as hollow markers, with
    aside_text next to the highest one. The legend sits above the plot.
    """
    plt.rcParams.update({"font.size": 11, "axes.spines.top": False, "axes.spines.right": False})
    fig, ax = plt.subplots(figsize=(8, 4.8), dpi=150)
    for (label, (xs, ys, lo, hi)), color, marker in zip(series.items(), SERIES, MARKERS):
        if whiskers:
            ax.errorbar(xs, ys, yerr=[[y - v for y, v in zip(ys, lo)], [v - y for y, v in zip(ys, hi)]], fmt="none",
                        ecolor=color, elinewidth=1, capsize=2, alpha=0.45)
        ax.plot(xs, ys, color=color, marker=marker, markersize=6, linewidth=2, label=label)
    for label, color, marker in zip(series, SERIES, MARKERS):
        if aside and label in aside:
            ax.plot(*zip(*aside[label]), linestyle="none", marker=marker, markersize=6, markerfacecolor="white",
                    color=color)
    if aside:
        x, y = max((p for ps in aside.values() for p in ps), key=lambda p: p[1])
        ax.annotate(aside_text, (x, y), xytext=(10, -4), textcoords="offset points", fontsize=9, color="#52514e")
    if log:
        ax.set_xscale("log")
        ax.set_yscale("log")
        # Top at the next power of ten, so it is labelled; bottom just below the smallest value drawn.
        drawn = [v for _, ys, lo, hi in series.values() for v in ys + (lo + hi if whiskers else [])]
        drawn += [y for ps in (aside or {}).values() for _, y in ps]
        ax.set_ylim(min(drawn) / 1.3, 10 ** math.ceil(math.log10(max(drawn))))
    ax.set_xticks([v for v, _ in xticks], [t for _, t in xticks])
    ax.minorticks_off() if log else None
    ax.grid(axis="y", color="#e1e0d9")
    ax.set_xlabel(xlabel)
    ax.set_ylabel(ylabel)
    ax.legend(frameon=False, loc="lower left", bbox_to_anchor=(0, 1.01), ncol=len(series), fontsize=10,
              handletextpad=0.4, columnspacing=1.2)
    fig.tight_layout()
    os.makedirs(os.path.dirname(path), exist_ok=True)
    fig.savefig(path, metadata={"Software": None})
    plt.close(fig)


# --- sections: each returns {block name: Markdown} ---

MATRIX_COLUMNS = {"Full reload": ["full_reload"], "Hash, naive": ["hash_naive"], "Hash, sentinel": ["hash_sentinel"],
                  "Hash, injective": ["hash_injective"], "Timestamp, `now()`": ["ts_now"],
                  "Timestamp, `clock_timestamp()`": ["ts_clock"], "Timestamp, 10 s lookback": ["ts_clock_lookback10s"],
                  "CDC, default + naive": ["cdc_default_naive"],
                  "CDC, other three": ["cdc_default_aware", "cdc_full_naive", "cdc_full_aware"]}


README_STRATEGIES = {"hash_naive": "Hash, naive `concat_ws`", "hash_sentinel": "Hash, sentinel (dbt-style)",
                     "hash_injective": "Hash, injective", "ts_clock": "Timestamp, `clock_timestamp()`",
                     "ts_clock_lookback10s": "Timestamp, 10 s lookback",
                     "cdc_default_naive": "CDC, `DEFAULT`, naive applier",
                     "cdc_default_aware": "CDC, `DEFAULT`, TOAST-aware applier"}


def matrix():
    rows = load("matrix")
    conditions = list(dict.fromkeys(r["condition"] for r in rows))
    strategies = list(dict.fromkeys(r["strategy"] for r in rows))
    n = {c: next(r["changes"] for r in rows if r["condition"] == c) for c in conditions}
    missed = {(r["condition"], r["strategy"]): r["missed_insert"] + r["missed_update"] + r["missed_delete"]
              for r in rows}
    wrong = {(r["condition"], r["strategy"]): missed[r["condition"], r["strategy"]] + r["misapplied"] for r in rows}
    blocks = {}

    out, failing = [], []
    for c in conditions:
        cells = [f"`{c}`", n[c]]
        for column, ss in MATRIX_COLUMNS.items():
            rs = [r for r in rows if r["condition"] == c and r["strategy"] in ss]
            m = max(missed[c, r["strategy"]] for r in rs)
            w = max(r["misapplied"] for r in rs)
            cells.append("ok" if not m + w else f"{m} missed" if m else f"{w} misapplied")
            if m + w:
                failing.append((c, column, m or w, "missed" if m else "misapplied"))
        out.append(cells)
    bounds = ", ".join(f"{pct(rule_of_three(k))} for n = {k}" for k in sorted(set(n.values())))
    blocks["matrix"] = table(["Condition", "Changes (n)", *MATRIX_COLUMNS], out) + (
        f"\n\nOne run per cell. An \"ok\" cell with n changes has a 95% upper bound of 3/n on the per-change failure"
        f" rate: {bounds}.")

    out = []
    for c, column, k, kind in failing:
        if k > n[c]:
            out.append([f"`{c}`", column, kind, f"{k} rows; n = {n[c]}", "", "no interval: the count includes the"
                        " row the background session updates"])
        else:
            out.append([f"`{c}`", column, kind, *rate(k, n[c])])
    blocks["matrix_rates"] = table(["Condition", "Strategy", "Kind", "Wrong rows of n changes", "Rate",
                                    "95% Wilson interval"], out)

    out = []
    for s in strategies:
        clean_m = [c for c in conditions if not missed[c, s]]
        clean_w = [c for c in conditions if not wrong[c, s]]
        nm, nw = sum(n[c] for c in clean_m), sum(n[c] for c in clean_w)
        out.append([f"`{s}`", len(clean_m), f"{nm:,}", pct(rule_of_three(nm)) if nm else "",
                    len(clean_w), f"{nw:,}", pct(rule_of_three(nw)) if nw else ""])
    blocks["matrix_zero"] = table(["Strategy", "Conditions with 0 missed", "n", "95% bound on miss rate",
                                   "Conditions with 0 wrong", "n", "95% bound on miss + misapply rate"], out)

    readme = ["null_shift", "delim_shift", "same_timestamp", "clock_skew_behind", "long_tx", "unchanged_toast"]
    out = []
    for s, label in README_STRATEGIES.items():
        cells = [label]
        for c in readme:
            k = wrong[c, s]
            cells.append(f"{k}/{n[c]} †" if k > n[c] else f"{pct(k / n[c])} ({k}/{n[c]})")
        out.append(cells)
    blocks["readme_matrix"] = table(["Strategy", *(f"`{c}`" for c in readme)], out)
    return blocks


def late_commit():
    rows = load("late_commit")
    k = rows[0]["changes"]
    lost = lambda r: r["missed_update"] + r["misapplied"]  # noqa: E731
    gap = lambda stamp, think, hold: hold + (think if stamp == "now()" else 0)  # noqa: E731

    def cell(stamp, think, hold, interval, mult):
        rs = [r for r in rows if r["stamp"] == stamp and r["think"] == think and r["hold"] == hold
              and r["interval"] == interval and r["hold"] < 5
              and math.isclose(r["lookback"], mult * gap(stamp, think, hold), abs_tol=1e-9)]
        assert len(rs) == 3, (stamp, think, hold, interval, mult, len(rs))
        return rs

    def rng(rs):
        m = [lost(r) for r in rs]
        return f"{min(m)}" if min(m) == max(m) else f"{min(m)}–{max(m)}"

    def per_run(rs):
        hits, n, _ = rate(sum(lost(r) > 0 for r in rs), len(rs))
        return f"{hits} [{_}]"

    settings = [(s, t, h, i) for s in ("clock_timestamp()", "now()") for t in (0.0, 0.5) for h in (0.05, 0.2, 1.0)
                for i in (0.05, 0.5)]
    mults = (0, 0.5, 1, 2)
    blocks = {"late_commit": table(
        ["Stamp", "Before write (s)", "Hold (s)", "Sync interval (s)", "Nominal gap (s)", "No lookback", "0.5 × gap",
         "1 × gap", "2 × gap"],
        [[f"`{s}`", f"{t:g}", f"{h:g}", f"{i:g}", f"{gap(s, t, h):g}", *(rng(cell(s, t, h, i, m)) for m in mults)]
         for s, t, h, i in settings])}

    out = []
    for m, label in zip(mults, ("No lookback", "0.5 × gap", "1 × gap", "2 × gap")):
        rs = [r for st in settings for r in cell(*st, m)]
        out.append([label, *rate(sum(map(lost, rs)), k * len(rs)), per_run(rs)])
    idle = [r for r in rows if r["hold"] >= 5]
    out.append([f"Held {idle[0]['hold']:g} s, lookback {idle[0]['lookback']:g} s",
                *rate(sum(map(lost, idle)), k * len(idle)), per_run(idle)])
    blocks["late_commit_rates"] = table(["Lookback", "Changes missed of n", "Rate", "95% interval (Wilson; rule of three at 0)",
                                         "Runs with any miss [same]"], out)

    blocks["late_commit_rows"] = table(
        ["Hold (s)", "Sync interval (s)", "No lookback", "1 × gap", "2 × gap"],
        [[f"{h:g}", f"{i:g}", *(f"{round(mean(r['tgt_rows_written'] for r in cell('clock_timestamp()', 0.0, h, i, m))):,}"
                                for m in (0, 1, 2))]
         for h in (0.05, 0.2, 1.0) for i in (0.05, 0.5)])

    series = {}
    for hold in (0.05, 0.2, 1.0):
        runs = [[lost(r) for r in cell("clock_timestamp()", 0.0, hold, 0.05, m)] for m in mults]
        series[f"Hold {hold:g} s"] = (mults, [mean(v) for v in runs], [min(v) for v in runs], [max(v) for v in runs])
    figure("figures/late_commit_lookback.png", series,
           "Lookback window, as a multiple of the gap between stamp and commit",
           f"Rows missed of {k}\n(mean; whiskers: range of 3 runs, min to max)",
           [(0, "none"), (0.5, "0.5 × gap"), (1, "1 × gap"), (2, "2 × gap")])

    print("Largest observed commit minus stamp (s), per nominal gap:",
          sorted({(round(gap(r["stamp"], r["think"], r["hold"]), 2), round(r["max_commit_minus_stamp"], 2))
                  for r in rows}))
    return blocks


def cost():
    rows = load("cost")
    m = [r for r in rows if "sync" in r]

    def runs(n, s, c, key="seconds", part="sync"):
        return [r[part][key] for r in m if r["rows"] == n and r["strategy"] == s and r["churn"] == c]

    med = {(n, s, c): median(runs(n, s, c)) for n in SIZES for s in METHODS for c in CHURNS}
    checks = [r for r in rows if "check" in r]
    print(f"Correctness checks clean: {sum(not any(r['check'].values()) for r in checks)} of {len(checks)}")
    reps = {len(runs(n, s, c)) for n in SIZES for s in METHODS for c in CHURNS}
    print(f"Repeats per cost configuration: {sorted(reps)}")
    blocks = {f"cost_{n}": table(["Churn", *NAMES.values()], [[churn(c), *(est(runs(n, s, c)) for s in METHODS)]
                                                              for c in CHURNS])
              for n in SIZES}

    out = []
    for n in SIZES:
        row = [f"{n:,}"]
        for s in METHODS[1:]:
            first = next((c for c in CHURNS if med[n, s, c] >= med[n, "full_reload", c]), None)
            if first is None:
                row.append("never")
                continue
            i = CHURNS.index(first)
            cell = f"{churn(CHURNS[i - 1])}–{churn(first)}" if i else f"≤ {churn(first)}"
            mine, reload = runs(n, s, first), runs(n, "full_reload", first)
            row.append(cell + (" (tied)" if min(mine) <= max(reload) and min(reload) <= max(mine) else ""))
        out.append(row)
    blocks["crossover"] = table(["Rows", *list(NAMES.values())[1:]], out)

    blocks["hash_cpu"] = table(["Rows", *list(NAMES.values())[1:4]],
                               [[f"{n:,}", *(est(runs(n, s, 0.001, "server_cpu_seconds"), lambda v: f"{v:.2f}") for s in METHODS[1:4])]
                                for n in SIZES])

    out = []
    for s in METHODS:
        xs = [r["workload"]["wal_bytes"] / r["changes"] for r in m if r["strategy"] == s and r["churn"] >= 0.1]
        out.append([NAMES[s], "`FULL`" if s == "cdc_full_aware" else "`DEFAULT`", len(xs),
                    est(xs, lambda v: f"{v:,.0f}")])
    blocks["wal"] = table(["Strategy running", "Replica identity", "n", "WAL bytes per update"], out)

    mb = lambda v: f"{v / 1e6:,.0f}"  # noqa: E731
    out = []
    for s in ("cdc_default_aware", "cdc_full_aware"):
        for c in CHURNS:
            out.append([NAMES[s], churn(c), f"{median(runs(1_000_000, s, c, 'tgt_rows_written')):,.0f}",
                        est(runs(1_000_000, s, c, "wal_bytes", "workload"), mb),
                        est(runs(1_000_000, s, c, "wal_bytes"), mb),
                        est(runs(1_000_000, s, c, "server_cpu_seconds")),
                        est(runs(1_000_000, s, c, "client_cpu_seconds")), est(runs(1_000_000, s, c))])
    blocks["cdc_cost"] = table(["Variant", "Churn", "Rows applied", "WAL from source updates (MB)",
                                "WAL written by the sync (MB)", "Server CPU (s)", "Client CPU (s)",
                                "Wall time (s), implementation-dependent"], out)

    first = [r["sync"]["seconds"] for r in m if r["strategy"].startswith("cdc") and r["churn"] == 0.001 and r["rep"] == 0]
    print(f"First CDC sync after setup, seconds per size and identity: {[round(x, 1) for x in first]}")

    # The first CDC sync after setup reads the WAL of the initial copy: drawn on its own, not as part of the range.
    warmup = lambda r: r["strategy"].startswith("cdc") and r["churn"] == CHURNS[0] and r["rep"] == 0  # noqa: E731
    series, aside = {}, {}
    for s in ("full_reload", "hash_injective", "ts_clock", "cdc_default_aware", "cdc_full_aware"):
        spread = [[r["sync"]["seconds"] for r in m if r["rows"] == 1_000_000 and r["strategy"] == s and r["churn"] == c
                   and not warmup(r)] for c in CHURNS]
        series[NAMES[s]] = (CHURNS, [med[1_000_000, s, c] for c in CHURNS], list(map(min, spread)),
                            list(map(max, spread)))
        aside[NAMES[s]] = [(r["churn"], r["sync"]["seconds"]) for r in m
                           if r["rows"] == 1_000_000 and r["strategy"] == s and warmup(r)]
    figure("figures/cost_1m.png", series, "Share of rows changed since the last sync (log scale)",
           "Median seconds per sync, 1,000,000 rows\n(log scale; whiskers: range of 3 runs, min to max)",
           [(c, churn(c)) for c in CHURNS], log=True, aside={k: v for k, v in aside.items() if v},
           aside_text="hollow: first CDC sync after setup")
    # README version: medians only; the ranges are in the report's Table 4 and figure.
    figure("figures/cost_1m_readme.png", series, "Share of rows changed since the last sync (log scale)",
           "Median seconds per sync, 1,000,000 rows\n(log scale; median of 3 runs)",
           [(c, churn(c)) for c in CHURNS], log=True, whiskers=False)
    return blocks


BLOCK = re.compile(r"(<!-- generated:(\w+) -->\n).*?(\n<!-- /generated -->)", re.S)


def fill(text, blocks):
    """Replace every generated block in text. Returns the new text and the names of the blocks it holds."""
    used = []

    def sub(match):
        used.append(match[2])
        return match[1] + blocks[match[2]] + match[3]

    return BLOCK.sub(sub, text), used


if __name__ == "__main__":
    blocks = {**matrix(), **late_commit(), **cost()}
    used = []
    for path in (REPORT, "README.md"):
        with open(path, encoding="utf-8") as f:
            text, names = fill(f.read(), blocks)
        with open(path, "w", encoding="utf-8", newline="\n") as f:
            f.write(text)
        used += names
    if sorted(used) != sorted(blocks):  # every generated block lands in exactly one place
        raise ValueError(f"blocks in documents {sorted(used)} != generated {sorted(blocks)}")
    print(f"Rewrote {len(blocks)} blocks in {REPORT} and README.md")
