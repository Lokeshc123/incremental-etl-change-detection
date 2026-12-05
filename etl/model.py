"""Miss-rate model for timestamp detection under late commits, and the tables and figures that test it.

    python -m etl.model            # uses the newest miss_model, unbounded and matrix_xmin runs

The model. A sync reads the source at its snapshot time and moves the watermark to the newest committed
stamp, which with steady background commits is (almost) the snapshot time itself. A row stamped at t and
committed at t + g is then lost if and only if some sync takes its snapshot in (t + L, t + g), where L is
the lookback: that sync moves the watermark past t + L while the row is still invisible, and every later
sync filters it out. With syncs every T seconds at a phase unrelated to the writers, the chance that one
lands in a window of length g - L is

    P(miss) = clamp((g - L) / T, 0, 1)

T is the time from one sync's start to the next (sleep interval plus the sync's own duration). Nothing is
fitted: g is each row's measured commit-minus-stamp gap, T the measured mean sync period, L the setting.
The expected misses of a run are the sum of P over its rows.

Assumptions, each a way the model can fail: the watermark tracks snapshot time (it lags by up to one
heartbeat, 10 ms here, which shortens the effective window); sync times are independent of commits;
rows in one transaction share a fate (the sum is right in expectation, but the variance is per transaction).

Lag-corrected variant. The watermark is the newest committed stamp, not the snapshot time: with a heartbeat
committing every `beat` seconds it trails the snapshot by beat/2 on average, which shortens every window by
that much: P = clamp((g - L - beat/2) / T, 0, 1). This correction was added after the first 60 runs of the
new sweep showed the base model running 2 to 6 points high; beat/2 comes from the harness design, not a fit.
"""
import glob
import json
import math
import os
import statistics as st
from collections import defaultdict

import numpy as np

RAW = "results/raw"
OUT_MD = "docs/miss-model-results.md"
FIG = "figures"
BLUE, ORANGE, GREY = "#257de0", "#f47230", "#8a8a8a"


LAG = 0.005  # half the heartbeat interval (beat = 0.01 s in run.late_commit), see the module docstring


def p_miss(gap, lookback, period, lag=0.0):
    return min(1.0, max(0.0, (gap - lookback - lag) / period))


def expected_misses(gaps, lookback, period, lag=0.0):
    return sum(p_miss(g, lookback, period, lag) for g in gaps)


def wilson(k, n, z=1.96):
    if n == 0:
        return (float("nan"), float("nan"))
    if k == 0:
        return (0.0, 3 / n)  # rule of three
    p = k / n
    d = 1 + z * z / n
    c = (p + z * z / (2 * n)) / d
    h = z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n)) / d
    return (max(0.0, c - h), min(1.0, c + h))


def newest(name):
    paths = sorted(p for p in glob.glob(os.path.join(RAW, f"*_{name}")) if os.path.isdir(p))
    if not paths:
        raise SystemExit(f"no {name} run in {RAW}")
    return paths[-1]


def load(path):
    with open(os.path.join(path, "results.jsonl")) as f:
        return [json.loads(line) for line in f]


def period_of(r, interval):
    # A run that made fewer than two syncs while the writers ran has no measured period.
    return r["sync_period"] or interval + r["sync_seconds"] / r["syncs"]


def missed(r):
    return r["missed_insert"] + r["missed_update"]


# --- out-of-sample sweep ---

def miss_model_cells(rows):
    cells = defaultdict(list)
    for r in rows:
        per = period_of(r, r["interval"])
        pred = expected_misses(r["row_gaps"], r["lookback"], per)
        lagp = expected_misses(r["row_gaps"], r["lookback"], per, LAG)
        cells[(r["hold"], r["interval"], r["lookback"])].append(
            (pred / r["changes"], missed(r) / r["changes"], lagp / r["changes"]))
    out = []
    for (hold, interval, lookback), v in sorted(cells.items()):
        pred = [x[0] for x in v]
        meas = [x[1] for x in v]
        out.append({"hold": hold, "interval": interval, "lookback": lookback, "pred": st.mean(pred),
                    "meas": st.mean(meas), "lo": min(meas), "hi": max(meas), "runs": len(v),
                    "pred_lag": st.mean(x[2] for x in v)})
    return out


def summary(cells, key="pred"):
    pred = np.array([c[key] for c in cells])
    meas = np.array([c["meas"] for c in cells])
    inner = (pred > 0.02) & (pred < 0.98)
    err = np.abs(pred - meas)
    return {"cells": len(cells), "inner": int(inner.sum()), "mae": err.mean(), "mae_inner": err[inner].mean(),
            "max_err": err.max(), "corr": np.corrcoef(pred, meas)[0, 1],
            "bias": (pred - meas).mean(),
            "within_range": sum(c["lo"] - 0.025 <= c[key] <= c["hi"] + 0.025 for c in cells)}


def october_check(path="results/raw/20261002T195551Z_late_commit", lag=0.0):
    """The same model on the October late_commit runs, with the nominal gap (row gaps were not stored then)."""
    rows = load(path)
    cells = defaultdict(list)
    for r in rows:
        gap = r["hold"] + (r["think"] if r["stamp"] == "now()" else 0)
        period = r["interval"] + r["sync_seconds"] / r["syncs"]
        cells[(r["stamp"], r["think"], r["hold"], r["interval"], r["lookback"])].append(
            (p_miss(gap, r["lookback"], period, lag), r["missed_update"] / r["changes"]))
    return [{"pred": st.mean(p for p, _ in v), "meas": st.mean(m for _, m in v),
             "lo": min(m for _, m in v), "hi": max(m for _, m in v)} for v in cells.values()]


# --- unbounded case ---

def unbounded_table(rows, case):
    by = defaultdict(list)
    for r in rows:
        if r["case"] == case:
            by[r["strategy"]].append(r)
    out = []
    for name, rs in by.items():
        lb = float(name.split()[1].rstrip("s")) if name.startswith("lookback") else None
        k, n = sum(missed(r) for r in rs), sum(r["changes"] for r in rs)
        pred = (sum(expected_misses(r["row_gaps"], lb, period_of(r, 0.25)) for r in rs) / n
                if lb is not None else None)
        pred_lag = (sum(expected_misses(r["row_gaps"], lb, period_of(r, 0.25), LAG) for r in rs) / n
                    if lb is not None else None)
        out.append({"strategy": name, "lookback": lb, "missed": k, "n": n, "ci": wilson(k, n),
                    "runs_any": sum(missed(r) > 0 for r in rs), "runs": len(rs), "pred": pred, "pred_lag": pred_lag,
                    "written": st.median(r["tgt_rows_written"] for r in rs),
                    "written_range": (min(r["tgt_rows_written"] for r in rs), max(r["tgt_rows_written"] for r in rs)),
                    "sync_ms": st.median(1000 * r["sync_seconds"] / r["syncs"] for r in rs),
                    "max_gap": max(max(r["row_gaps"]) for r in rs)})
    return sorted(out, key=lambda x: (x["lookback"] is None, x["lookback"] or 0))


def pct(x):
    return "0%" if x == 0 else (f"{100 * x:.2g}%" if x < 0.01 else f"{100 * x:.1f}%")


# --- figures ---

def figures(cells, oct_cells, ub):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    plt.rcParams.update({"font.size": 10, "axes.spines.top": False, "axes.spines.right": False,
                         "axes.edgecolor": GREY, "axes.labelcolor": "#333333", "xtick.color": "#555555",
                         "ytick.color": "#555555"})

    fig, ax = plt.subplots(figsize=(5.2, 4.6))
    ax.plot([0, 100], [0, 100], color=GREY, lw=1, ls="--", zorder=1)
    for lb0, color, label in ((True, BLUE, "No lookback"), (False, ORANGE, "Lookback = 0.5 × hold")):
        cs = [c for c in cells if (c["lookback"] == 0) == lb0]
        x = np.array([100 * c["pred"] for c in cs])
        y = np.array([100 * c["meas"] for c in cs])
        yerr = np.array([[100 * (c["meas"] - c["lo"]) for c in cs], [100 * (c["hi"] - c["meas"]) for c in cs]])
        ax.errorbar(x, y, yerr=yerr, fmt="o", ms=5, color=color, ecolor=color, elinewidth=1, capsize=0,
                    mec="white", mew=1, label=label, zorder=3)
    ax.set_xlabel("Predicted miss rate (%)")
    ax.set_ylabel("Measured miss rate (%)")
    ax.set_xlim(-3, 103)
    ax.set_ylim(-3, 103)
    ax.grid(color="#e6e6e6", lw=0.6)
    ax.legend(frameon=False, loc="upper left")
    fig.tight_layout()
    fig.savefig(os.path.join(FIG, "miss_model_pred_vs_meas.png"), dpi=200)
    plt.close(fig)

    lbs = [u for u in ub if u["lookback"] is not None]
    xm = [u for u in ub if u["strategy"] == "xmin watermark"][0]
    x = [u["lookback"] for u in lbs]
    fig, (ax, bx) = plt.subplots(1, 2, figsize=(9.6, 3.9))
    y = [100 * u["missed"] / u["n"] for u in lbs]
    lo = [100 * (u["missed"] / u["n"] - u["ci"][0]) for u in lbs]
    hi = [100 * (u["ci"][1] - u["missed"] / u["n"]) for u in lbs]
    ax.errorbar(x, y, yerr=[lo, hi], fmt="o-", color=BLUE, lw=2, ms=6, mec="white", mew=1, capsize=0,
                label="Timestamp + lookback (95% CI)")
    ax.plot(x, [100 * u["pred"] for u in lbs], ls="--", color=GREY, lw=1.2, label="Model prediction")
    ub95 = 100 * xm["ci"][1]
    ax.plot([0, 4], [ub95, ub95], color=ORANGE, lw=2, ls=":",
            label=f"xmin watermark: 0 of {xm['n']:,} (95% bound {ub95:.2f}%)")
    ax.set_yscale("log")
    ax.set_xlabel("Lookback window (s)")
    ax.set_ylabel("Changes missed (%, log scale)")
    ax.set_title("Misses", loc="left", fontsize=10)
    ax.legend(frameon=False, fontsize=8.5)
    bx.plot(x, [u["written"] for u in lbs], "o-", color=BLUE, lw=2, ms=6, mec="white", mew=1,
            label="Timestamp + lookback")
    bx.plot([0, 4], [xm["written"]] * 2, color=ORANGE, lw=2, label="xmin watermark")
    bx.set_yscale("log")
    bx.set_xlabel("Lookback window (s)")
    bx.set_ylabel("Target rows written per run (median, log)")
    bx.set_title("Cost", loc="left", fontsize=10)
    bx.legend(frameon=False, fontsize=8.5)
    for a in (ax, bx):
        a.grid(color="#e6e6e6", lw=0.6)
    fig.tight_layout()
    fig.savefig(os.path.join(FIG, "unbounded_lookback.png"), dpi=200)
    plt.close(fig)


# --- report ---

def main():
    mm_path, ub_path, mx_path = newest("miss_model"), newest("unbounded"), newest("matrix_xmin")
    mxc_path = newest("unbounded_max_xmin")
    cells = miss_model_cells(load(mm_path))
    s, sl = summary(cells), summary(cells, "pred_lag")
    oct_cells = october_check()
    so, sol = summary(oct_cells), summary(october_check(lag=LAG))
    ub_rows = load(ub_path) + load(mxc_path)
    ub, idle = unbounded_table(ub_rows, "pareto"), unbounded_table(ub_rows, "idle")
    mx = load(mx_path)
    cfg = json.load(open(os.path.join(mm_path, "config.json")))
    figures(cells, oct_cells, ub)

    L = []
    L.append("# Miss-rate model and snapshot-xmin watermark: results\n")
    L.append(f"Generated by `python -m etl.model` from `{mm_path}`, `{ub_path}`, `{mxc_path}` and `{mx_path}`. "
             f"Server: {cfg['postgres'].split(' on ')[0]}; platform `{cfg['platform']}`. "
             "These runs were made on a 2-vCPU cloud sandbox, not the Azure VM of the October runs, and on "
             "PostgreSQL 16 rather than 17.11 (see Threats below).\n")
    L.append("## 1. The model\n")
    L.append("A row stamped at *t* that commits at *t + g* is lost if and only if some sync takes its snapshot "
             "inside (*t + L*, *t + g*), where *L* is the lookback. With syncs every *T* seconds at a phase "
             "unrelated to the writers:\n")
    L.append("> **P(miss) = clamp((g − L) / T, 0, 1)**\n")
    L.append("*g* is each row's measured commit-minus-stamp gap, *T* the measured time from one sync's start to "
             "the next, *L* the setting. No parameter is fitted. Run expectation = sum over rows.\n")
    L.append("## 2. Does it predict? \n")
    L.append("| Data | Model | Cells | Cells strictly between 0 and 100% | Mean abs. error | Mean abs. error, in-between cells | Mean bias (pred − meas) | Max error | Correlation | Prediction inside measured range ±2.5 pts |")
    L.append("| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |")
    runs = sum(c['runs'] for c in cells)
    for data, model, x in ((f"New sweep ({runs} runs)", "base", s), (f"New sweep ({runs} runs)", "lag-corrected", sl),
                           ("October `late_commit` (291 runs, nominal gap)", "base", so),
                           ("October `late_commit` (291 runs, nominal gap)", "lag-corrected", sol)):
        L.append(f"| {data} | {model} | {x['cells']} | {x['inner']} | {100 * x['mae']:.1f} pts | "
                 f"{100 * x['mae_inner']:.1f} pts | {100 * x['bias']:+.1f} pts | {100 * x['max_err']:.1f} pts | "
                 f"{x['corr']:.3f} | {x['within_range']} of {x['cells']} |")
    L.append("")
    L.append("The base model was written down after seeing the October data and before the new sweep was run, so "
             "its row for the new sweep is the out-of-sample test. The lag correction was added after the first 60 "
             "new runs showed a consistent overprediction; it uses half the heartbeat interval from the harness "
             "design, not a fitted value, but it is not an out-of-sample result.\n")
    L.append("![Predicted against measured](../figures/miss_model_pred_vs_meas.png)\n")
    L.append("**Table M1.** New sweep, per cell: mean of 5 runs, measured range in brackets (timestamp detection, "
             "`clock_timestamp()`, 400 changes in 80 transactions per run).\n")
    L.append("| Hold (s) | Sync interval (s) | Lookback (s) | Predicted, base | Predicted, lag-corrected | Measured [range] |")
    L.append("| --- | --- | --- | --- | --- | --- |")
    for c in cells:
        L.append(f"| {c['hold']} | {c['interval']} | {c['lookback']:g} | {pct(c['pred'])} | {pct(c['pred_lag'])} | "
                 f"{pct(c['meas'])} [{pct(c['lo'])}–{pct(c['hi'])}] |")
    L.append("")
    worst = sorted(cells, key=lambda c: -abs(c["pred"] - c["meas"]))[:3]
    L.append("Largest errors: " + "; ".join(
        f"hold {c['hold']} s, sync {c['interval']} s, lookback {c['lookback']:g} s: predicted {pct(c['pred'])}, "
        f"measured {pct(c['meas'])}" for c in worst) + ".\n")

    L.append("## 3. Unbounded transaction length\n")
    first = [r for r in ub_rows if r["case"] == "pareto"]
    holds = [h for r in first if r["strategy"] == "xmin watermark" for h in r["holds"]]
    L.append(f"Hold times per transaction drawn from a Pareto distribution (minimum 0.05 s, tail index 1.2, capped "
             f"at 10 s so a run ends): median {st.median(holds):.2f} s, 90th percentile "
             f"{np.percentile(holds, 90):.2f} s, max {max(holds):.2f} s over the {len(holds)} transactions. Sync every "
             "0.25 s. Every strategy saw the same hold times within a repetition; 5 repetitions.\n")
    L.append("**Table M2.** Heavy-tailed hold times.\n")
    L.append("| Strategy | Missed of n | Rate [95% CI] | Predicted, base / lag-corrected | Runs with any miss | Target rows written per run, median [range] | Median sync time (ms) |")
    L.append("| --- | --- | --- | --- | --- | --- | --- |")
    for u in ub:
        L.append(f"| {u['strategy']} | {u['missed']} of {u['n']} | {pct(u['missed'] / u['n'])} "
                 f"[{pct(u['ci'][0])}–{pct(u['ci'][1])}] | {'n/a' if u['pred'] is None else pct(u['pred']) + ' / ' + pct(u['pred_lag'])} | "
                 f"{u['runs_any']} of {u['runs']} | {u['written']:,.0f} [{u['written_range'][0]:,}–{u['written_range'][1]:,}] | "
                 f"{u['sync_ms']:.1f} |")
    L.append("\n![Miss rate against lookback](../figures/unbounded_lookback.png)\n")
    L.append("With a Pareto tail of index α the share of transactions longer than *L* falls only as "
             "(0.05 / *L*)^α. Uncapped, at α = 1.2, keeping that share under 0.1% needs a window of about 16 s, "
             "and under 0.01% about 108 s, and every second of window is re-read on every sync.\n")
    L.append("Misses come in whole transactions of 5 rows: 5 of 2,000 is one transaction out of 400. The "
             "per-change intervals treat rows as independent and are too narrow, as in the report.\n")
    L.append("**Table M3.** One transaction held open 10 s among 79 short ones (idle in transaction).\n")
    L.append("| Strategy | Missed of n | Runs with any miss | Target rows written per run, median [range] |")
    L.append("| --- | --- | --- | --- |")
    for u in idle:
        L.append(f"| {u['strategy']} | {u['missed']} of {u['n']} | {u['runs_any']} of {u['runs']} | "
                 f"{u['written']:,.0f} [{u['written_range'][0]:,}–{u['written_range'][1]:,}] |")
    L.append("")
    L.append("## 4. The xmin watermark under the October conditions\n")
    L.append("**Table M4.** `matrix` conditions, xmin watermark, one run per cell (same grid as Report Table 1).\n")
    L.append("| Condition | Changes (n) | Result |")
    L.append("| --- | --- | --- |")
    for r in mx:
        wrong = missed(r) + r["missed_delete"] + r["misapplied"]
        L.append(f"| `{r['condition']}` | {r['changes']} | "
                 f"{'ok' if wrong == 0 else f'{wrong} missed'} |")
    L.append("")
    L.append("The max-xmin cursor is a control, not a tool we tested: it stores the largest row `xmin` seen. "
             "A transaction id is assigned at a transaction's first write, so a long transaction commits after "
             "rows with larger ids have moved the cursor past it. The snapshot, not the transaction id, is what "
             "prevents the loss.\n")
    L.append("## Threats specific to these runs\n")
    L.append("- PostgreSQL 16.15 on a 2-vCPU sandbox, not 17.11 on the Azure VM. Snapshot, visibility and "
             "commit-timestamp behaviour do not differ between the two for these workloads, but timings do; "
             "re-run with `docker compose run --rm --build runner python -m etl.run miss_model unbounded unbounded_max_xmin matrix_xmin`.")
    L.append("- The xmin watermark filters on `xmin`, a full scan of the source per sync; a production version "
             "would index a `pg_current_xact_id()` column. It assumes transaction-id epoch 0. It inherits the "
             "timestamp strategy's blindness to hard deletes.")
    L.append("- Rows in one transaction share a fate, so per-change intervals are too narrow, as in the report.")
    os.makedirs(os.path.dirname(OUT_MD), exist_ok=True)
    with open(OUT_MD, "w") as f:
        f.write("\n".join(L) + "\n")
    print("\n".join(L))


if __name__ == "__main__":
    main()
