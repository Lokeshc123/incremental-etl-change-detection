"""Experiment runner.  python -m etl.run [--quick] [experiment ...]

Every run writes to a new directory results/raw/<UTC timestamp>_<experiment>/ holding config.json
(parameters, seed, versions, server settings) and results.jsonl (one measurement per line).
"""
import argparse
import inspect
import json
import os
import platform
import random
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from functools import partial
from itertools import product

import psycopg

from etl.cdc import cdc_setup, cdc_sync
from etl.compare import compare
from etl.db import connect, reset
from etl.gen import MIX, SEED, Gen, apply, load, shift
from etl.strategies import full_reload, hash_sync, max_xmin_sync, timestamp_sync, xmin_sync

CLOCK = "clock_timestamp()"
NO_HARD_DELETES = {k: v for k, v in MIX.items() if k != "delete"}


def _cdc(identity, toast_aware):
    return {"setup": partial(cdc_setup, replica_identity=identity), "sync": partial(cdc_sync, toast_aware=toast_aware)}


# sync: brings the target up to date. setup: first call on an empty target (default: sync itself).
# stamp: the expression the source writes to updated_at (default: clock_timestamp()).
STRATEGIES = {
    "full_reload": {"sync": full_reload},
    "hash_naive": {"sync": partial(hash_sync, encoding="naive")},
    "hash_sentinel": {"sync": partial(hash_sync, encoding="sentinel")},
    "hash_injective": {"sync": partial(hash_sync, encoding="injective")},
    "ts_now": {"sync": timestamp_sync, "stamp": "now()"},
    "ts_clock": {"sync": timestamp_sync},
    "ts_clock_lookback10s": {"sync": partial(timestamp_sync, lookback="10 seconds")},
    "cdc_default_naive": _cdc("default", False),
    "cdc_default_aware": _cdc("default", True),
    "cdc_full_naive": _cdc("full", False),
    "cdc_full_aware": _cdc("full", True),
    "xmin": {"sync": xmin_sync},
    "max_xmin": {"sync": max_xmin_sync},
}


def prepare(conn, strategy, n):
    """Fresh tables holding n rows, with the strategy's first sync done. Returns (gen, sync, stamp)."""
    s = STRATEGIES[strategy]
    reset(conn)
    gen = Gen()
    load(conn, gen, n)
    conn.execute("analyze src.items")
    conn.commit()
    s.get("setup", s["sync"])(conn)
    conn.execute("analyze tgt.items")
    conn.commit()
    return gen, s["sync"], s.get("stamp", CLOCK)


# --- conditions: each drives a workload with sync calls in between and returns the number of changes made ---

def _rounds(mix, rounds=1):
    def condition(conn, gen, sync, stamp, k):
        for _ in range(rounds):
            apply(conn, gen.changes(k, mix), stamp)
            conn.commit()
            sync(conn)
        return rounds * k
    return condition


def _offsets(*seconds):
    """One batch of updates per offset, stamped that far from the writer's clock, with a sync after each."""
    def condition(conn, gen, sync, stamp, k):
        for s in seconds:
            apply(conn, gen.updates(k), f"{stamp} + interval '{s} seconds'")
            conn.commit()
            sync(conn)
        return len(seconds) * k
    return condition


def _shift(kind):
    def condition(conn, gen, sync, stamp, k):
        n = shift(conn, kind, k, stamp)
        conn.commit()
        sync(conn)
        return n
    return condition


def same_timestamp(conn, gen, sync, stamp, k):
    """Two commits carrying an identical stamp, with a sync between them."""
    ts = conn.execute(f"select {stamp}").fetchone()[0]
    for _ in range(2):
        apply(conn, gen.updates(k), f"'{ts.isoformat()}'::timestamptz")
        conn.commit()
        sync(conn)
    return 2 * k


def late_commit(conn, gen, sync, stamp, k, writers=4, per_tx=5, think=0.0, hold=0.3, interval=0.05, beat=0.01,
                holds=None, phase=0.0):
    """Concurrent writers stamp rows, then hold the transaction open for `hold` s; sync runs every `interval` s.

    `think` is time spent in the transaction before the write. now() is fixed when the transaction
    opens, so only a now() stamp counts `think` towards the gap between stamp and commit.
    A heartbeat session commits a one-row update every `beat` s: the short transactions that carry
    the newest committed stamp past the ones still open. Returns k, the changes made in held transactions.
    `holds`, if given, is one hold time per transaction (in transaction order) and replaces `hold`.
    `phase` delays the sync loop's first sync, so that sync times are not locked to the writers' start.
    """
    *changes, (_, pulse) = gen.updates(k + 1)  # distinct rows, so no writer waits on another's lock
    txs = [changes[i:i + per_tx] for i in range(0, k, per_tx)]
    if holds is not None and len(holds) != len(txs):
        raise ValueError(f"{len(holds)} holds for {len(txs)} transactions")
    done = threading.Event()

    def heartbeat():
        with connect(autocommit=True) as c:
            while not done.is_set():
                c.execute(f"update src.items set amount = amount + 1, updated_at = {stamp} where id = %s",
                          [pulse["id"]])
                time.sleep(beat)

    def writer(w):
        with connect() as c:
            time.sleep(w * (think + hold) / writers)  # stagger the writers' commits
            for j in range(w, len(txs), writers):
                c.execute("select pg_sleep(%s)", [think])
                apply(c, txs[j], stamp)
                time.sleep(hold if holds is None else holds[j])
                c.commit()

    with ThreadPoolExecutor(writers + 1) as pool:
        futures = [pool.submit(writer, w) for w in range(writers)] + [pool.submit(heartbeat)]
        try:
            time.sleep(phase)
            while not all(f.done() for f in futures[:-1]):
                sync(conn)
                time.sleep(interval)
        finally:
            done.set()
        for f in futures:
            f.result()  # re-raise a writer's error instead of reporting a quietly smaller workload
    return k


CONDITIONS = {
    "baseline": _rounds(NO_HARD_DELETES, rounds=3),
    "hard_delete": _rounds({"delete": 1}),
    "soft_delete": _rounds({"soft_delete": 1}),
    "unchanged_toast": _rounds({"update": 1}),
    "same_timestamp": same_timestamp,
    "clock_skew_ahead": _offsets(5, 0),  # a writer whose clock runs 5 s fast, then a writer with a true clock
    "clock_skew_behind": _offsets(0, -5),
    "out_of_order": _offsets(3, 1, 2),  # stamps assigned up front, written in a different order
    "null_shift": _shift("null"),
    "delim_shift": _shift("delim"),
    "long_tx": late_commit,
}


# --- metrics ---

_SNAP = """
select (pg_current_wal_lsn() - '0/0')::bigint as wal_bytes,
       s.seq_tup_read + coalesce(s.idx_tup_fetch, 0) as src_rows_read,
       t.n_tup_ins + t.n_tup_upd + t.n_tup_del as tgt_rows_written,
       d.blks_read, d.blks_hit
from pg_stat_database d, pg_stat_user_tables s, pg_stat_user_tables t
where d.datname = current_database() and s.relid = 'src.items'::regclass and t.relid = 'tgt.items'::regclass
"""


def _snap(conn):
    conn.execute("select pg_stat_force_next_flush()")
    conn.commit()
    cur = conn.execute(_SNAP)
    snap = dict(zip([d.name for d in cur.description], cur.fetchone()))
    conn.commit()
    try:  # CPU seconds of our server process: Linux, and the server must share our PID namespace (see compose)
        with open(f"/proc/{conn.info.backend_pid}/stat") as f:
            fields = f.read().rsplit(")", 1)[1].split()
        snap["server_cpu_seconds"] = (int(fields[11]) + int(fields[12])) / os.sysconf("SC_CLK_TCK")
    except OSError:
        pass
    return snap


def measure(conn, fn):
    """Run fn() and return what it cost: wall and CPU time, WAL written, rows read and written, buffer traffic.

    Row and buffer counts are what this connection's server process did, plus whatever other sessions
    had already reported; use it around single-connection work.
    """
    before, cpu, start = _snap(conn), time.process_time(), time.perf_counter()
    fn()
    seconds, client_cpu = time.perf_counter() - start, time.process_time() - cpu
    after = _snap(conn)
    return {"seconds": seconds, "client_cpu_seconds": client_cpu, **{k: after[k] - before[k] for k in before}}


# --- experiments ---

def matrix(out, n=2000, k=200, conditions=tuple(CONDITIONS), strategies=tuple(STRATEGIES)):
    """RQ1: every condition against every strategy. Missed and misapplied rows after a final sync."""
    with connect() as conn:
        for condition, strategy in product(conditions, strategies):
            gen, sync, stamp = prepare(conn, strategy, n)
            changes = CONDITIONS[condition](conn, gen, sync, stamp, k)
            sync(conn)
            out({"condition": condition, "strategy": strategy, "changes": changes, **compare(conn)})
        reset(conn)


def late_commit_sweep(out, n=2000, k=200, stamps=("now()", CLOCK), thinks=(0.0, 0.5), holds=(0.05, 0.2, 1.0),
                      intervals=(0.05, 0.5), lookbacks=(0, 0.5, 1, 2), idle=((5.0, 2.0),), reps=3):
    """H1 / RQ3: timestamp detection under late commits.

    `lookbacks` are multiples of the nominal gap between stamp and commit (hold, plus think for now()).
    `idle` adds (hold, lookback) pairs in seconds for transactions held open longer than the window.
    """
    cells = [(s, t, h, i, m * (h + (t if s == "now()" else 0)))
             for s, t, h, i, m in product(stamps, thinks, holds, intervals, lookbacks)]
    cells += [(CLOCK, 0.0, h, 0.5, lb) for h, lb in idle]
    with connect() as conn:
        for (stamp, think, hold, interval, lookback), rep in product(cells, range(reps)):
            gen, _, _ = prepare(conn, "ts_clock", n)
            timing = {"syncs": 0, "sync_seconds": 0.0}

            def sync(conn):
                start = time.perf_counter()
                timestamp_sync(conn, lookback=f"{lookback} seconds")
                timing["sync_seconds"] += time.perf_counter() - start
                timing["syncs"] += 1

            started = conn.execute("select clock_timestamp()").fetchone()[0]

            def run():
                late_commit(conn, gen, sync, stamp, k, think=think, hold=hold, interval=interval)
                sync(conn)

            cost = measure(conn, run)
            max_gap = conn.execute(
                "select extract(epoch from max(pg_xact_commit_timestamp(xmin) - updated_at))::float8"
                " from src.items where updated_at >= %s", [started]).fetchone()[0]
            out({"stamp": stamp, "think": think, "hold": hold, "interval": interval, "lookback": lookback,
                 "rep": rep, "changes": k, **compare(conn), "max_commit_minus_stamp": max_gap, **timing,
                 "tgt_rows_written": cost["tgt_rows_written"]})
        reset(conn)


def _held_run(conn, strategy, sync_fn, n, k, hold, interval, phase, holds=None):
    """One late-commit run with a timed sync. Returns the measurements shared by the two experiments below.

    `row_gaps` is commit time minus stamp for every row the held transactions changed, the input the
    miss-rate model needs. The heartbeat row is left out by its gap (it commits within a millisecond;
    the shortest hold here is 20 ms).
    """
    gen, _, _ = prepare(conn, strategy, n)
    timing = {"syncs": 0, "sync_seconds": 0.0, "first": None, "last": None}

    def sync(conn):
        start = time.perf_counter()
        sync_fn(conn)
        timing["sync_seconds"] += time.perf_counter() - start
        timing["syncs"] += 1
        timing["first"] = timing["first"] or start
        timing["last"] = start

    started = conn.execute("select clock_timestamp()").fetchone()[0]

    def run():
        late_commit(conn, gen, sync, CLOCK, k, hold=hold, interval=interval, holds=holds, phase=phase)
        timing["loop_syncs"] = timing["syncs"]
        timing["loop_span"] = timing["last"] - timing["first"] if timing["first"] else 0.0
        sync(conn)

    cost_ = measure(conn, run)
    gaps = [g for (g,) in conn.execute(
        "select extract(epoch from pg_xact_commit_timestamp(xmin) - updated_at)::float8"
        " from src.items where updated_at >= %s", [started]).fetchall() if g > 0.005]
    # mean time from one sync's start to the next, over the syncs made while the writers ran
    period = timing["loop_span"] / (timing["loop_syncs"] - 1) if timing["loop_syncs"] > 1 else None
    return {"changes": k, **compare(conn), "syncs": timing["syncs"], "sync_seconds": timing["sync_seconds"],
            "sync_period": period, "phase": phase, "tgt_rows_written": cost_["tgt_rows_written"],
            "src_rows_read": cost_["src_rows_read"], "row_gaps": [round(g, 5) for g in sorted(gaps)]}


def miss_model(out, n=2000, k=400, holds=(0.02, 0.05, 0.1, 0.2, 0.4), intervals=(0.1, 0.25, 0.5, 1.0),
               lookbacks=(0, 0.5), reps=5):
    """Out-of-sample test of the miss-rate model: P(miss) = clamp((gap - lookback) / sync period, 0, 1).

    Timestamp detection with clock_timestamp(). `lookbacks` are multiples of the hold. The grid is chosen
    so that most cells fall strictly between 0% and 100%, where the model can be wrong. Each run starts
    its sync loop at a seeded random phase in [0, interval).
    """
    rng = random.Random(SEED)
    with connect() as conn:
        for hold, interval, m, rep in product(holds, intervals, lookbacks, range(reps)):
            lookback = m * hold
            sync_fn = partial(timestamp_sync, lookback=f"{lookback} seconds")
            r = _held_run(conn, "ts_clock", sync_fn, n, k, hold, interval, rng.uniform(0, interval))
            out({"hold": hold, "interval": interval, "lookback": lookback, "rep": rep, **r})
        reset(conn)


def pareto_holds(seed, count, xm=0.05, alpha=1.2, cap=10.0):
    """Heavy-tailed hold times: Pareto with minimum xm and tail index alpha, capped so a run ends."""
    r = random.Random(seed)
    return [min(cap, xm * (1 - r.random()) ** (-1 / alpha)) for _ in range(count)]


def unbounded(out, n=2000, k=400, interval=0.25, lookbacks=(0, 0.5, 1, 2, 4), reps=5,
              xm=0.05, alpha=1.2, cap=10.0, idle=(10.0, 2.0), idle_reps=3, max_xmin=False):
    """H1's last clause and RQ3's stretch goal: no fixed lookback is safe when transaction length is
    unbounded, and a snapshot-xmin watermark turns those misses into re-reads.

    Hold times are heavy-tailed (pareto_holds). Within a repetition every strategy sees the same holds.
    `idle` is (hold, lookback): one transaction held open for `hold` s among short ones, the
    idle-in-transaction case, run with that lookback and with the xmin watermark.
    `max_xmin=True` runs only the max-xmin cursor control (strategies.max_xmin_sync) on the same seeds.
    """
    txs = k // 5
    strategies = [(f"lookback {lb}s", "ts_clock", partial(timestamp_sync, lookback=f"{lb} seconds"))
                  for lb in lookbacks] + [("xmin watermark", "xmin", xmin_sync)]
    idle_strategies = [(f"lookback {idle[1]}s", "ts_clock", partial(timestamp_sync, lookback=f"{idle[1]} seconds")),
                       ("xmin watermark", "xmin", xmin_sync)]
    if max_xmin:
        strategies = idle_strategies = [("max-xmin cursor", "max_xmin", max_xmin_sync)]
    rng = random.Random(SEED + 1)
    with connect() as conn:
        for rep in range(reps):
            holds = pareto_holds(SEED + rep, txs, xm, alpha, cap)
            for name, strategy, fn in strategies:
                r = _held_run(conn, strategy, fn, n, k, xm, interval, rng.uniform(0, interval), holds)
                out({"case": "pareto", "strategy": name, "rep": rep, "holds": [round(h, 4) for h in holds], **r})
        idle_hold, idle_lb = idle
        holds = [idle_hold] + [xm] * (txs - 1)
        for rep in range(idle_reps):
            for name, strategy, fn in idle_strategies:
                r = _held_run(conn, strategy, fn, n, k, xm, interval, rng.uniform(0, interval), holds)
                out({"case": "idle", "strategy": name, "rep": rep, "holds": holds, **r})
        reset(conn)


def cost(out, sizes=(10_000, 100_000, 1_000_000), churns=(0.001, 0.01, 0.1, 0.3, 0.6, 1.0), reps=3,
         strategies=("full_reload", "hash_naive", "hash_sentinel", "hash_injective", "ts_clock",
                     "cdc_default_aware", "cdc_full_aware")):
    """RQ2 / H3, hash encoding cost (H2) and WAL volume by replica identity (H4).

    Per table size and strategy: update churn x size distinct rows, then measure the workload and the sync.
    """
    with connect() as conn:
        for n, strategy in product(sizes, strategies):
            gen, sync, stamp = prepare(conn, strategy, n)
            for churn, rep in product(churns, range(reps)):
                changes = gen.updates(int(churn * n))

                def workload():
                    apply(conn, changes, stamp)
                    conn.commit()

                out({"rows": n, "strategy": strategy, "churn": churn, "rep": rep, "changes": len(changes),
                     "workload": measure(conn, workload), "sync": measure(conn, lambda: sync(conn))})
            out({"rows": n, "strategy": strategy, "check": compare(conn)})
        reset(conn)


EXPERIMENTS = {"matrix": matrix, "late_commit": late_commit_sweep, "cost": cost,
               "miss_model": miss_model, "unbounded": unbounded,
               "matrix_xmin": partial(matrix, strategies=("xmin",)),
               "unbounded_max_xmin": partial(unbounded, max_xmin=True)}

# Small grids for a smoke run of the harness. Not for the write-up.
QUICK = {
    "matrix": {"n": 300, "k": 40},
    "late_commit": {"n": 300, "k": 40, "thinks": (0.2,), "holds": (0.1,), "intervals": (0.02,),
                    "lookbacks": (0, 2), "idle": (), "reps": 1},
    "cost": {"sizes": (500, 2000), "churns": (0.01, 0.5), "reps": 1},
    "miss_model": {"n": 300, "k": 40, "holds": (0.05,), "intervals": (0.1,), "lookbacks": (0,), "reps": 1},
    "matrix_xmin": {"n": 300, "k": 40},
    "unbounded": {"n": 300, "k": 40, "lookbacks": (0,), "reps": 1, "cap": 1.0, "idle": (1.0, 0.5), "idle_reps": 1},
}


def run(name, quick=False, root="results/raw"):
    """Run one experiment into a new directory and return its path."""
    fn, kw = EXPERIMENTS[name], QUICK[name] if quick else {}
    path = os.path.join(root, f"{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}_{name}{'_quick' if quick else ''}")
    os.makedirs(path)  # an existing directory is an error: raw results are never overwritten
    params = {p.name: p.default for p in inspect.signature(fn).parameters.values() if p.name != "out"} | kw
    with connect() as conn:
        server = conn.execute("select version()").fetchone()[0]
        settings = dict(conn.execute(
            "select name, setting from pg_settings where name in ('wal_level', 'track_commit_timestamp',"
            " 'shared_buffers', 'work_mem', 'max_wal_size', 'synchronous_commit', 'fsync', 'autovacuum',"
            " 'max_parallel_workers_per_gather', 'default_toast_compression')").fetchall())
    config = {"experiment": name, "quick": quick, "seed": SEED, "params": params, "postgres": server,
              "settings": settings, "python": platform.python_version(), "psycopg": psycopg.__version__,
              "libpq": psycopg.pq.version(), "platform": platform.platform()}
    with open(os.path.join(path, "config.json"), "w") as f:
        json.dump(config, f, indent=2)
    with open(os.path.join(path, "results.jsonl"), "w") as f:
        def out(row):
            f.write(json.dumps(row) + "\n")
            f.flush()
            print(row, flush=True)
        fn(out, **kw)
    return path


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("experiments", nargs="*", help=f"any of: {', '.join(EXPERIMENTS)} (default: all)")
    parser.add_argument("--quick", action="store_true", help="small grids, to smoke-test the harness")
    args = parser.parse_args()
    for name in args.experiments or EXPERIMENTS:
        print("results in", run(name, args.quick))
