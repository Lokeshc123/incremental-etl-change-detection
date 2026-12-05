# When incremental change detection misses changes: a characterization on PostgreSQL

## Abstract

Incremental ETL pipelines copy only the rows that changed since their last run. This report is a systematic, reproducible characterization of four change-detection strategies on PostgreSQL 17.11: full reload, row hashing, timestamp detection and log-based change data capture (CDC). Seeded synthetic workloads targeted known failure mechanisms. Timestamp detection missed changes under late commits, identical stamps, clock skew and out-of-order stamps. A lookback window of twice the stamp-to-commit gap missed 0 of 14,400 changes (95% upper bound 0.021%), but no fixed window covered a transaction held open longer than the window. Two common hash encodings missed NULL and delimiter shifts; an injective encoding missed none. CDC missed no committed change, but a naive applier wrote NULL over unchanged large values. At one million rows on our test machine, hashing and timestamp detection lost their cost advantage over a full reload between 10% and 30% churn.

## 1. Introduction

Most analytical systems keep a copy of operational data and refresh it on a schedule. Copying everything on every run is simple and always correct, but it gets expensive as tables grow, so pipelines usually copy only what's changed. Which raises the obvious question: how does the pipeline know what changed, and what happens when it gets that wrong?

There are a handful of standard answers. You can compare a fingerprint (hash) of every row with the one you stored last time. You can trust a "last updated" timestamp and take every row stamped after the newest one you've already seen. Or you can read the database's own change log. Each of these has known weak spots, and the troubling part is how they fail. When a change gets missed, nothing raises an error. The copy is simply wrong, and it stays wrong until someone notices.

This report is a measurement study. We're not trying to propose a new technique. The goal is to systematically characterize existing ones, on one database, under conditions picked to provoke their known failure modes. We asked three questions:

1. Under which source conditions (long-running concurrent transactions, identical timestamps, clock skew, soft deletes, NULL-valued and delimiter-bearing columns, large TOASTed columns) do timestamp detection, row hashing and log-based CDC silently miss or misapply changes, and how often? (RQ1)
2. How does each strategy's cost scale with table size and churn, and where does incremental loading stop beating a full reload? (RQ2)
3. For timestamp detection, how large a lookback window eliminates missed changes, and what does it cost? (RQ3)

We started from four hypotheses. H1 says a timestamp-based pipeline misses a change whenever its watermark passes the row's stamp before the row commits, that `now()` makes this worse than `clock_timestamp()`, and that a lookback window only works up to the longest transaction. H2 says hash encodings that aren't injective produce false "no change" results. H3 says hashing costs scale with table size, not churn, so above some churn a full reload is no more expensive. H4 says log-based CDC misses nothing, but under `REPLICA IDENTITY DEFAULT` an applier that treats every event as a complete row writes wrong values for untouched large columns; `REPLICA IDENTITY FULL` removes this failure at a measurable cost in WAL. The full wording is in `README.md`.

## 2. Background and related work

Keeping a warehouse in step with its sources has been studied for a long time. Labio and Garcia-Molina (1996) treated change extraction as a snapshot differential problem: compare two snapshots of a source and work out what was inserted, updated and deleted. Row hashing is a practical descendant of that idea, with a stored hash standing in for the previous snapshot. Vassiliadis (2009) surveys ETL technology more broadly and puts change extraction among its core tasks. Jörg and Deßloch (2008) look at generating ETL processes for incremental loading and the change-capture techniques those processes depend on, and practitioner texts like Kimball and Caserta (2004) describe the same family of options: audit columns, full comparisons and reading the database log. The fact that timestamp-based extraction can't see rows that have been deleted outright is documented in this literature. We measure it for completeness and don't present it as a finding.

Hash comparison crops up everywhere in current tooling. The `generate_surrogate_key` macro in dbt-utils joins column values with a `-` separator after replacing NULLs with a fixed placeholder string, then hashes the result (dbt Labs, n.d.). Our "sentinel" encoding follows the same recipe. Data Vault 2.0 uses hash diffs over concatenated attributes to decide whether a record has changed (Linstedt & Olschimke, 2015). Any encoding that joins values with a separator is ambiguous when the separator shows up inside a value, and one that drops NULLs is ambiguous when a value can move between columns. We look at how much that actually matters for change detection.

On the CDC side, for PostgreSQL the logical replication protocol marks a TOASTed column whose value didn't change with an "unchanged" flag and doesn't bother sending the value (PostgreSQL Global Development Group, 2024b). Debezium documents what this means for users: unchanged TOAST values don't show up in change events unless they're part of the replica identity, they get replaced by a placeholder, and `REPLICA IDENTITY FULL` is the fix (Debezium, n.d.; Debezium, 2019). Our measurements add one more detail at the protocol level. Under `FULL`, `pgoutput` still flags the column as unchanged in the new-row image; the value shows up in the old-row image instead, so a consumer has to grab it from there.

The late-commit thing falls straight out of documented PostgreSQL behaviour. `now()` returns the start time of the current transaction and `clock_timestamp()` gives you the actual wall-clock time of the call (PostgreSQL Global Development Group, 2024a), but a row only becomes visible to other sessions when its transaction commits. A pipeline that bumps its watermark to the newest stamp it's seen can move past the stamp of a row that isn't visible yet. What we add is a measurement of how often this actually happens and how big a lookback window has to be.

Andreakis and Papapanagiotou (2020) describe DBLog, which interleaves rows selected from a table with events from the transaction log so you can take a full copy without pausing the log. That's the initial-load problem. We sidestep it by starting capture while no writer is active, so DBLog is related work here, not part of the experiments.

## 3. Method

### 3.1 Setup and data

All experiments run against one PostgreSQL 17.11 instance with `wal_level=logical` and `track_commit_timestamp=on`. The source table `src.items` and the target table `tgt.items` live in the same database. Each row has a bigint key, two short nullable text columns `a` and `b`, an integer, one text column of about 3 kB that PostgreSQL stores out of line (TOAST), a soft-delete flag and an `updated_at` timestamp. All data comes from a seeded generator, so the same seed (20260101 by default) always produces the same rows and the same sequence of changes. About 10% of the short text values are NULL and about 10% contain `-` or `|`, the separators used by the two non-injective hash encodings.

### 3.2 Strategies

| Strategy | Variants | How it finds changes |
| --- | --- | --- |
| Full reload | none | Truncates the target and copies the source. The baseline and our correctness reference. |
| Row hashing | naive `concat_ws`; sentinel and delimiter; injective `row(...)::text` | Hashes the data columns of every source row, rewrites rows whose stored hash is different. |
| Timestamp | source stamps with `now()` or `clock_timestamp()`; with or without a lookback window | Takes rows with `updated_at > watermark - lookback`, watermark being the newest stamp seen so far. |
| Log-based CDC | `REPLICA IDENTITY DEFAULT` or `FULL`; naive or TOAST-aware applier | Reads `pgoutput` messages from a logical replication slot, applies them in commit order. |

The hash covers every data column except `updated_at`. If we included the timestamp, every update would look like a change, which would hide exactly the collisions H2 is about. The naive CDC applier treats each event as a complete row and writes NULL wherever the event carries no value. The TOAST-aware applier leaves those columns as they are.

### 3.3 Measuring correctness

After each run's final sync, a single SQL statement compares the target with the source at one snapshot. A source row missing from the target, a target row missing from the source, and a row whose columns differ each count once. We split errors into two buckets. A differing row is *misapplied* when it carries the current source version's `updated_at` and was written after that version committed. That means the strategy saw the change and wrote the wrong thing. Otherwise it's *missed*. Commit times come from `pg_xact_commit_timestamp`.

### 3.4 Experiments and conditions

| Experiment | Workload | Grid |
| --- | --- | --- |
| `matrix` | 2,000 rows; 200 changes per step | 11 conditions × 11 strategy variants |
| `late_commit` | 2,000 rows; 200 updates in 40 transactions of 5, spread over 4 writers that keep each transaction open after writing; a separate session commits a one-row update every 10 ms throughout | stamp (`now()`, `clock_timestamp()`) × time in the transaction before the write (0, 0.5 s) × time held open after the write (0.05, 0.2, 1 s) × sync interval (0.05, 0.5 s) × lookback (0, 0.5, 1 and 2 times the nominal gap), 3 repeats, plus one setting with a 5 s hold and a 2 s lookback |
| `cost` | updates of distinct rows that leave the wide column untouched | 10,000, 100,000 and 1,000,000 rows × churn of 0.1%, 1%, 10%, 30%, 60% and 100% × 7 strategy variants, 3 repeats |

The `matrix` conditions are: a baseline mix of inserts, updates and soft deletes; hard deletes; soft deletes; updates that leave the wide column untouched; two commits carrying an identical stamp with a sync between them; a writer whose clock runs 5 s ahead or 5 s behind; stamps written in a different order from the one in which they were assigned; a value moving between `a` and `b` when one of them is NULL; a value containing a separator moving across the `a`/`b` boundary; and concurrent transactions held open after stamping while short transactions keep committing. Clock skew and reordering are simulated by offsetting the stamp expression. Definitions and grids are in `etl/run.py`, and every run stores its parameters next to its results.

### 3.5 Environment

The reported runs used Docker Compose with pinned images on a single Azure `Standard_D4s_v5` virtual machine (4 vCPUs on an Intel Xeon Platinum 8370C, 16 GB RAM, Ubuntu 24.04, Docker 29.1.3) with a 64 GiB Premium SSD at the P30 performance tier. These hardware details were recorded manually (`results/ENVIRONMENT.md`); each run's `config.json` captures only the software versions, server settings and kernel. The client side used Python 3.11.9 and psycopg 3.3.6. The raw results are in `results/raw/20261002T170614Z_matrix`, `results/raw/20261002T195551Z_late_commit` and `results/raw/20261002T203510Z_cost`, and `python -m etl.report` regenerates every table and figure in this report from them.

### 3.6 Repetitions and uncertainty

The `matrix` experiment ran once per cell (121 cells). It is sequential and seeded, so its counts are fixed by the seed rather than sampled; repeating it gives the same numbers. The `late_commit` experiment ran 3 times per setting (97 settings, 291 runs) and the `cost` experiment 3 times per configuration (126 configurations, 378 timed syncs). No timed configuration has fewer than 3 runs.

Each median runtime or cost is shown with the range of its runs (min to max). Three runs are too few for a meaningful confidence interval: a range of 3 runs contains the true median only about 75% of the time, so we report it as the observed spread and do not call it a confidence interval. Miss and misapply rates carry 95% Wilson score intervals. When no failure was observed, the 95% upper bound is the rule of three, 3/n.

Here n counts change operations: the changes a condition applied to the source (the `changes` field of each result). The comparison counts rows left wrong at the end, and a row changed twice counts once, so the number of rows that could have been wrong is at most n. Two caveats follow. First, the bounds treat changes as independent trials, which they are not: in `late_commit` changes commit in transactions of 5 and share one watermark, so the per-change intervals are too narrow, and Table 2b also gives the per-run view. Second, in `matrix` the outcome of a cell is decided by its mechanism, so an interval there says how precisely the rate is pinned down by n, not how much it would vary between runs.

## 4. Results

### 4.1 Which conditions break which strategy (RQ1, H2, H4)

Table 1 shows how many rows were left wrong after the final sync for every combination of condition and strategy.

**Table 1.** Rows left wrong after the final sync.

<!-- generated:matrix -->
| Condition | Changes (n) | Full reload | Hash, naive | Hash, sentinel | Hash, injective | Timestamp, `now()` | Timestamp, `clock_timestamp()` | Timestamp, 10 s lookback | CDC, default + naive | CDC, other three |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `baseline` | 600 | ok | ok | ok | ok | ok | ok | ok | 437 misapplied | ok |
| `hard_delete` | 200 | ok | ok | ok | ok | 200 missed | 200 missed | 200 missed | ok | ok |
| `soft_delete` | 200 | ok | ok | ok | ok | ok | ok | ok | 200 misapplied | ok |
| `unchanged_toast` | 200 | ok | ok | ok | ok | ok | ok | ok | 193 misapplied | ok |
| `same_timestamp` | 400 | ok | ok | ok | ok | 200 missed | 200 missed | ok | 378 misapplied | ok |
| `clock_skew_ahead` | 400 | ok | ok | ok | ok | 200 missed | 200 missed | ok | 378 misapplied | ok |
| `clock_skew_behind` | 400 | ok | ok | ok | ok | 200 missed | 200 missed | ok | 378 misapplied | ok |
| `out_of_order` | 600 | ok | ok | ok | ok | 377 missed | 377 missed | ok | 540 misapplied | ok |
| `null_shift` | 200 | ok | 200 missed | ok | ok | ok | ok | ok | 200 misapplied | ok |
| `delim_shift` | 156 | ok | 80 missed | 76 missed | ok | ok | ok | ok | 156 misapplied | ok |
| `long_tx` | 200 | ok | ok | ok | ok | 200 missed | 200 missed | ok | 201 misapplied | ok |

One run per cell. An "ok" cell with n changes has a 95% upper bound of 3/n on the per-change failure rate: 1.9% for n = 156, 1.5% for n = 200, 0.75% for n = 400, 0.5% for n = 600.
<!-- /generated -->

"CDC, other three" covers the default replica identity with the TOAST-aware applier and the full replica identity with either applier. In `long_tx` the CDC count includes the row updated by the background session. Table 1b gives each failing cell as a rate, and Table 1c pools the conditions where a strategy left nothing wrong.

**Table 1b.** Failure rates for the cells of Table 1 that are not "ok", with 95% Wilson score intervals.

<!-- generated:matrix_rates -->
| Condition | Strategy | Kind | Wrong rows of n changes | Rate | 95% Wilson interval |
| --- | --- | --- | --- | --- | --- |
| `baseline` | CDC, default + naive | misapplied | 437 of 600 | 72.8% | 69.1%–76.2% |
| `hard_delete` | Timestamp, `now()` | missed | 200 of 200 | 100% | 98.1%–100% |
| `hard_delete` | Timestamp, `clock_timestamp()` | missed | 200 of 200 | 100% | 98.1%–100% |
| `hard_delete` | Timestamp, 10 s lookback | missed | 200 of 200 | 100% | 98.1%–100% |
| `soft_delete` | CDC, default + naive | misapplied | 200 of 200 | 100% | 98.1%–100% |
| `unchanged_toast` | CDC, default + naive | misapplied | 193 of 200 | 96.5% | 93.0%–98.3% |
| `same_timestamp` | Timestamp, `now()` | missed | 200 of 400 | 50.0% | 45.1%–54.9% |
| `same_timestamp` | Timestamp, `clock_timestamp()` | missed | 200 of 400 | 50.0% | 45.1%–54.9% |
| `same_timestamp` | CDC, default + naive | misapplied | 378 of 400 | 94.5% | 91.8%–96.3% |
| `clock_skew_ahead` | Timestamp, `now()` | missed | 200 of 400 | 50.0% | 45.1%–54.9% |
| `clock_skew_ahead` | Timestamp, `clock_timestamp()` | missed | 200 of 400 | 50.0% | 45.1%–54.9% |
| `clock_skew_ahead` | CDC, default + naive | misapplied | 378 of 400 | 94.5% | 91.8%–96.3% |
| `clock_skew_behind` | Timestamp, `now()` | missed | 200 of 400 | 50.0% | 45.1%–54.9% |
| `clock_skew_behind` | Timestamp, `clock_timestamp()` | missed | 200 of 400 | 50.0% | 45.1%–54.9% |
| `clock_skew_behind` | CDC, default + naive | misapplied | 378 of 400 | 94.5% | 91.8%–96.3% |
| `out_of_order` | Timestamp, `now()` | missed | 377 of 600 | 62.8% | 58.9%–66.6% |
| `out_of_order` | Timestamp, `clock_timestamp()` | missed | 377 of 600 | 62.8% | 58.9%–66.6% |
| `out_of_order` | CDC, default + naive | misapplied | 540 of 600 | 90.0% | 87.3%–92.2% |
| `null_shift` | Hash, naive | missed | 200 of 200 | 100% | 98.1%–100% |
| `null_shift` | CDC, default + naive | misapplied | 200 of 200 | 100% | 98.1%–100% |
| `delim_shift` | Hash, naive | missed | 80 of 156 | 51.3% | 43.5%–59.0% |
| `delim_shift` | Hash, sentinel | missed | 76 of 156 | 48.7% | 41.0%–56.5% |
| `delim_shift` | CDC, default + naive | misapplied | 156 of 156 | 100% | 97.6%–100% |
| `long_tx` | Timestamp, `now()` | missed | 200 of 200 | 100% | 98.1%–100% |
| `long_tx` | Timestamp, `clock_timestamp()` | missed | 200 of 200 | 100% | 98.1%–100% |
| `long_tx` | CDC, default + naive | misapplied | 201 rows; n = 200 |  | no interval: the count includes the row the background session updates |
<!-- /generated -->

**Table 1c.** Strategies that left no row wrong, pooled over the conditions where that held, with the rule-of-three 95% upper bound (3/n).

<!-- generated:matrix_zero -->
| Strategy | Conditions with 0 missed | n | 95% bound on miss rate | Conditions with 0 wrong | n | 95% bound on miss + misapply rate |
| --- | --- | --- | --- | --- | --- | --- |
| `full_reload` | 11 | 3,556 | 0.084% | 11 | 3,556 | 0.084% |
| `hash_naive` | 9 | 3,200 | 0.094% | 9 | 3,200 | 0.094% |
| `hash_sentinel` | 10 | 3,400 | 0.088% | 10 | 3,400 | 0.088% |
| `hash_injective` | 11 | 3,556 | 0.084% | 11 | 3,556 | 0.084% |
| `ts_now` | 5 | 1,356 | 0.22% | 5 | 1,356 | 0.22% |
| `ts_clock` | 5 | 1,356 | 0.22% | 5 | 1,356 | 0.22% |
| `ts_clock_lookback10s` | 10 | 3,356 | 0.089% | 10 | 3,356 | 0.089% |
| `cdc_default_naive` | 11 | 3,556 | 0.084% | 1 | 200 | 1.5% |
| `cdc_default_aware` | 11 | 3,556 | 0.084% | 11 | 3,556 | 0.084% |
| `cdc_full_naive` | 11 | 3,556 | 0.084% | 11 | 3,556 | 0.084% |
| `cdc_full_aware` | 11 | 3,556 | 0.084% | 11 | 3,556 | 0.084% |
<!-- /generated -->

The hash results line up with H2. The naive `concat_ws` encoding missed all 200 NULL shifts. Because it skips NULLs, `('x', NULL)` and `(NULL, 'x')` produce the same string. It also missed the 80 delimiter shifts whose value contained its own separator `|`. The sentinel encoding handled NULLs fine but missed the 76 delimiter shifts that happened to contain `-`. The split between 80 and 76 is just the generator using both characters about equally often. The injective encoding never got fooled: no wrong row in 3,556 changes across all 11 conditions, a 95% upper bound of 0.084% per change (Table 1c).

Timestamp detection without a lookback missed every change whose stamp wasn't later than the watermark by the time the change became visible. In practice: the second of two commits sharing the same stamp (200 of 400 changes), everything from the writer whose clock was behind, everything from the correct writer after one whose clock ran ahead (200 of 400 in both), the later batches of out-of-order stamps (377 rows out of 600 changes; rows hit more than once count once), and every single change in a held-open transaction (200 of 200). Neither stamp expression made a difference here. A 10 s lookback removed all these misses, which you'd expect since no gap in this experiment went past 5 s. Hard deletes were missed with or without the lookback, as prior work leads one to expect.

No CDC variant ever missed a committed insert, update or delete under any condition: 0 missed in 3,556 changes per variant, a 95% upper bound of 0.084% per change. Its only failure was the naive applier with `REPLICA IDENTITY DEFAULT`, which wrote NULL into the wide column of every row whose last change was an update or a soft delete. Under `FULL` the same naive applier got things right, but only because our decoder fills an unchanged column from the old-row image. The new-row image still flags it as unchanged, so a consumer that reads only the new-row image would write wrong values under `FULL` too. That case was not measured separately. Full reload was correct under every condition, no surprise.

### 4.2 Late commits and the size of the lookback window (H1, RQ3)

![Rows missed against lookback, for three hold times](figures/late_commit_lookback.png)

*Figure 1. Timestamp detection with `clock_timestamp()`, no time spent in the transaction before the write, and a sync every 0.05 s. Each point is the mean of 3 runs and the whiskers show their range; Table 2 has the full grid.*

**Table 2.** Rows missed out of 200 (range over 3 runs; n = 3 runs of 200 changes per cell). The nominal gap is the time a transaction stays open after writing, plus the time spent before the write when the stamp is `now()`.

<!-- generated:late_commit -->
| Stamp | Before write (s) | Hold (s) | Sync interval (s) | Nominal gap (s) | No lookback | 0.5 × gap | 1 × gap | 2 × gap |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `clock_timestamp()` | 0 | 0.05 | 0.05 | 0.05 | 170–188 | 80–111 | 0 | 0 |
| `clock_timestamp()` | 0 | 0.05 | 0.5 | 0.05 | 15–20 | 5–13 | 0 | 0 |
| `clock_timestamp()` | 0 | 0.2 | 0.05 | 0.2 | 200 | 190–195 | 0 | 0 |
| `clock_timestamp()` | 0 | 0.2 | 0.5 | 0.2 | 80 | 30 | 0 | 0 |
| `clock_timestamp()` | 0 | 1 | 0.05 | 1 | 200 | 200 | 0 | 0 |
| `clock_timestamp()` | 0 | 1 | 0.5 | 1 | 200 | 200 | 0 | 0 |
| `clock_timestamp()` | 0.5 | 0.05 | 0.05 | 0.05 | 155–175 | 55–74 | 0 | 0 |
| `clock_timestamp()` | 0.5 | 0.05 | 0.5 | 0.05 | 15 | 10 | 0 | 0 |
| `clock_timestamp()` | 0.5 | 0.2 | 0.05 | 0.2 | 200 | 200 | 0 | 0 |
| `clock_timestamp()` | 0.5 | 0.2 | 0.5 | 0.2 | 70–75 | 35–40 | 0 | 0 |
| `clock_timestamp()` | 0.5 | 1 | 0.05 | 1 | 200 | 200 | 0 | 0 |
| `clock_timestamp()` | 0.5 | 1 | 0.5 | 1 | 200 | 200 | 0 | 0 |
| `now()` | 0 | 0.05 | 0.05 | 0.05 | 155–175 | 70–90 | 0 | 0 |
| `now()` | 0 | 0.05 | 0.5 | 0.05 | 15–20 | 10 | 0 | 0 |
| `now()` | 0 | 0.2 | 0.05 | 0.2 | 200 | 190–195 | 0 | 0 |
| `now()` | 0 | 0.2 | 0.5 | 0.2 | 80 | 25–30 | 0 | 0 |
| `now()` | 0 | 1 | 0.05 | 1 | 200 | 200 | 0–5 | 0 |
| `now()` | 0 | 1 | 0.5 | 1 | 200 | 200 | 0 | 0 |
| `now()` | 0.5 | 0.05 | 0.05 | 0.55 | 200 | 200 | 0 | 0 |
| `now()` | 0.5 | 0.05 | 0.5 | 0.55 | 200 | 110 | 0 | 0 |
| `now()` | 0.5 | 0.2 | 0.05 | 0.7 | 200 | 200 | 0 | 0 |
| `now()` | 0.5 | 0.2 | 0.5 | 0.7 | 200 | 135–140 | 0 | 0 |
| `now()` | 0.5 | 1 | 0.05 | 1.5 | 200 | 200 | 0–5 | 0 |
| `now()` | 0.5 | 1 | 0.5 | 1.5 | 200 | 200 | 0 | 0 |
<!-- /generated -->

**Table 2b.** Table 2 pooled over its 24 settings, per lookback column.

<!-- generated:late_commit_rates -->
| Lookback | Changes missed of n | Rate | 95% interval (Wilson; rule of three at 0) | Runs with any miss [same] |
| --- | --- | --- | --- | --- |
| No lookback | 11,375 of 14,400 | 79.0% | 78.3%–79.7% | 72 of 72 [94.9%–100%] |
| 0.5 × gap | 9,611 of 14,400 | 66.7% | 66.0%–67.5% | 72 of 72 [94.9%–100%] |
| 1 × gap | 10 of 14,400 | 0.069% | 0.038%–0.13% | 2 of 72 [0.77%–9.6%] |
| 2 × gap | 0 of 14,400 | 0% | ≤ 0.021% | 0 of 72 [≤ 4.2%] |
| Held 5 s, lookback 2 s | 600 of 600 | 100% | 99.4%–100% | 3 of 3 [43.9%–100%] |
<!-- /generated -->

The workload did what it was supposed to: in every setting the largest gap we saw between commit time and stamp was within 0.01 s of what we asked for. With that confirmed, H1's pattern shows up clearly. Without a lookback, losses climb with the gap. Syncing every 0.5 s, `clock_timestamp()` lost 15–20 changes at a 0.05 s gap, 80 at 0.2 s, and all 200 at 1 s. Losses also climb with how often the pipeline runs. At a 0.05 s gap, syncing every 0.05 s lost 170–188 changes instead of 15–20 at the slower sync. The reason is simple: more syncs give the watermark more chances to move past a transaction that hasn't committed yet.

The two stamp expressions start to differ once a transaction does some work before its write. With 0.5 s spent in the transaction first, `now()` lost all 200 changes in every setting without a lookback. Its stamp is the transaction start time, so the whole transaction gets added to the gap. `clock_timestamp()` lost somewhere between 15 and 200 in those same settings. When there's no time before the write, the two behave identically, which makes sense when their gaps are equal.

For RQ3: half the gap wasn't enough: losses ranged from 5 to 200. A window equal to the gap dropped losses to zero in 22 of 24 settings. In the two holdouts, both using `now()` with a 1 s hold and syncing every 0.05 s, up to 5 changes still slipped through in some runs. Pooled over the grid (Table 2b), a one-gap window missed 10 of 14,400 changes (0.069%, 95% interval 0.038% to 0.13%), in 2 of 72 runs. A nominal gap can be slightly shorter than the real one: the largest observed commit-minus-stamp reached 1.01 s for a nominal 1 s gap. Twice the gap lost nothing in any setting or run: 0 of 14,400 changes, a 95% upper bound of 0.021% per change, or 0 of 72 runs, an upper bound of 4.2% per run. The idle-transaction test confirms the last part of H1: with transactions held open for 5 s and a 2 s window, all 200 changes were missed in each of the 3 runs. A window only protects against transactions shorter than itself.

**Table 3.** Rows written to the target over a whole run, mean of 3 repeats (`clock_timestamp()`, no time before the write). Each run makes 200 changes in held-open transactions, plus the background session's updates to a single row.

<!-- generated:late_commit_rows -->
| Hold (s) | Sync interval (s) | No lookback | 1 × gap | 2 × gap |
| --- | --- | --- | --- | --- |
| 0.05 | 0.05 | 33 | 2,355 | 4,298 |
| 0.05 | 0.5 | 184 | 2,061 | 4,000 |
| 0.2 | 0.05 | 42 | 4,257 | 6,888 |
| 0.2 | 0.5 | 125 | 4,163 | 4,223 |
| 1 | 0.05 | 206 | 14,404 | 29,760 |
| 1 | 0.5 | 22 | 6,214 | 10,231 |
<!-- /generated -->

The window isn't free. Every sync re-reads and rewrites the rows stamped inside it, so the extra work grows with the window size, the change rate, and how often you sync. At a 1 s gap with syncs every 0.05 s, a one-gap window wrote about 70 times as many rows as no window at all, and a two-gap window about 145 times. (The tiny counts in the "no lookback" column are because most changes never got copied in the first place.)

### 4.3 Cost against table size and churn (RQ2, H3, and the cost side of H2 and H4)

All 21 correctness checks at the end of the cost runs were clean, so the timings below compare strategies that all produced correct copies.

![Median seconds per sync against churn at one million rows](figures/cost_1m.png)

*Figure 2. One million rows, median of 3 runs, with both axes on a log scale. Whiskers show the range of the 3 runs (min to max). The exception is CDC at 0.1% churn: there the first sync after setup (34 and 37 s, see the end of this section) is drawn as a hollow marker, and the whisker covers the other two runs. Hashing is shown with the injective encoding; from 30% churn upwards the other two encodings are within 15% of it (Table 4).*

**Table 4.** Median seconds per sync at 1,000,000 rows [range of 3 runs, min to max]. The range is left out where all three runs round to the same value. Tables A1 and A2 in the appendix give the same for 10,000 and 100,000 rows.

<!-- generated:cost_1000000 -->
| Churn | Full reload | Hash, naive | Hash, sentinel | Hash, injective | Timestamp | CDC, default | CDC, full |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 0.1% | 74 [72–74] | 11 | 22 | 23 [23–25] | 0.11 [0.11–0.12] | 0.13 [0.08–34] | 0.26 [0.23–37] |
| 1% | 67 [67–70] | 12 [12–15] | 24 [23–24] | 26 [25–26] | 1.03 [0.95–1.42] | 0.41 [0.40–0.50] | 1.81 [1.80–4.40] |
| 10% | 71 [70–72] | 32 [31–34] | 45 [41–45] | 66 [40–67] | 25 [23–26] | 3.72 [3.43–3.82] | 31 [26–32] |
| 30% | 74 [74–75] | 115 [97–124] | 108 [99–117] | 122 [112–136] | 76 [75–82] | 11 [10–11] | 158 [146–169] |
| 60% | 75 [74–75] | 247 [231–255] | 241 [240–266] | 264 [253–279] | 198 [173–199] | 22 | 361 [331–392] |
| 100% | 76 [75–78] | 431 [377–456] | 435 [403–450] | 446 [420–466] | 431 [395–435] | 37 [36–41] | 632 [576–641] |
<!-- /generated -->

A full reload costs the same no matter the churn: 67–76 s at a million rows, 4.8–8.0 s at 100,000, and 0.45–0.48 s at 10,000. Hashing has a floor that depends on table size, because every row still has to be read and hashed even when almost nothing's changed. At 0.1% churn, growing from 100,000 to 1,000,000 rows multiplied its CPU time by 10 to 10.5 for each encoding (Table 6). Above that floor, hashing gets slower with churn since each changed row gets rewritten, and at a million rows it overtook the full reload somewhere between 10% and 30% churn (Table 5).

These crossover points are measured values for this VM, this disk, this table shape (one 3 kB out-of-line column per row) and these sizes. They are not general constants. Within the tested range they moved to lower churn as the table grew. At 10,000 rows the naive and sentinel hashes and full-identity CDC reached the full reload's time between 30% and 60% churn, and timestamp detection between 60% and 100% (the injective hash's earlier entry rests on a 0.01 s difference, discussed below). At 100,000 rows every strategy except default-identity CDC crossed between 30% and 60%, and at 1,000,000 rows between 10% and 30%. Default-identity CDC stayed below the full reload at all three sizes. With only three sizes and six churn levels, the true crossover can lie anywhere inside each interval.

H3 predicted that above the crossover a full reload would be "as cheap or cheaper." The real difference was bigger than that. At 100% churn, hashing took 431–446 s against 76 s for the full reload, 5.7 to 5.9 times as long. Upserting changed rows one at a time is way more expensive per row than bulk-loading into a freshly truncated table.

Timestamp detection and CDC both follow churn, not table size. Timestamp detection went from 0.11 s to 431 s over the churn range. At 30% churn it was level with the full reload: 76 s against 74 s, with overlapping ranges (75–82 s and 74–75 s over 3 runs each), so these runs cannot tell the two apart. At 60% it was clearly slower. CDC with the default replica identity stayed cheaper than a full reload at every churn level, taking 37 s at 100%. Some of that edge comes from how the TOAST-aware applier works: it never rewrites the untouched wide column, while hashing and timestamp detection rewrite whole rows. CDC with `REPLICA IDENTITY FULL` was the slowest strategy at high churn, at 632 s for 100%. Both CDC times come from a row-by-row Python applier, so they depend on the implementation; Section 4.4 gives CDC cost in units that do not.

**Table 5.** The churn interval in which each strategy's median first reaches the full reload's median. "Never" means it stayed cheaper up to 100% churn. "(Tied)" means that at the upper churn of the interval the ranges of the 3 runs overlap, so the runs do not show which is faster there.

<!-- generated:crossover -->
| Rows | Hash, naive | Hash, sentinel | Hash, injective | Timestamp | CDC, default | CDC, full |
| --- | --- | --- | --- | --- | --- | --- |
| 10,000 | 30%–60% | 30%–60% | 1%–10% | 60%–100% | never | 30%–60% |
| 100,000 | 30%–60% | 30%–60% | 30%–60% | 30%–60% (tied) | never | 30%–60% |
| 1,000,000 | 10%–30% | 10%–30% | 10%–30% | 10%–30% (tied) | never | 10%–30% |
<!-- /generated -->

At 10,000 rows every sync finishes in under 1.5 s and the differences are basically run-to-run noise. The 1%–10% entry for the injective hash at that size rests on 0.47 s vs. 0.46 s and shouldn't be taken as a real crossover.

**Table 6.** Server CPU seconds per sync at 0.1% churn, which is almost entirely the cost of hashing the table. Median [range of 3 runs, min to max].

<!-- generated:hash_cpu -->
| Rows | Hash, naive | Hash, sentinel | Hash, injective |
| --- | --- | --- | --- |
| 10,000 | 0.18 | 0.18 [0.17–0.18] | 0.41 [0.40–0.43] |
| 100,000 | 1.03 [1.03–1.04] | 2.05 [2.04–2.06] | 2.22 [2.19–2.22] |
| 1,000,000 | 10.48 [10.45–10.52] | 21.53 [21.40–21.66] | 22.59 [22.56–22.64] |
<!-- /generated -->

H2 also said the injective encoding comes at negligible cost. That holds against the sentinel encoding at the larger sizes: at a million rows the injective version used 22.59 CPU seconds against 21.53, about 5% more, and the ranges of the 3 runs do not overlap. At 100,000 rows the gap was about 8% (2.22 against 2.05). At 10,000 rows the injective encoding used 2.3 times the CPU of the sentinel one (0.41 against 0.18 s), although both took under half a second. It's not true against the naive encoding, which used 10.48 seconds at a million rows, less than half. But since the naive one is the encoding that drops NULLs, the comparison that matters is with the sentinel one. On wall-clock time the picture is noisier: at 10% churn the injective median was 66 s against 45 s for the sentinel encoding, but the injective runs ranged from 40 to 67 s, so that difference is not established.

**Table 7.** WAL written by the source's update workload per updated row (median over runs with churn of 10% or more). The source table was at `REPLICA IDENTITY FULL` only for the runs testing the full-identity CDC variant. Median [range of the runs, min to max]; n is the number of runs (3 sizes × 4 churn levels × 3 runs).

<!-- generated:wal -->
| Strategy running | Replica identity | n | WAL bytes per update |
| --- | --- | --- | --- |
| Full reload | `DEFAULT` | 36 | 488 [323–1,472] |
| Hash, naive | `DEFAULT` | 36 | 417 [323–1,425] |
| Hash, sentinel | `DEFAULT` | 36 | 535 [323–1,502] |
| Hash, injective | `DEFAULT` | 36 | 533 [323–1,448] |
| Timestamp | `DEFAULT` | 36 | 424 [323–1,478] |
| CDC, default | `DEFAULT` | 36 | 347 [327–768] |
| CDC, full | `FULL` | 36 | 3,680 [3,390–5,976] |
<!-- /generated -->

You can see H4's WAL cost plainly. Each update wrote a median of 3,680 bytes under `FULL` against medians of 347–535 under `DEFAULT`, roughly 7 to 10.6 times as much, and the ranges do not overlap (3,390 or more against 1,502 or less), because the whole old row, wide column and all, goes into the log.

One more thing worth mentioning. The first CDC sync after setup was slow at a million rows, taking 34–37 s instead of well under a second, because the replication slot had to read through the WAL from the initial snapshot copy. It only hits the first repeat at 0.1% churn and doesn't shift the medians in Table 4.

### 4.4 CDC cost in strategy-level units (H4)

The CDC applier in this study sends one statement per event from Python, while every other strategy is one set-based SQL statement. Its wall-clock time therefore measures this implementation as much as the strategy, and it should be read as an upper bound on what a set-based applier would need for the same events. We did not build or measure a set-based applier. Table 8 reports CDC cost in units that do not depend on the applier: rows applied, WAL produced by the source updates (the volume the replication slot has to decode), WAL written by the sync itself, and server and client CPU time. Decoding and applying both run in the same server process, so the raw data cannot split server CPU between them.

**Table 8.** CDC at 1,000,000 rows, median of 3 runs [range of 3 runs, min to max]. The range is left out where all three runs round to the same value.

<!-- generated:cdc_cost -->
| Variant | Churn | Rows applied | WAL from source updates (MB) | WAL written by the sync (MB) | Server CPU (s) | Client CPU (s) | Wall time (s), implementation-dependent |
| --- | --- | --- | --- | --- | --- | --- | --- |
| CDC, default | 0.1% | 1,000 | 12 [11–15] | 11 [10–21] | 0.07 [0.07–14] | 0.04 [0.03–0.05] | 0.13 [0.08–34] |
| CDC, default | 1% | 10,000 | 21 [11–53] | 20 [10–51] | 0.35 [0.33–0.36] | 0.29 [0.28–0.32] | 0.41 [0.40–0.50] |
| CDC, default | 10% | 100,000 | 35 [35–40] | 30 [28–37] | 2.89 [2.77–2.99] | 3.15 [3.07–3.17] | 3.72 [3.43–3.82] |
| CDC, default | 30% | 300,000 | 227 [124–231] | 203 [84–215] | 8.24 [7.38–8.32] | 8.97 [8.26–9.34] | 11 [10–11] |
| CDC, default | 60% | 600,000 | 367 [275–367] | 310 [297–457] | 17 [17–18] | 18 [17–18] | 22 |
| CDC, default | 100% | 1,000,000 | 560 [460–658] | 659 [544–668] | 29 [27–29] | 28 [28–30] | 37 [36–41] |
| CDC, full | 0.1% | 1,000 | 15 [13–18] | 21 [18–28] | 0.15 [0.15–15] | 0.05 [0.05–0.06] | 0.26 [0.23–37] |
| CDC, full | 1% | 10,000 | 58 [44–112] | 118 [104–166] | 1.41 [1.30–1.54] | 0.44 [0.43–0.46] | 1.81 [1.80–4.40] |
| CDC, full | 10% | 100,000 | 459 [457–571] | 1,245 [1,239–1,283] | 13 [12–14] | 4.54 [4.46–4.78] | 31 [26–32] |
| CDC, full | 30% | 300,000 | 1,474 [1,457–1,767] | 3,930 [3,755–4,218] | 48 [46–49] | 15 | 158 [146–169] |
| CDC, full | 60% | 600,000 | 3,561 [3,293–3,585] | 9,633 [8,898–10,568] | 99 [96–102] | 30 | 361 [331–392] |
| CDC, full | 100% | 1,000,000 | 5,311 [5,224–5,628] | 14,063 [13,890–16,260] | 172 [165–178] | 49 [47–51] | 632 [576–641] |
<!-- /generated -->

At 100% churn the default-identity variant applied 1,000,000 rows from 560 MB of source WAL, using 29 s of server CPU and 28 s of client CPU. The client CPU, spent decoding messages and building one statement per event in Python, was about as large as the server's, which is the overhead a set-based applier would avoid. Under `REPLICA IDENTITY FULL` the source updates produced 5,311 MB of WAL, about 9.5 times as much, because every update logs the whole old row. The sync then wrote 14,063 MB of WAL against 659 MB under `DEFAULT`. The reason is the applier, not the capture: under `FULL` the decoder fills the unchanged wide column from the old-row image, so the applier rewrites it, while under `DEFAULT` the TOAST-aware applier leaves it alone. Most of the gap between the two CDC variants in Table 4 therefore comes from what the applier writes.

### 4.5 A model of the exposure window (H1, RQ3), added December 2026

Sections 4.2 and 6 note that the late-commit counts depend on the sync interval and on surrounding traffic, so a reader can fairly ask whether a number like 79.0% says anything beyond this generator. This section replaces those counts with a mechanism that predicts them.

A sync reads the source at its snapshot time and moves the watermark to the newest committed stamp, which, with steady background commits, is close to the snapshot time itself. A row stamped at *t* that commits at *t + g* is therefore lost if and only if some sync takes its snapshot inside (*t + L*, *t + g*), where *L* is the lookback. With syncs every *T* seconds at a phase unrelated to the writers, the chance of that is

> P(miss) = clamp((g − L) / T, 0, 1).

Nothing in it is fitted: *g* is each row's measured commit-minus-stamp gap, *T* the measured time from one sync's start to the next, and *L* the setting. The model was written down after the October runs and tested on a new sweep built so that most settings fall strictly between 0% and 100%, where it can be wrong: holds of 0.02 to 0.4 s, sync intervals of 0.1 to 1 s, no lookback or half the hold, 5 runs per setting with the sync loop started at a seeded random phase (`miss_model`, 200 runs). It predicted all 40 settings, 33 of them strictly between 0% and 100%, with a mean absolute error of 1.7 percentage points (largest 6.3), correlation 0.999, and every prediction inside the measured range of its 5 runs (±2.5 points). It ran high by 1.7 points on average. A correction suggested by that bias, made after seeing it, subtracts half the heartbeat interval from the window, because the watermark is the newest *committed* stamp and trails the snapshot by that much on average; it brings the mean error to 0.9 points. On the 97 October settings, with the nominal gap in place of measured ones, the base model's mean error was 0.9 points (3.6 on the 22 settings strictly between 0% and 100%).

The model makes the October numbers derivable: 79.0% is what (gap / period) gives for that grid, and "twice the gap missed nothing" is the region where *L* ≥ *g*. It also gives the lookback needed for a target miss rate once the gap distribution is known, which leads to the next result. Full tables: [`docs/miss-model-results.md`](docs/miss-model-results.md). These runs used PostgreSQL 16.15 on a 2-vCPU sandbox, not the October VM; see that file's threats.

### 4.6 Unbounded transactions and a snapshot-xmin watermark (H1, RQ3 stretch), added December 2026

H1's last clause says no fixed window is safe when transaction length is unbounded. To test it, hold times were drawn per transaction from a Pareto distribution (minimum 0.05 s, tail index 1.2, capped at 10 s so that runs end; median 0.09 s, maximum observed 7.8 s), with a sync every 0.25 s and the same hold times for every strategy within a repetition (`unbounded`, 5 repetitions of 400 changes).

| Strategy | Missed of 2,000 | 95% interval | Model | Target rows written per run (median) |
| --- | --- | --- | --- | --- |
| Timestamp, no lookback | 910 | 43.3%–47.7% | 47.3% | 232 |
| Timestamp, 0.5 s lookback | 50 | 1.9%–3.3% | 3.0% | 5,406 |
| Timestamp, 1 s lookback | 25 | 0.85%–1.8% | 1.4% | 9,197 |
| Timestamp, 2 s lookback | 10 | 0.27%–0.92% | 0.5% | 15,322 |
| Timestamp, 4 s lookback | 5 | 0.11%–0.58% | 0.25% | 25,028 |
| Snapshot-xmin watermark | 0 | ≤ 0.15% | | 1,026 |
| Max-xmin cursor (control) | 905 | 43.1%–47.4% | | 234 |

From 0.5 s up, each doubling of the window roughly halved the misses and multiplied the rows rewritten by 1.6 to 1.7. The model's predictions were within 0.5 points for every window of 0.5 s or more, and 1.8 points high with no window. Misses come in whole transactions of 5 rows, so 5 of 2,000 is one transaction in 400 and the per-change intervals are too narrow. With an uncapped tail of index 1.2, keeping the share of transactions longer than the window under 0.1% would need a window of about 16 s.

The snapshot-xmin watermark (`strategies.xmin_sync`) stores `pg_snapshot_xmin(pg_current_snapshot())` from each sync, the oldest transaction still running at that moment, and next time reads every row version whose transaction id is at or above it. A transaction open at one sync is read again at the next, so a late commit becomes a re-read instead of a miss. It is the PostgreSQL counterpart of SQL Server's `MIN_ACTIVE_ROWVERSION`, documented by Microsoft as the fix for this race since 2005 SP2; we measure it rather than propose it. It missed 0 of 2,000 changes while writing about 4% of the rows the 4 s window wrote. With one transaction held open 10 s among 79 short ones, a 2 s window lost that transaction in 3 of 3 runs and the xmin watermark lost nothing, but its cost showed: the open transaction pins the watermark, so every sync re-read everything changed since it began (10,972 rows written per run, against 14,833 for the window). Because it uses no timestamps, the xmin watermark was also correct under identical stamps, clock skew and out-of-order stamps in the `matrix` conditions; like timestamp detection, it cannot see hard deletes.

The control shows that the snapshot, not the transaction id, is what matters. A cursor on the largest row `xmin` seen missed 905 of 2,000, the same as no lookback, and 220 of 1,200 in the idle case: transaction ids are assigned at the first write, so a long transaction commits after rows with larger ids have moved the cursor past it. The control is a design we built, not a claim about any tool.

The xmin filter as implemented is a full scan of the source per sync and assumes transaction-id epoch 0; a production version would store `pg_current_xact_id()` in an indexed column.

## 5. Discussion

Overall, the results are less about which strategy is "best" and more about the assumptions each one quietly depends on. Timestamp detection is cheap, but it's only correct if a row's stamp is never older than the watermark by the time the row becomes visible. Identical stamps, skewed clocks, out-of-order stamps and long transactions all break that assumption, and they broke it in every case we tried. A lookback window fixes things only for gaps shorter than the window, and our numbers suggest you should size it with a margin rather than at the longest gap observed: one times the gap still lost a few changes in two settings, while twice the gap lost none. But the window multiplies the rows re-read on every sync, so there's a real tension between how often a pipeline runs and how large a window it can afford. A transaction left idle longer than the window will always be missed. A watermark based on PostgreSQL's snapshot information removes that limit (Section 4.6): it missed nothing where every fixed window failed, and paid instead in re-reads while a long transaction stayed open. Section 4.5 shows the whole trade-off is predictable from the gap distribution and the sync period.

For hashing, the advice is pretty straightforward. An injective encoding like `row(...)::text` matched a full comparison in every condition and cost about 5% more CPU than the common sentinel-and-separator approach at a million rows, so there's not much reason to use either non-injective version. Hashing only pays off at low churn, though. In our runs at a million rows its edge over a full reload disappeared somewhere between 10% and 30% churn; at smaller tables the crossover came later (Table 5), and on other hardware or table shapes it will move.

Log-based CDC was the only incremental approach that never lost a committed change. Its risk sits on the consuming side. An applier that assumes every event carries every column will quietly corrupt large values, and switching to `REPLICA IDENTITY FULL` fixes that only if the consumer reads the old-row image (a consumer that reads only the new-row image was not measured separately), at a cost of several times more WAL per update.

The cost results also show that a full reload is a stronger competitor than it might seem. On this hardware, at a million rows and 30% churn, it was faster than hashing and full-identity CDC, level with timestamp detection, and slower only than default-identity CDC.

## 6. Threats to validity

### Internal validity

The split between missed and misapplied rows is inferred from the data, not directly observed. We call a wrong row misapplied when it carries the current source version's `updated_at` and was written after that version committed. A strategy that wrote a wrong timestamp along with wrong data would be counted as missed instead. An earlier version of the rule looked at commit order only, and it labelled a stale row as misapplied when a sync read the old version and committed right after the change. That tagged 25 of 291 rows in the first `late_commit` run. We kept that run with a note and replaced it with the one reported here. The `matrix` run also predates the correction, but its only misapplied rows come from the naive CDC applier, which writes the current version's `updated_at` after that version commits, so both rules agree.

We count rows, not events. A row changed several times and never copied counts once, so our rates understate how many change events were lost when the same rows change repeatedly. We also only compare the final state after the last sync. A row that was stale for a while and correct at the end doesn't count, so the study says nothing about how far behind a target can fall.

The seed fixes the data and the order of changes but not the timing. In the concurrent experiment, thread scheduling, sleep granularity and commit latency vary between runs and machines, which is why each setting was repeated three times and ranges are reported. Three runs is few. The cost medians come with ranges, not confidence intervals, and one slow run can widen them a lot, as at 100,000 rows and 30% churn, where the three full reloads took 4.99, 8.02 and 8.77 s. Small timing differences, especially at 10,000 and 100,000 rows, should not be read as real. The late-commit results also depend on the surrounding traffic. The watermark only moves past an open transaction when another transaction with a later stamp commits first; we supplied that traffic with a session committing every 10 ms. With no other traffic, the same open transactions would not have caused any misses.

We tested one watermark design, the newest stamp seen with a strict `>` comparison. A watermark taken from the time of extraction, or a `>=` comparison, would behave differently, especially with identical stamps. Clock skew and reordering were simulated by offsetting the stamp expression inside one database, not by running real machines with drifting clocks.

The strategies do different amounts of writing for the same update. Hashing and timestamp detection rewrite whole rows, while the TOAST-aware CDC applier writes only the columns an event carries and so never rewrites the untouched wide column under `DEFAULT`. CDC changes are also applied one row at a time from a Python client, while the other strategies run as single set-based SQL statements, so runtime comparisons across that boundary include client and round-trip overhead. We recorded server and client CPU time separately to make this visible. At 100% churn the client CPU was about as large as the server CPU (Table 8), so a set-based applier would likely be faster than the times reported here, and the CDC wall times should be read as upper bounds for this strategy. Logical decoding and applying ran in the same server process, so these measurements cannot say how much of the server CPU went to decoding. CDC events were read through the SQL interface (`pg_logical_slot_get_binary_changes`) rather than the streaming replication protocol, and an applier that reads only the new-row image under `FULL` was not among the tested variants.

Source and target share one PostgreSQL instance, so they compete for the same buffer cache, WAL and disk, and WAL measured around a sync includes the sync's own writes to the target. Parallel query was switched off so that each statement's CPU time belongs to a single server process; scan-heavy strategies would run faster with it on. Row and buffer counts come from PostgreSQL's cumulative statistics, and buffer reads are requests to the operating system rather than physical disk reads. Autovacuum stayed on and adds some noise. Finally, the hash ignores `updated_at`, so an update that leaves every hashed column unchanged would be counted as missed. The generator produces such an update with a probability of about one in ten million.

### External validity

The data is synthetic: one table shape, uniformly random updates and one wide, incompressible column. Skewed access patterns, wider tables, many related tables and compressible values are not covered. The NULL-shift and delimiter-shift updates were constructed on purpose, so the results describe what each encoding does when such an update happens, not how often such updates happen in real systems.

We used one database engine and version, PostgreSQL 17.11, with default settings. That includes a 1 GB `max_wal_size`, which makes checkpoints frequent in the heaviest cost runs and adds full-page images to the WAL. Everything ran on a single cloud VM that shares physical hardware with other tenants, with tables topping out at a million rows, so absolute costs and crossover points will differ on other setups. Disk performance turned out to matter quite a bit. A first attempt at the cost experiment on the disk's original P6 tier ran out of burst capacity, and the same measurement slowed from 390 s to 714 s at equal CPU time. We stopped that attempt, kept it outside the reported results (it is in `results/incomplete/20261002T174717Z_cost`) and reran at the P30 tier, where repeated measurements agreed closely. The `matrix` run used the P6 tier, but it reports only counts, which aren't affected by disk speed. We also used a single hash function (`md5`) and a single decoding plugin (`pgoutput`); other plugins present unchanged TOAST columns differently.

### Reproducibility

Image digests and package versions are pinned, and every run records its configuration alongside its results. The counts from the sequential experiments should reproduce exactly. The `matrix` counts were in fact identical on a Windows development instance, under Docker on a laptop and on the cloud VM. Timings and the counts from the concurrent experiment should only be expected to reproduce in distribution.

## 7. Conclusion

We measured four change-detection strategies under conditions designed to break them. Timestamp detection and the two non-injective hash encodings each lost changes under at least one condition. The injective hash encoding and log-based CDC never lost a change. CDC's only failure came from an applier that didn't handle unchanged large values. Timestamp detection was the most fragile: it needs commit-ordered stamps, and a lookback window only helps up to the longest transaction, at a cost that climbs with both the window and sync frequency. On cost, on our test machine at a million rows, a full reload was at least as fast as hashing, timestamp detection and full-identity CDC once 30% of the table changed between runs.

The hypotheses fared as follows.

- **H1 (late commit): supported.** Misses rose with the stamp-to-commit gap and with sync frequency, `now()` widened the gap, a window of twice the gap missed nothing, and no window helped against a transaction held open longer than it.
- **H2 (non-injective encodings): partly supported.** Both non-injective encodings gave false "no change" results and the injective one gave none. Its cost was close to the sentinel encoding's at 100,000 rows and above (5% to 8% more CPU), but not negligible next to the naive encoding or at 10,000 rows.
- **H3 (cost crossover): partly supported.** A crossover exists, and timestamp and CDC costs followed churn. But hashing cost did not scale with table size alone: at a million rows it rose from 11 s to 431 s as churn grew, because rewriting changed rows dominated.
- **H4 (CDC): partly supported.** Two parts held: CDC missed no committed change, and the naive applier wrote wrong values under `DEFAULT`. The last part held only in part, at 7 to 10.6 times the WAL per update. Under `FULL` the naive applier was correct in our runs only because our decoder fills an unchanged column from the old-row image. `pgoutput` still flags the column as unchanged in the new-row image, so a consumer that reads only the new-row image would write wrong values. That case was not measured separately.

## 8. Future work

Each direction below starts from a limitation of this study and could grow into a thesis.

**Other engines and their change mechanisms.** MySQL's binary log can omit unchanged columns from row images, and SQL Server offers both change tracking and log-based CDC. Do these mechanisms produce the same applier-side failures as unchanged TOAST values, and at what cost? The generator and the condition definitions here are not tied to PostgreSQL. The correctness comparison would need an engine-specific way to tell missed rows from misapplied ones.

**Trace-driven workloads.** This study measures miss rates conditional on a mechanism being present. It does not say how often real systems produce long transactions, identical stamps or NULL shifts. Combining the conditional rates measured here with transaction-length and update distributions from real traces would estimate the expected loss of each strategy in practice.

**Scale and hardware.** The crossovers were measured at up to a million rows on one VM. A cost model that predicts the crossover from table width, churn, and I/O and CPU capacity could be tested against larger tables and other machines. The harness already records rows read and written, WAL volume and CPU time per sync, which are the inputs such a model would need. A set-based CDC applier, loading decoded events into a staging table and merging them in one statement, would make CDC runtimes directly comparable with the other strategies.

**The exposure window in real systems.** Sections 4.5 and 4.6 give a model that predicts misses from the gap distribution and the sync period, and a snapshot-xmin watermark that removes them at a re-read cost. Both were tested on synthetic gap distributions. Fitting the model to transaction-length distributions from production traces would turn it into a sizing rule for lookback windows, and would say when the xmin watermark's re-read cost under long transactions outweighs a window's losses.

**Detectors that fail loudly.** Every failure measured here was silent. Cheap runtime checks, such as sampled reconciliation or row counts per watermark interval, could flag misses as they happen. The correctness oracle used here provides ground truth for measuring how often such detectors catch a miss and what they cost.

## Appendix: cost at the smaller table sizes

**Table A1.** Median seconds per sync at 10,000 rows [range of 3 runs, min to max].

<!-- generated:cost_10000 -->
| Churn | Full reload | Hash, naive | Hash, sentinel | Hash, injective | Timestamp | CDC, default | CDC, full |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 0.1% | 0.46 [0.46–0.49] | 0.18 | 0.18 | 0.41 [0.41–0.43] | 0.00 | 0.07 [0.07–0.08] | 0.07 [0.07–0.08] |
| 1% | 0.45 [0.44–0.45] | 0.19 [0.18–0.19] | 0.18 | 0.42 | 0.01 | 0.07 | 0.08 |
| 10% | 0.46 | 0.23 [0.23–0.24] | 0.23 [0.23–0.25] | 0.47 | 0.06 | 0.10 | 0.17 [0.16–0.17] |
| 30% | 0.46 [0.45–0.46] | 0.35 | 0.35 | 0.58 [0.58–0.59] | 0.17 | 0.17 | 0.39 [0.37–0.42] |
| 60% | 0.47 [0.47–0.49] | 0.53 [0.52–0.53] | 0.53 [0.52–0.53] | 0.77 [0.75–0.77] | 0.34 [0.33–0.36] | 0.29 [0.27–0.30] | 0.75 [0.71–0.83] |
| 100% | 0.48 [0.47–0.48] | 0.76 [0.74–1.59] | 0.74 [0.74–0.76] | 1.03 [1.03–1.44] | 0.57 [0.56–0.58] | 0.44 [0.44–0.46] | 1.30 [1.26–1.37] |
<!-- /generated -->

**Table A2.** Median seconds per sync at 100,000 rows [range of 3 runs, min to max].

<!-- generated:cost_100000 -->
| Churn | Full reload | Hash, naive | Hash, sentinel | Hash, injective | Timestamp | CDC, default | CDC, full |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 0.1% | 7.15 [4.83–7.86] | 1.04 [1.04–1.05] | 2.05 | 2.21 [2.20–2.22] | 0.01 | 1.08 [1.08–1.43] | 1.11 [1.09–1.45] |
| 1% | 4.76 [4.75–7.37] | 1.12 [1.11–1.14] | 2.16 [2.14–4.74] | 2.31 [2.30–2.31] | 0.09 [0.08–0.09] | 1.12 [1.12–1.15] | 0.11 [0.11–0.12] |
| 10% | 4.89 [4.87–7.62] | 1.83 | 3.73 [2.90–4.30] | 3.25 [3.24–3.66] | 0.75 [0.72–0.77] | 1.42 [1.42–1.45] | 1.38 [1.24–3.81] |
| 30% | 8.02 [4.99–8.77] | 6.35 [5.92–7.47] | 4.43 [4.40–5.92] | 7.02 [5.06–7.16] | 2.38 [2.17–3.31] | 2.20 [2.09–4.56] | 5.37 [4.80–6.06] |
| 60% | 6.85 [5.00–7.65] | 9.90 [9.00–9.94] | 10 [9.81–12] | 11 [11–14] | 7.40 [7.31–8.11] | 2.19 [2.18–2.69] | 11 [9.94–12] |
| 100% | 7.64 [5.10–7.93] | 14 [13–16] | 15 [12–18] | 17 [16–20] | 11 [10–14] | 3.43 [3.29–3.54] | 19 [18–20] |
<!-- /generated -->

## References

Andreakis, A., & Papapanagiotou, I. (2020). DBLog: A watermark based change-data-capture framework. arXiv:2010.12597. https://arxiv.org/abs/2010.12597

dbt Labs. (n.d.). `generate_surrogate_key` macro, dbt-utils. Retrieved October 2026, from https://github.com/dbt-labs/dbt-utils/blob/main/macros/sql/generate_surrogate_key.sql

Debezium. (2019, October 8). Strategies for handling unchanged Postgres TOAST values. Debezium blog. https://debezium.io/blog/2019/10/08/handling-unchanged-postgres-toast-values/

Debezium. (n.d.). Debezium connector for PostgreSQL. Debezium documentation. Retrieved October 2026, from https://debezium.io/documentation/reference/connectors/postgresql.html

Jörg, T., & Deßloch, S. (2008). Towards generating ETL processes for incremental loading. In *Proceedings of the 12th International Database Engineering & Applications Symposium (IDEAS 2008)* (pp. 101–110). ACM. https://doi.org/10.1145/1451940.1451956

Kimball, R., & Caserta, J. (2004). *The data warehouse ETL toolkit: Practical techniques for extracting, cleaning, conforming, and delivering data*. Wiley.

Labio, W., & Garcia-Molina, H. (1996). Efficient snapshot differential algorithms for data warehousing. In *Proceedings of the 22nd International Conference on Very Large Data Bases (VLDB 1996)* (pp. 63–74).

Linstedt, D., & Olschimke, M. (2015). *Building a scalable data warehouse with Data Vault 2.0*. Morgan Kaufmann.

PostgreSQL Global Development Group. (2024a). Date/time functions and operators: Current date/time. In *PostgreSQL 17 documentation*. https://www.postgresql.org/docs/17/functions-datetime.html#FUNCTIONS-DATETIME-CURRENT

PostgreSQL Global Development Group. (2024b). Logical replication message formats. In *PostgreSQL 17 documentation*. https://www.postgresql.org/docs/17/protocol-logicalrep-message-formats.html

Microsoft. (n.d.). MIN_ACTIVE_ROWVERSION (Transact-SQL). Microsoft Learn. Retrieved December 2026, from https://learn.microsoft.com/en-us/sql/t-sql/functions/min-active-rowversion-transact-sql

Vassiliadis, P. (2009). A survey of extract–transform–load technology. *International Journal of Data Warehousing and Mining, 5*(3), 1–27. https://doi.org/10.4018/jdwm.2009070101
