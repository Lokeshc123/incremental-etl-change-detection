# When incremental change detection misses changes: a characterization on PostgreSQL

## Abstract

Incremental ETL pipelines copy only the rows that changed since their last run, so they depend on some way of telling which rows those are. This report measures how four common change-detection strategies behave on PostgreSQL 17: full reload, row hashing, timestamp (high-watermark) detection and log-based change data capture (CDC). We ran each strategy against synthetic workloads built to expose specific weaknesses and compared the copy with the source after every run. Timestamp detection lost changes under late commits, identical stamps, clock skew and out-of-order stamps. A lookback window of twice the gap between stamping and committing removed every such loss in our runs, but no fixed window protected against a transaction held open for longer than the window. Two widely used hash encodings reported "no change" for rows that had changed, while an injective encoding never did, at about the CPU cost of the more common of the two. Log-based CDC never lost a committed change; its one failure was a naive applier writing NULL over large values that an update had not touched. On cost, hashing has a floor that grows with table size, and at one million rows both hashing and timestamp detection became slower than a full reload once somewhere between 10% and 30% of rows changed between runs.

## 1. Introduction

Most analytical systems keep a copy of operational data and refresh it on a schedule. Copying everything on every run is simple and always correct, but it gets expensive as tables grow, so pipelines usually copy only what has changed. That raises the question this study is about: how does the pipeline know what changed, and what happens when it gets that wrong?

There are a handful of standard answers. A pipeline can compare a fingerprint (hash) of every row with the one it stored last time. It can trust a "last updated" timestamp and take every row stamped after the newest one it has already seen. Or it can read the database's own change log. Each of these has known weak spots, and the troubling part is how they fail. When a change is missed, nothing raises an error. The copy is simply wrong, and it stays wrong until someone notices.

This report is a measurement study. We did not set out to propose a new technique; the aim is a systematic and repeatable characterization of existing ones, on one database, under conditions chosen to provoke their known failure modes. We ask three questions:

1. Under which source conditions (long-running concurrent transactions, identical timestamps, clock skew, soft deletes, NULL-valued and delimiter-bearing columns, large TOASTed columns) do timestamp detection, row hashing and log-based CDC silently miss or misapply changes, and how often? (RQ1)
2. How does each strategy's cost scale with table size and churn, and where does incremental loading stop beating a full reload? (RQ2)
3. For timestamp detection, how large a lookback window eliminates missed changes, and what does it cost? (RQ3)

We started from four hypotheses. H1 says a timestamp-based pipeline misses a change whenever its watermark passes the row's stamp before the row commits, that `now()` makes this worse than `clock_timestamp()`, and that a lookback window works only up to the longest transaction. H2 says hash encodings that are not injective produce false "no change" results. H3 says hashing costs scale with table size rather than churn, so above some churn a full reload is no more expensive. H4 says log-based CDC misses nothing, but that under `REPLICA IDENTITY DEFAULT` an applier that treats every event as a complete row writes wrong values for untouched large columns; `REPLICA IDENTITY FULL` makes the value available in the old-row image, so a consumer that reads it avoids the failure, at a measurable cost in WAL volume. The full wording is in `README.md`.

## 2. Background and related work

Keeping a warehouse in step with its sources has been studied for a long time. Labio and Garcia-Molina (1996) treated change extraction as a snapshot differential problem: compare two snapshots of a source and work out what was inserted, updated and deleted. Row hashing is a practical descendant of that idea, with a stored hash standing in for the previous snapshot. Vassiliadis (2009) surveys ETL technology more broadly and places change extraction among its core tasks. Jörg and Deßloch (2008) look at generating ETL processes for incremental loading and at the change-capture techniques those processes depend on, and practitioner texts such as Kimball and Caserta (2004) describe the same family of options: audit columns, full comparisons and reading the database log. That timestamp-based extraction cannot see rows that have been deleted outright is documented in this literature. We measure it for completeness and do not present it as a result of this study.

Hash comparison is common in current tooling. The `generate_surrogate_key` macro in dbt-utils joins column values with a `-` separator after replacing NULLs with a fixed placeholder string, then hashes the result (dbt Labs, n.d.). Our "sentinel" encoding follows the same structure. Data Vault 2.0 uses hash diffs over concatenated attributes to decide whether a record has changed (Linstedt & Olschimke, 2015). Any encoding that joins values with a separator is ambiguous when the separator can appear inside a value, and one that drops NULLs is ambiguous when a value can move between columns. We look at how much that matters in practice for change detection.

For log-based capture on PostgreSQL, the logical replication protocol marks a TOASTed column whose value did not change with a dedicated "unchanged" flag and does not send the value (PostgreSQL Global Development Group, 2024b). Debezium documents the consequence for its users: unchanged TOAST values are not included in change events unless they are part of the replica identity, they are replaced by a placeholder, and `REPLICA IDENTITY FULL` is the recommended remedy (Debezium, n.d.; Debezium, 2019). Our measurements add a detail at the protocol level. Under `FULL`, `pgoutput` still flags the column as unchanged in the new-row image; the value arrives in the old-row image, so a consumer has to take it from there.

The late-commit problem follows from documented PostgreSQL behaviour. `now()` returns the start time of the current transaction and `clock_timestamp()` the actual time of the call (PostgreSQL Global Development Group, 2024a), while a row only becomes visible to other sessions when its transaction commits. A pipeline that advances its watermark to the newest stamp it has seen can therefore pass the stamp of a row that is not yet visible. What we add is a measurement of how often this happens and how large a lookback window has to be.

Andreakis and Papapanagiotou (2020) describe DBLog, which interleaves rows selected from a table with events from the transaction log so that a full copy can be taken without stopping the log. That is the initial-load problem. We sidestep it by starting capture while no writer is active, so DBLog is related work here and not part of the experiments.

## 3. Method

### 3.1 Setup and data

All experiments run against one PostgreSQL 17.11 instance with `wal_level=logical` and `track_commit_timestamp=on`. The source table `src.items` and the target table `tgt.items` live in the same database. Each row has a bigint key, two short nullable text columns `a` and `b`, an integer, one text column of about 3 kB that PostgreSQL stores out of line (TOAST), a soft-delete flag and an `updated_at` timestamp. All data comes from a seeded generator, so the same seed (20260101 by default) always produces the same rows and the same sequence of changes. About 10% of the short text values are NULL and about 10% contain `-` or `|`, the separators used by the two non-injective hash encodings.

### 3.2 Strategies

| Strategy | Variants | How it finds changes |
| --- | --- | --- |
| Full reload | none | Truncates the target and copies the source. It is the baseline and the reference for correctness. |
| Row hashing | naive `concat_ws`; sentinel and delimiter; injective `row(...)::text` | Hashes the data columns of every source row and rewrites rows whose stored hash differs. |
| Timestamp | source stamps with `now()` or `clock_timestamp()`; with or without a lookback window | Takes rows with `updated_at > watermark - lookback`, where the watermark is the newest stamp seen so far. |
| Log-based CDC | `REPLICA IDENTITY DEFAULT` or `FULL`; naive or TOAST-aware applier | Reads `pgoutput` messages from a logical replication slot and applies them in commit order. |

The hash covers every data column except `updated_at`. Including the timestamp would make every update look like a change, which would hide exactly the collisions H2 is about. The naive CDC applier treats each event as a complete row and writes NULL where the event carries no value. The TOAST-aware applier leaves such columns alone.

### 3.3 Measuring correctness

After the final sync of each run, a single SQL statement compares the target with the source at one snapshot. A source row missing from the target, a target row missing from the source, and a row whose columns differ each count once. We also distinguish two kinds of error. A differing row is *misapplied* when it carries the current source version's `updated_at` and was written after that version committed, meaning the strategy saw the change and wrote something wrong. Otherwise it is *missed*. Commit times come from `pg_xact_commit_timestamp`.

### 3.4 Experiments and conditions

| Experiment | Workload | Grid |
| --- | --- | --- |
| `matrix` | 2,000 rows; 200 changes per step | 11 conditions × 11 strategy variants |
| `late_commit` | 2,000 rows; 200 updates in 40 transactions of 5, spread over 4 writers that keep each transaction open after writing; a separate session commits a one-row update every 10 ms throughout | stamp (`now()`, `clock_timestamp()`) × time in the transaction before the write (0, 0.5 s) × time held open after the write (0.05, 0.2, 1 s) × sync interval (0.05, 0.5 s) × lookback (0, 0.5, 1 and 2 times the nominal gap), 3 repeats, plus one setting with a 5 s hold and a 2 s lookback |
| `cost` | updates of distinct rows that leave the wide column untouched | 10,000, 100,000 and 1,000,000 rows × churn of 0.1%, 1%, 10%, 30%, 60% and 100% × 7 strategy variants, 3 repeats |

The `matrix` conditions are: a baseline mix of inserts, updates and soft deletes; hard deletes; soft deletes; updates that leave the wide column untouched; two commits carrying an identical stamp with a sync between them; a writer whose clock runs 5 s ahead or 5 s behind; stamps written in a different order from the one in which they were assigned; a value moving between `a` and `b` when one of them is NULL; a value containing a separator moving across the `a`/`b` boundary; and concurrent transactions held open after stamping while short transactions keep committing. Clock skew and reordering are simulated by offsetting the stamp expression. Definitions and grids are in `etl/run.py`, and every run stores its parameters next to its results.

### 3.5 Environment

The reported runs used Docker Compose with pinned images on a single Azure `Standard_D4s_v5` virtual machine (4 vCPUs on an Intel Xeon Platinum 8370C, 16 GB RAM, Ubuntu 24.04, Docker 29.1.3) with a 64 GiB Premium SSD at the P30 performance tier. The client side used Python 3.11.9 and psycopg 3.3.6. The raw results are in `results/raw/20261002T170614Z_matrix`, `results/raw/20261002T195551Z_late_commit` and `results/raw/20261002T203510Z_cost`, and `python -m etl.report` regenerates every table and figure in this report from them.

## 4. Results

### 4.1 Which conditions break which strategy (RQ1, H2, H4)

Table 1 shows how many rows were left wrong after the final sync for every combination of condition and strategy.

**Table 1.** Rows left wrong after the final sync.

| Condition | Changes | Full reload | Hash, naive | Hash, sentinel | Hash, injective | Timestamp, `now()` | Timestamp, `clock_timestamp()` | Timestamp, 10 s lookback | CDC, default + naive | CDC, other three |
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

"CDC, other three" covers the default replica identity with the TOAST-aware applier and the full replica identity with either applier. In `long_tx` the CDC count includes the row updated by the background session.

The hash results line up with H2. The naive `concat_ws` encoding missed all 200 NULL shifts, because it skips NULLs and `('x', NULL)` and `(NULL, 'x')` produce the same string. It also missed the 80 delimiter shifts whose value contained its own separator `|`. The sentinel encoding handled NULLs correctly but missed the 76 delimiter shifts that contained `-`. The near-even split between 80 and 76 simply reflects the generator using both characters equally often. The injective encoding was never fooled.

Timestamp detection without a lookback missed every change whose stamp was not later than the watermark at the moment the change became visible. In practice that meant the second of two commits with the same stamp (200 of 400 changes), everything written by the writer whose clock was behind, everything written by the correct writer after one whose clock was ahead (200 of 400 in both cases), the later batches of out-of-order stamps (377 rows out of 600 changes, where rows changed in more than one batch count once) and every change made in a held-open transaction (200 of 200). The stamp expression made no difference in this experiment. A 10 s lookback removed all of these misses, which is expected since no gap in this experiment exceeded 5 s. Hard deletes were missed with or without the lookback, as the literature leads one to expect.

No CDC variant missed a committed insert, update or delete under any condition. Its only failure was the naive applier under `REPLICA IDENTITY DEFAULT`, which wrote NULL into the wide column of every row whose last change was an update or a soft delete. Under `FULL` the same naive applier was correct, but only because our decoder fills an unchanged column from the old-row image. The new-row image still flags the column as unchanged. Full reload was correct under every condition, as it should be.

### 4.2 Late commits and the size of the lookback window (H1, RQ3)

![Rows missed against lookback, for three hold times](figures/late_commit_lookback.svg)

*Figure 1. Timestamp detection with `clock_timestamp()`, no time spent in the transaction before the write, and a sync every 0.05 s. Each point is the mean of 3 repeats; Table 2 has the full grid.*

**Table 2.** Rows missed out of 200 (range over 3 repeats). The nominal gap is the time a transaction stays open after writing, plus the time spent before the write when the stamp is `now()`.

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

The workload behaved as designed: in every setting the largest observed difference between commit time and stamp was within 0.01 s of the nominal gap. With that established, the pattern H1 predicts shows up clearly. Without a lookback, losses grow with the gap. Syncing every 0.5 s, `clock_timestamp()` lost 15–20 changes at a 0.05 s gap, 80 at 0.2 s and all 200 at 1 s. Losses also grow with how often the pipeline runs. At a 0.05 s gap, syncing every 0.05 s lost 170–188 changes, against 15–20 when syncing every 0.5 s. Frequent syncs simply give the watermark more chances to move past a transaction that has not committed yet.

The difference between the two stamp expressions appears once a transaction does some work before it writes. With 0.5 s spent in the transaction first, `now()` lost all 200 changes in every setting without a lookback, because its stamp is the transaction's start time and the whole transaction becomes part of the gap. `clock_timestamp()` lost between 15 and 200 in the same settings. With no time spent before the write, the two behaved the same, which is what one would expect when their gaps are equal.

On RQ3, a window of half the gap was not enough, with losses between 5 and 200. A window equal to the gap removed every loss in 22 of the 24 settings; in the other two, both using `now()` with a 1 s hold and syncing every 0.05 s, up to 5 changes were still lost in some repeats. A window of twice the gap lost nothing in any setting or repeat. The idle-transaction setting confirms the last part of H1: with transactions held open for 5 s and a 2 s window, all 200 changes were lost in each of the three repeats. A window only protects against transactions shorter than itself.

**Table 3.** Rows written to the target over a whole run, mean of 3 repeats (`clock_timestamp()`, no time before the write). Each run makes 200 changes in held-open transactions, plus the background session's updates to a single row.

| Hold (s) | Sync interval (s) | No lookback | 1 × gap | 2 × gap |
| --- | --- | --- | --- | --- |
| 0.05 | 0.05 | 33 | 2,355 | 4,298 |
| 0.05 | 0.5 | 184 | 2,061 | 4,000 |
| 0.2 | 0.05 | 42 | 4,257 | 6,888 |
| 0.2 | 0.5 | 125 | 4,163 | 4,223 |
| 1 | 0.05 | 206 | 14,404 | 29,760 |
| 1 | 0.5 | 22 | 6,214 | 10,231 |

The window is not free. Every sync re-reads and rewrites the rows stamped inside it, so the extra work grows with the window, with the rate of change and with the number of syncs. At a 1 s gap with syncs every 0.05 s, a window of one gap wrote about 70 times as many rows as no window, and a window of two gaps about 145 times. (The small counts in the "no lookback" column are low because most changes were never copied at all.)

### 4.3 Cost against table size and churn (RQ2, H3, and the cost side of H2 and H4)

All 21 correctness checks at the end of the cost runs were clean, so the timings below compare strategies that all produced correct copies.

![Median seconds per sync against churn at one million rows](figures/cost_1m.svg)

*Figure 2. One million rows, median of 3 repeats, with both axes on a log scale. Hashing is shown with the injective encoding; from 30% churn upwards the other two encodings are within 15% of it (Table 4).*

**Table 4.** Median seconds per sync at 1,000,000 rows.

| Churn | Full reload | Hash, naive | Hash, sentinel | Hash, injective | Timestamp | CDC, default | CDC, full |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 0.1% | 74 | 11 | 22 | 23 | 0.11 | 0.13 | 0.26 |
| 1% | 67 | 12 | 24 | 26 | 1.03 | 0.41 | 1.81 |
| 10% | 71 | 32 | 45 | 66 | 25 | 3.72 | 31 |
| 30% | 74 | 115 | 108 | 122 | 76 | 11 | 158 |
| 60% | 75 | 247 | 241 | 264 | 198 | 22 | 361 |
| 100% | 76 | 431 | 435 | 446 | 431 | 37 | 632 |

A full reload costs the same whatever the churn: 67–76 s at one million rows, 4.8–8.0 s at 100,000 and 0.45–0.48 s at 10,000. Hashing has a floor that depends on table size, since every row has to be read and hashed even when almost nothing has changed. At 0.1% churn, going from 100,000 to 1,000,000 rows multiplied its CPU time by 10 to 10.5 for each encoding (Table 6). Above the floor, hashing gets more expensive with churn because each changed row is rewritten, and at one million rows it overtook the full reload somewhere between 10% and 30% churn (Table 5).

H3 predicted that above the crossover a full reload would be "as cheap or cheaper". The measured difference is larger than that wording suggests. At 100% churn, hashing took 431–446 s against 76 s for the full reload, between 5.7 and 5.9 times as long. Upserting changed rows one at a time is far more expensive per row than bulk-loading into a freshly truncated table.

Timestamp detection and CDC both follow churn rather than table size. Timestamp detection went from 0.11 s to 431 s over the churn range and reached the full reload's cost at about 30% churn (76 s against 74 s). CDC with the default replica identity stayed cheaper than a full reload at every churn level, taking 37 s at 100%. Part of that advantage comes from the way the TOAST-aware applier works: it never rewrites the untouched wide column, while hashing and timestamp detection rewrite whole rows. CDC with `REPLICA IDENTITY FULL` was the slowest strategy at high churn, at 632 s for 100%.

**Table 5.** The churn interval in which each strategy first takes at least as long as a full reload. "Never" means it stayed cheaper up to 100% churn.

| Rows | Hash, naive | Hash, sentinel | Hash, injective | Timestamp | CDC, default | CDC, full |
| --- | --- | --- | --- | --- | --- | --- |
| 10,000 | 30%–60% | 30%–60% | 1%–10% | 60%–100% | never | 30%–60% |
| 100,000 | 30%–60% | 30%–60% | 30%–60% | 30%–60% | never | 30%–60% |
| 1,000,000 | 10%–30% | 10%–30% | 10%–30% | 10%–30% | never | 10%–30% |

At 10,000 rows every sync finishes in under 1.5 s and the differences are close to run-to-run noise. The 1%–10% entry for the injective hash at that size rests on 0.47 s against 0.46 s and should not be read as a real crossover.

**Table 6.** Server CPU seconds per sync at 0.1% churn, which is almost entirely the cost of hashing the table.

| Rows | Naive | Sentinel | Injective |
| --- | --- | --- | --- |
| 10,000 | 0.18 | 0.18 | 0.41 |
| 100,000 | 1.03 | 2.05 | 2.22 |
| 1,000,000 | 10.48 | 21.53 | 22.59 |

H2 also claimed that the injective encoding comes at negligible cost. That holds against the sentinel encoding: at one million rows the injective version used 22.6 CPU seconds against 21.5, about 5% more. It does not hold against the naive encoding, which used 10.5 seconds, less than half. Since the naive encoding is the one that misses NULL shifts, the comparison that matters in practice is with the sentinel encoding.

**Table 7.** WAL written by the source's update workload per updated row (median over runs with churn of 10% or more). The source table was at `REPLICA IDENTITY FULL` only in the runs for the full-identity CDC variant.

| Replica identity | WAL bytes per update |
| --- | --- |
| `DEFAULT` (the six other strategy runs) | 347 to 535 |
| `FULL` | 3,680 |

The cost of `REPLICA IDENTITY FULL` named in H4 is easy to see. Each update wrote about 3,680 bytes of WAL, against 347–535 under the default setting, roughly 7 to 10.6 times as much, because the whole old row, wide column included, goes into the log.

One more effect is worth recording. The first CDC sync after setup was slow at one million rows, taking 34–37 s instead of under a second, because the replication slot had to read past the WAL produced by the initial snapshot copy. It only affects the first repeat at 0.1% churn and does not change the medians in Table 4.

## 5. Discussion

Taken together, the results say less about which strategy is "best" than about the assumptions each one quietly depends on. Timestamp detection is cheap, but it is only correct if a row's stamp is never older than the watermark by the time the row becomes visible. Identical stamps, skewed clocks, out-of-order stamps and long transactions all break that assumption, and they did so in every case we tried. A lookback window repairs the damage only for gaps shorter than the window, and our numbers suggest sizing it with a margin rather than at the longest gap observed: one times the gap still lost a few changes in two settings, while twice the gap lost none. Because the window multiplies the rows re-read on every sync, there is a real trade-off between how often a pipeline runs and how large a window it can afford. A transaction left idle for longer than the window will always be missed. A watermark based on PostgreSQL's snapshot information, which this project planned as an optional extension but did not build, is one way around that limit.

For hashing, the practical advice is simple. An injective encoding such as `row(...)::text` gave the same answers as a full comparison in every condition and cost about the same as the common sentinel-and-separator approach, so there is little reason to use either non-injective variant. Hashing only pays off at low churn, though, and at one million rows its advantage over a full reload was gone somewhere between 10% and 30% churn.

Log-based CDC was the only incremental approach that never lost a committed change. Its risk lies in the consumer. An applier that assumes every event carries every column will corrupt large values, and switching to `REPLICA IDENTITY FULL` fixes that only if the consumer reads the old-row image, at a cost of several times more WAL per update.

The cost results also show that a full reload is a stronger competitor than it might seem. On this hardware, at one million rows and 30% churn, it was as fast as or faster than every incremental strategy except default-identity CDC.

## 6. Threats to validity

### Internal validity

The split between missed and misapplied rows is inferred from the data rather than observed. We call a wrong row misapplied when it carries the current source version's `updated_at` and was written after that version committed. A strategy that wrote a wrong timestamp together with wrong data would be counted as missed instead. An earlier version of the rule looked at commit order only, and it labelled a stale row as misapplied when a sync read the old version and committed just after the change. That affected 25 of 291 rows in the first `late_commit` run, which we kept with a note and replaced with the run reported here. The `matrix` run also predates the correction, but its only misapplied rows come from the naive CDC applier, which writes the current version's `updated_at` after that version commits, so both rules give the same label.

We count rows, not events. A row changed several times and never copied counts once, so our rates understate the share of change events lost when the same rows change repeatedly. We also compare only the final state after the last sync. A row that was stale for a while and correct at the end does not count, so the study says nothing about how far behind a target can fall.

The seed fixes the data and the order of changes but not the timing. In the concurrent experiment, thread scheduling, sleep granularity and commit latency vary between runs and machines, which is why each setting was repeated three times and ranges are reported. The late-commit results also depend on the surrounding traffic. The watermark only moves past an open transaction when another transaction with a later stamp commits first; we supplied that traffic with a session committing every 10 ms. With no other traffic, the same open transactions would not have caused any misses.

We tested one watermark design, the newest stamp seen with a strict `>` comparison. A watermark taken from the time of extraction, or a `>=` comparison, would behave differently, especially with identical stamps. Clock skew and reordering were simulated by offsetting the stamp expression inside one database, not by running real machines with drifting clocks.

The strategies do different amounts of writing for the same update. Hashing and timestamp detection rewrite whole rows, while the TOAST-aware CDC applier writes only the columns an event carries and so never rewrites the untouched wide column under `DEFAULT`. CDC changes are also applied one row at a time from a Python client, while the other strategies run as single set-based SQL statements, so runtime comparisons across that boundary include client and round-trip overhead. We recorded server and client CPU time separately to make this visible. CDC events were read through the SQL interface (`pg_logical_slot_get_binary_changes`) rather than the streaming replication protocol, and an applier that reads only the new-row image under `FULL` was not among the tested variants.

Source and target share one PostgreSQL instance, so they compete for the same buffer cache, WAL and disk, and WAL measured around a sync includes the sync's own writes to the target. Parallel query was switched off so that each statement's CPU time belongs to a single server process; scan-heavy strategies would run faster with it on. Row and buffer counts come from PostgreSQL's cumulative statistics, and buffer reads are requests to the operating system rather than physical disk reads. Autovacuum stayed on and adds some noise. Finally, the hash ignores `updated_at`, so an update that leaves every hashed column unchanged would be counted as missed. The generator produces such an update with a probability of about one in ten million.

### External validity

The data is synthetic: one table shape, uniformly random updates and one wide, incompressible column. Skewed access patterns, wider tables, many related tables and compressible values are not covered. The NULL-shift and delimiter-shift updates were constructed on purpose, so the results describe what each encoding does when such an update happens, not how often such updates happen in real systems.

We used one database engine and version, PostgreSQL 17.11, with default settings. That includes a 1 GB `max_wal_size`, which makes checkpoints frequent in the heaviest cost runs and adds full-page images to the WAL. Everything ran on a single cloud virtual machine that shares physical hardware with other tenants, with tables of up to one million rows, so absolute costs and crossover points will differ elsewhere. Disk performance turned out to matter. A first attempt at the cost experiment on the disk's original P6 tier ran out of burst capacity, and the same measurement slowed from 390 s to 714 s at equal CPU time. We stopped that attempt, kept it outside the reported results and reran the experiment at the P30 tier, where repeated measurements agreed closely. The `matrix` run used the P6 tier, but it reports only counts, which do not depend on disk speed. We also used a single hash function (`md5`) and a single decoding plugin (`pgoutput`); other plugins present unchanged TOAST columns differently.

### Reproducibility

Image digests and package versions are pinned, and every run records its configuration alongside its results. The counts from the sequential experiments should reproduce exactly. The `matrix` counts were in fact identical on a Windows development instance, under Docker on a laptop and on the cloud VM. Timings and the counts from the concurrent experiment should only be expected to reproduce in distribution.

## 7. Conclusion

We measured four change-detection strategies under conditions designed to break them. Timestamp detection and the two non-injective hash encodings each lost changes under at least one condition. The injective hash encoding and log-based CDC never lost a change, and CDC's only failure came from an applier that did not handle unchanged large values. Timestamp detection was the most fragile: it depends on commit-ordered stamps, and a lookback window helps only up to the longest transaction, at a cost that grows with the window and with sync frequency. An injective hash encoding removed the false "no change" results of the common encodings for about the same CPU as the sentinel approach. On cost, at one million rows a full reload was as fast as or faster than every incremental strategy except default-identity CDC once 30% of the table changed between runs, with the crossovers lying between 10% and 30%. All four hypotheses held, with two qualifications: the injective encoding's cost is negligible only relative to the sentinel encoding, and `REPLICA IDENTITY FULL` helps only consumers that read the old-row image.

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

Vassiliadis, P. (2009). A survey of extract–transform–load technology. *International Journal of Data Warehousing and Mining, 5*(3), 1–27. https://doi.org/10.4018/jdwm.2009070101
