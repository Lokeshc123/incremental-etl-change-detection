# When incremental change detection misses changes: a characterization on PostgreSQL

**Status:** method, results and threats to validity are written from the final runs. Related work is still a stub.

## 1. Questions

RQ1 to RQ3 and hypotheses H1 to H4 are stated in `README.md` and are not repeated here.

## 2. Method

**Setup.** One PostgreSQL 17.11 instance with `wal_level=logical` and `track_commit_timestamp=on`. A source table `src.items` and a target table `tgt.items` in the same database. Columns: a bigint key, two short nullable text columns (`a`, `b`), an integer, one text column of about 3 kB stored out of line (TOAST), a soft-delete flag, and `updated_at`. All data comes from a seeded generator (default seed 20260101).

**Strategies.** Each strategy is a function that brings the target up to date.

| Strategy | Variants | How it finds changes |
| --- | --- | --- |
| Full reload | none | Truncates the target and copies the source. Baseline and correctness oracle. |
| Row hashing | naive `concat_ws`, sentinel plus delimiter, injective `row(...)::text` | Hashes the data columns of every source row and rewrites rows whose stored hash differs. |
| Timestamp | source stamps with `now()` or `clock_timestamp()`; lookback window | Takes rows with `updated_at > watermark - lookback`; the watermark is the newest stamp seen. |
| Log-based CDC | `REPLICA IDENTITY DEFAULT` or `FULL`; naive or TOAST-aware applier | Reads `pgoutput` messages from a logical replication slot and applies them in commit order. |

**Correctness measure.** After a final sync, one SQL statement compares target and source at a single snapshot. A source row that is absent from the target, a target row that is absent from the source, and a row whose columns differ each count once. A differing row is *misapplied* if it carries the current source version's `updated_at` and was written after that version committed, and *missed* otherwise; commit times come from `pg_xact_commit_timestamp`.

**Experiments.** Definitions and grids are in `etl/run.py`; each run stores its parameters next to its results.

| Experiment | Workload | Grid |
| --- | --- | --- |
| `matrix` | 2,000 rows; 200 changes per step | 11 conditions × 11 strategy variants |
| `late_commit` | 2,000 rows; 200 updates in 40 transactions of 5, spread over 4 writers that hold each transaction open after the write; one session commits a one-row update every 10 ms throughout | stamp (`now()`, `clock_timestamp()`) × time in the transaction before the write (0, 0.5 s) × hold after the write (0.05, 0.2, 1 s) × sync interval (0.05, 0.5 s) × lookback (0, 0.5, 1, 2 times the nominal gap), 3 repeats; plus a 5 s hold with a 2 s lookback |
| `cost` | updates of distinct rows, leaving the wide column untouched | 10,000, 100,000 and 1,000,000 rows × churn 0.1%, 1%, 10%, 30%, 60%, 100% × 7 strategy variants, 3 repeats |

**Conditions.** Hard deletes; soft deletes; updates that leave the wide column untouched; two commits with an identical stamp and an extraction between them; a writer whose clock is 5 s ahead or behind; stamps written in a different order than they were assigned; a value moving between `a` and `b` where one of them is NULL; a value moving across the `a`/`b` boundary where the value contains the delimiter; and concurrent transactions that stay open after stamping while short transactions keep committing.

**Environment.** All reported runs used Docker Compose with the pinned images on one Azure `Standard_D4s_v5` virtual machine: 4 vCPUs (Intel Xeon Platinum 8370C), 16 GB RAM, Ubuntu 24.04, Docker 29.1.3, a 64 GiB Premium SSD at the P30 performance tier, Python 3.11.9 and psycopg 3.3.6. Raw results are in `results/raw/`: `20261002T170614Z_matrix`, `20261002T195551Z_late_commit` and `20261002T203510Z_cost`. `python -m etl.report` regenerates every table and figure below from those folders.

## 3. Results

### 3.1 Which condition breaks which strategy (RQ1, H2, H4)

Rows left wrong after the final sync:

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

"CDC, other three" is default identity with the TOAST-aware applier, and full identity with either applier. In `long_tx` the CDC count includes the background session's row.

- **Hashing (H2).** The naive encoding missed every NULL shift (200 of 200) and the delimiter shifts whose value held its own delimiter `|` (80 of 156). The sentinel encoding missed the delimiter shifts that held `-` (76 of 156) and no NULL shift. The injective encoding missed nothing under any condition. The split between 80 and 76 follows from the generator writing `-` and `|` equally often.
- **Timestamp.** Without a lookback, both stamp expressions missed every change whose stamp was not later than the watermark when it became visible. That covers the second of two commits with the same stamp (200 of 400), all changes from the writer whose clock was behind, all changes from the correct writer after one whose clock was ahead (200 of 400 each), the later batches of out-of-order stamps (377 rows of 600 changes; rows changed in more than one batch count once), and every change in a held-open transaction (200 of 200). A 10 s lookback removed all of these, because every gap in this experiment was 5 s or less. Hard deletes were missed with or without a lookback; this is documented in prior work and is reported here only for completeness.
- **CDC (H4).** No CDC variant missed a committed insert, update or delete under any condition. The only CDC failure is the naive applier under `REPLICA IDENTITY DEFAULT`, which wrote NULL into the wide column of every row whose last change was an update or soft delete. Under `FULL` the same naive applier was correct, because the decoder takes the untouched value from the old-row image; `pgoutput` still marks that column as unchanged in the new-row image.
- **Full reload** was correct under every condition.

### 3.2 Late commits and the lookback window (H1, RQ3)

![Rows missed against lookback, for three hold times](figures/late_commit_lookback.svg)

*Figure 1. Timestamp detection with `clock_timestamp()`, no time in the transaction before the write, sync every 0.05 s. Mean of 3 repeats; the full grid is in Table 1.*

**Table 1.** Rows missed out of 200 (min–max over 3 repeats). The nominal gap is the hold time, plus the time before the write for `now()`.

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

- **The measured gap matched the design.** The largest observed (commit time − stamp) was within 0.01 s of the nominal gap in every cell.
- **Misses rise with the gap.** With syncs every 0.5 s and no lookback, `clock_timestamp()` lost 15–20 changes at a 0.05 s gap, 80 at 0.2 s and all 200 at 1 s.
- **Misses rise with sync frequency.** At a 0.05 s gap, syncing every 0.05 s lost 170–188 changes; syncing every 0.5 s lost 15–20.
- **`now()` stretches the gap to the whole transaction.** With 0.5 s spent in the transaction before the write, `now()` lost all 200 changes in all six settings without a lookback. `clock_timestamp()` lost between 15 and 200 in the same settings. With no time before the write the two stamps behaved alike, as their gaps were equal.
- **A lookback of the largest gap is close to sufficient, and twice the gap was sufficient.** Half the gap still lost between 5 and 200 changes. One times the gap lost nothing in 22 of 24 settings; the other two lost up to 5 changes in some repeats. Twice the gap lost nothing in any setting or repeat.
- **No fixed window covers an unbounded transaction.** With transactions held open for 5 s and a 2 s lookback, all 200 changes were lost in each of the 3 repeats.

**Table 2.** What the lookback costs: rows written to the target over a run, mean of 3 repeats (`clock_timestamp()`, no time before the write). The run makes 200 changes in held transactions plus the background session's updates of one row.

| Hold (s) | Sync interval (s) | No lookback | 1 × gap | 2 × gap |
| --- | --- | --- | --- | --- |
| 0.05 | 0.05 | 33 | 2,355 | 4,298 |
| 0.05 | 0.5 | 184 | 2,061 | 4,000 |
| 0.2 | 0.05 | 42 | 4,257 | 6,888 |
| 0.2 | 0.5 | 125 | 4,163 | 4,223 |
| 1 | 0.05 | 206 | 14,404 | 29,760 |
| 1 | 0.5 | 22 | 6,214 | 10,231 |

The lookback makes every sync re-read and rewrite the rows stamped inside the window, so its cost grows with the window, the change rate and the number of syncs. At a 1 s gap with syncs every 0.05 s, a window of one gap wrote about 70 times as many rows as no window, and a window of two gaps about 145 times.

### 3.3 Cost against table size and churn (RQ2, H3, and the cost side of H2 and H4)

All 21 end-of-run correctness checks in this experiment were clean.

![Median seconds per sync against churn at one million rows](figures/cost_1m.svg)

*Figure 2. One million rows, median of 3 repeats, both axes logarithmic. Hashing is shown with the injective encoding; the other two encodings are within 15% of it from 30% churn upwards (Table 3).*

**Table 3.** Median seconds per sync, 1,000,000 rows.

| Churn | Full reload | Hash, naive | Hash, sentinel | Hash, injective | Timestamp | CDC, default | CDC, full |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 0.1% | 74 | 11 | 22 | 23 | 0.11 | 0.13 | 0.26 |
| 1% | 67 | 12 | 24 | 26 | 1.03 | 0.41 | 1.81 |
| 10% | 71 | 32 | 45 | 66 | 25 | 3.72 | 31 |
| 30% | 74 | 115 | 108 | 122 | 76 | 11 | 158 |
| 60% | 75 | 247 | 241 | 264 | 198 | 22 | 361 |
| 100% | 76 | 431 | 435 | 446 | 431 | 37 | 632 |

**Table 4.** The churn interval in which each strategy first takes at least as long as a full reload. "Never" means it stayed cheaper up to 100% churn.

| Rows | Hash, naive | Hash, sentinel | Hash, injective | Timestamp | CDC, default | CDC, full |
| --- | --- | --- | --- | --- | --- | --- |
| 10,000 | 30%–60% | 30%–60% | 1%–10% | 60%–100% | never | 30%–60% |
| 100,000 | 30%–60% | 30%–60% | 30%–60% | 30%–60% | never | 30%–60% |
| 1,000,000 | 10%–30% | 10%–30% | 10%–30% | 10%–30% | never | 10%–30% |

At 10,000 rows every sync takes under 1.5 s and the differences are close to run-to-run noise; the 1%–10% entry for the injective hash rests on 0.47 s against 0.46 s.

**Table 5.** Server CPU seconds per sync at 0.1% churn, which is almost entirely the cost of hashing the table.

| Rows | Naive | Sentinel | Injective |
| --- | --- | --- | --- |
| 10,000 | 0.18 | 0.18 | 0.41 |
| 100,000 | 1.03 | 2.05 | 2.22 |
| 1,000,000 | 10.48 | 21.53 | 22.59 |

**Table 6.** WAL written by the source's update workload per updated row (median over cells with churn of 10% or more). Only the `cdc_full_aware` runs had the source table at `REPLICA IDENTITY FULL`.

| Replica identity | WAL bytes per update |
| --- | --- |
| `DEFAULT` (six strategy runs) | 347 to 535 |
| `FULL` | 3,680 |

- **A full reload costs the same at any churn.** 67–76 s at one million rows, 4.8–8.0 s at 100,000 and 0.45–0.48 s at 10,000.
- **Hashing has a floor set by table size (H3).** At 0.1% churn, going from 100,000 to 1,000,000 rows multiplied hashing's CPU time by 10 to 10.5 for every encoding (Table 5). Above that floor its cost rises with churn, because each changed row is rewritten.
- **Above the crossover, hashing is far more expensive than a full reload.** At one million rows it overtook the full reload between 10% and 30% churn. At 100% churn it took 431–446 s against 76 s, between 5.7 and 5.9 times as long. Rewriting changed rows one at a time with an upsert costs much more per row than reloading a truncated table. H3 predicted "as cheap or cheaper" above the crossover; the measured gap is wider.
- **Timestamp and CDC costs follow churn.** Timestamp detection went from 0.11 s to 431 s across the churn range and crossed the full reload between 10% and 30% (76 s against 74 s at 30%). CDC under `DEFAULT` stayed below the full reload at every churn (37 s at 100%). CDC under `FULL` was the slowest strategy at high churn (632 s at 100%).
- **The injective encoding costs about the same as the sentinel encoding, and about twice the naive one (H2).** At one million rows: 22.6 against 21.5 CPU seconds for the sentinel and 10.5 for the naive encoding. Relative to the common sentinel fix, the extra cost is about 5%.
- **`REPLICA IDENTITY FULL` multiplies the source's WAL (H4).** About 3,680 bytes per update against 347–535 under `DEFAULT`, roughly 7 to 10.6 times as much, because the whole old row, wide column included, is logged.
- **The first CDC sync after setup is slow.** At one million rows it took 34–37 s instead of under a second, because the slot had to read past the WAL written by the initial snapshot copy. It is the first repeat at 0.1% churn in Table 3's source data and does not change the medians shown.

## 4. Summary against the hypotheses

| Hypothesis | Outcome | Evidence |
| --- | --- | --- |
| H1, late commit | Supported | Misses rose with the gap and with sync frequency; `now()` lost every change once time was spent before the write; one times the largest gap removed misses in 22 of 24 settings and twice the gap in all; a 5 s transaction defeated a 2 s window in every repeat (3.2). |
| H2, non-injective encodings | Supported for correctness; cost claim holds against the sentinel encoding only | NULL shifts fooled only the naive encoding, delimiter shifts the naive and sentinel encodings, and the injective encoding was never fooled (3.1). It costs about 5% more CPU than the sentinel encoding and about twice the naive one (Table 5). |
| H3, cost crossover | Supported | Hashing's floor scales with table size; at one million rows it overtook the full reload between 10% and 30% churn, and ran 5.7–5.9 times longer at 100% (3.3). |
| H4, CDC | Supported | No CDC variant missed a committed change. The naive applier under `DEFAULT` misapplied every updated row; under `FULL` the old-row image supplied the value. `FULL` wrote roughly 7 to 10.6 times the WAL per update (3.1, Table 6). |

## 5. Threats to validity

### Internal

- **Missed versus misapplied is inferred, not observed.** A wrong row is called misapplied when it carries the current source version's `updated_at` and was written after that version committed. A strategy that writes a wrong `updated_at` along with wrong data would be counted as missed. An earlier rule used commit order alone and counted a stale row as misapplied when a sync read the old version and committed after the change. The first `late_commit` run was affected in 25 of 291 rows; it is kept with a note and superseded by the run reported here. The `matrix` run predates the correction too, but its only misapplied rows come from the naive CDC applier, which writes the current version's `updated_at` after that version commits, so both rules give the same label.
- **Rows, not events.** A row changed several times and never picked up counts once. Rates divide rows left wrong by changes made, so they understate the share of change events lost when rows are changed repeatedly.
- **Only the final state is compared.** Rows that were stale for a while and correct after the last sync are not counted. The study says nothing about how long a target is behind.
- **Timing is not seeded.** The seed fixes the data and the order of changes. In the concurrent experiment, thread scheduling, sleep granularity and commit latency vary between runs and machines, so miss counts vary. Each cell is repeated and the spread is reported.
- **The late-commit result depends on the surrounding traffic.** The watermark moves past an open transaction only when another transaction with a later stamp commits first. The experiment supplies that traffic with one session committing every 10 ms. With no such traffic, the same open transactions cause no misses; with slower traffic, fewer.
- **One watermark design.** The watermark is the newest stamp seen and the filter is a strict `>`. A watermark taken from the extraction time, or a `>=` filter, behaves differently, in particular for identical stamps.
- **Clock skew and reordering are simulated** by offsetting the stamp expression in one database. Real clock drift between machines is not exercised.
- **The strategies do different amounts of writing for the same update.** Hashing and timestamp detection rewrite the whole row, wide column included. The TOAST-aware CDC applier writes only the columns the event carries, so under `DEFAULT` it never rewrites the untouched wide column. Part of CDC's cost advantage in Table 3 comes from that difference.
- **CDC is applied from a client, row by row**, while the other strategies are single set-based SQL statements. Runtime comparisons across that boundary include client and round-trip overhead. Server CPU and client CPU are recorded separately.
- **CDC is read through the SQL interface** (`pg_logical_slot_get_binary_changes`), not the streaming replication protocol. Under `REPLICA IDENTITY FULL` the decoder fills an unchanged wide column from the old-row image; an applier that reads only the new-row image is not represented.
- **Source and target share one instance.** They compete for the same buffer cache, WAL and disk. WAL measured around a sync includes the sync's own writes to the target.
- **Parallel query is switched off** so that a statement's CPU time belongs to one server process. Scan-heavy strategies would finish sooner with it on.
- **Row and buffer counters are PostgreSQL's cumulative statistics.** Buffer reads are requests to the operating system, not physical disk reads. Autovacuum stays on and adds noise.
- **Hashing ignores `updated_at`.** An update that leaves every hashed column unchanged is counted as missed by the comparison. The generator produces one with probability of about 1e-7 per update.

### External

- **Synthetic data, one table shape.** Uniformly random updates over one table with one wide, incompressible column. Skewed access, many columns, many tables and compressible values are not covered.
- **Collision rates are conditional.** The NULL-shift and delimiter-shift updates are constructed. The study measures what each encoding does when such an update occurs, not how often such updates occur in real workloads.
- **One engine, one version, default configuration.** PostgreSQL 17.11 with default settings, including a 1 GB `max_wal_size`, which makes checkpoints frequent under the heavy cost cells and adds full-page images to the WAL. A single node and tables up to one million rows. Absolute costs and crossover points will differ elsewhere.
- **One cloud machine.** The VM shares physical hardware with other tenants, and its disk performance is set by Azure's tier limits. A first attempt at the cost experiment on the disk's original P6 tier ran out of burst capacity: the same measurement slowed from 390 s to 714 s at equal CPU time. That attempt was stopped, kept outside the reported results, and rerun at the P30 tier, where repeats agreed closely. The `matrix` run used the P6 tier; it reports counts only, which do not depend on disk speed.
- **One hash function and one decoding plugin.** `md5` and `pgoutput`. Other output plugins present unchanged TOAST columns differently.

### Reproducibility

- Image digests and package versions are pinned and every run records its configuration. Counts in the sequential experiments should reproduce exactly; the `matrix` counts were identical on a Windows development instance, under Docker on a laptop and on the VM. Timings and the concurrent experiment's counts should reproduce in distribution only.

## 6. Related work, not part of the experiments

Consistent snapshot plus log interleaving (DBLog) addresses the initial-load problem that this study sidesteps by starting capture while no writer is active.
