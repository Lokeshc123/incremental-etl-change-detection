# When incremental change detection misses changes: a characterization on PostgreSQL

**Status: draft.** Method and threats to validity are written. The results sections hold no final numbers: the full grids have not been run under the pinned Docker Compose setup yet.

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

**Experiments.** `matrix` runs every condition against every strategy. `late_commit` sweeps the timestamp strategy over stamp expression, time spent in the transaction before the write, time the transaction stays open after the write, extraction interval and lookback. `cost` sweeps table size and churn for each strategy and records runtime, rows read and written, buffer traffic, CPU time and WAL volume. Definitions and grids are in `etl/run.py`; each run stores its parameters next to its results.

**Conditions.** Hard deletes; soft deletes; updates that leave the wide column untouched; two commits with an identical stamp and an extraction between them; a writer whose clock is 5 s ahead or behind; stamps written in a different order than they were assigned; a value moving between `a` and `b` where one of them is NULL; a value moving across the `a`/`b` boundary where the value contains the delimiter; and concurrent transactions that stay open after stamping while short transactions keep committing.

## 3. Results

Pending the Docker Compose runs. Planned content:

- 3.1 Which condition makes which strategy miss or misapply rows, and at what rate (RQ1, H2, H4).
- 3.2 Miss rate of timestamp detection against the gap between stamp and commit, extraction interval and lookback; the cost of the lookback (H1, RQ3).
- 3.3 Cost against table size and churn; the churn at which a full reload costs no more than hashing (RQ2, H3); cost of the injective encoding (H2); WAL volume by replica identity (H4).

Timestamp detection not seeing hard deletes is documented in prior work. It is measured here for completeness and is not a finding of this study.

## 4. Threats to validity

### Internal

- **Missed versus misapplied is inferred, not observed.** A wrong row is called misapplied when it carries the current source version's `updated_at` and was written after that version committed. A strategy that writes a wrong `updated_at` along with wrong data would be counted as missed. An earlier rule used commit order alone and counted a stale row as misapplied when a sync read the old version and committed after the change; runs made before that correction are marked as such.
- **Rows, not events.** A row changed several times and never picked up counts once. Rates divide rows left wrong by changes made, so they understate the share of change events lost when rows are changed repeatedly.
- **Only the final state is compared.** Rows that were stale for a while and correct after the last sync are not counted. The study says nothing about how long a target is behind.
- **Timing is not seeded.** The seed fixes the data and the order of changes. In the concurrent experiment, thread scheduling, sleep granularity and commit latency vary between runs and machines, so miss counts vary. Each cell is repeated and the spread is reported.
- **The late-commit result depends on the surrounding traffic.** The watermark moves past an open transaction only when another transaction with a later stamp commits first. The experiment supplies that traffic with one session committing every 10 ms. With no such traffic, the same open transactions cause no misses; with slower traffic, fewer.
- **One watermark design.** The watermark is the newest stamp seen and the filter is a strict `>`. A watermark taken from the extraction time, or a `>=` filter, behaves differently, in particular for identical stamps.
- **Clock skew and reordering are simulated** by offsetting the stamp expression in one database. Real clock drift between machines is not exercised.
- **CDC is applied from a client, row by row**, while the other strategies are single set-based SQL statements. Runtime comparisons across that boundary include client and round-trip overhead. Server CPU and client CPU are recorded separately.
- **CDC is read through the SQL interface** (`pg_logical_slot_get_binary_changes`), not the streaming replication protocol. Under `REPLICA IDENTITY FULL` the decoder fills an unchanged wide column from the old-row image; an applier that reads only the new-row image is not represented.
- **Source and target share one instance.** They compete for the same buffer cache, WAL and disk. WAL measured around a sync includes the sync's own writes to the target.
- **Parallel query is switched off** so that a statement's CPU time belongs to one server process. Scan-heavy strategies would finish sooner with it on.
- **Row and buffer counters are PostgreSQL's cumulative statistics.** Buffer reads are requests to the operating system, not physical disk reads. Autovacuum stays on and adds noise.
- **Hashing ignores `updated_at`.** An update that leaves every hashed column unchanged is counted as missed by the comparison. The generator produces one with probability of about 1e-7 per update.

### External

- **Synthetic data, one table shape.** Uniformly random updates over one table with one wide, incompressible column. Skewed access, many columns, many tables and compressible values are not covered.
- **Collision rates are conditional.** The NULL-shift and delimiter-shift updates are constructed. The study measures what each encoding does when such an update occurs, not how often such updates occur in real workloads.
- **One engine, one version, default configuration.** PostgreSQL 17.11 with default memory settings, a single node, container or laptop hardware, tables up to one million rows. Absolute costs and crossover points will differ elsewhere.
- **One hash function and one decoding plugin.** `md5` and `pgoutput`. Other output plugins present unchanged TOAST columns differently.

### Reproducibility

- Image digests and package versions are pinned and every run records its configuration. Counts in the sequential experiments should reproduce exactly; timings and the concurrent experiment's counts should reproduce in distribution only.

## 5. Related work, not part of the experiments

Consistent snapshot plus log interleaving (DBLog) addresses the initial-load problem that this study sidesteps by starting capture while no writer is active.
