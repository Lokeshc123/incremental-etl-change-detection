# When incremental ETL change detection silently misses changes

A systematic, reproducible characterization of how often four change-detection strategies (full reload, row hashing, timestamp detection and log-based CDC) silently miss or misapply changes on PostgreSQL 17.11, and what each fix costs.

**Author:** Lokesh Chauhan · **Contact:** [lokeshchauhan629@gmail.com](mailto:lokeshchauhan629@gmail.com) · **Full write-up:** [REPORT.md](REPORT.md)

The failure mechanisms were already documented by practitioners. This study measures how often they cause silent errors and what each fix costs, on seeded synthetic data with every run kept.

## Key findings

- **Late commits defeat timestamp detection, and a window of twice the stamp-to-commit gap closed the hole in every run (H1: supported).** Without a lookback, timestamp detection missed 11,375 of 14,400 changes in held-open transactions across a 24-setting grid (79.0%, 95% CI 78.3% to 79.7%). A window equal to the gap still missed 10 of 14,400 (in 2 of 72 runs). Twice the gap missed 0 of 14,400 (95% upper bound 0.021% per change, 4.2% per run). A transaction held open for 5 s beat a 2 s window in 3 of 3 runs. [Report §4.2](REPORT.md#42-late-commits-and-the-size-of-the-lookback-window-h1-rq3)
- **Common hash encodings report "no change" for rows that changed; an injective one did not (H2: partly supported).** The naive `concat_ws` encoding missed 200 of 200 NULL shifts (95% CI 98.1% to 100%). The dbt-style sentinel encoding missed 76 of 156 delimiter shifts (48.7%, 95% CI 41.0% to 56.5%). The injective `row(...)::text` encoding left 0 of 3,556 changes wrong (95% upper bound 0.084%). Its CPU cost at 1M rows was 22.59 s against 21.53 s for the sentinel encoding (median of 3 runs each; the ranges of the runs do not overlap), but 2.3 times the sentinel's at 10,000 rows, so "negligible cost" holds only for the larger tables. [Report §4.1](REPORT.md#41-which-conditions-break-which-strategy-rq1-h2-h4), [§4.3](REPORT.md#43-cost-against-table-size-and-churn-rq2-h3-and-the-cost-side-of-h2-and-h4)
- **On our test VM at 1M rows, a full reload caught up with hashing and timestamp detection between 10% and 30% churn (H3: partly supported).** At 30% churn hashing took 108 to 122 s (medians of the three encodings) against 74 s for a full reload (range of 3 runs: 74 to 75 s). Timestamp detection was level with it (76 s, range 75 to 82 s). The crossover moved to lower churn as the table grew: 30% to 60% at 100,000 rows. Contrary to H3, hashing cost also grew with churn, from 11 s to 431 s. These are measured values for one machine and one table shape, not general constants. [Report §4.3](REPORT.md#43-cost-against-table-size-and-churn-rq2-h3-and-the-cost-side-of-h2-and-h4)
- **A parameter-free model predicts the late-commit misses (added Dec 2026).** P(miss) = clamp((gap − lookback) / sync period, 0, 1). On 200 new runs built to fall between 0% and 100%, it predicted all 40 settings with a mean absolute error of 1.7 percentage points (largest 6.3), and every prediction fell inside the measured range of its runs. [Report §4.5](REPORT.md#45-a-model-of-the-exposure-window-h1-rq3-added-december-2026)
- **With heavy-tailed transactions no window is safe; a snapshot-xmin watermark missed nothing (added Dec 2026).** Under Pareto hold times, a 4 s lookback still missed 5 of 2,000 changes while rewriting about 25,000 rows per run; the snapshot-xmin watermark (the PostgreSQL counterpart of SQL Server's `MIN_ACTIVE_ROWVERSION`) missed 0 of 2,000 (95% upper bound 0.15%) and rewrote about 1,000. A cursor on the largest row `xmin` seen, without the snapshot, missed 905 of 2,000. [Report §4.6](REPORT.md#46-unbounded-transactions-and-a-snapshot-xmin-watermark-h1-rq3-stretch-added-december-2026)
- **Log-based CDC missed nothing; the naive applier corrupted unchanged large values (H4: partly supported).** All four CDC variants missed 0 of 3,556 committed changes each (95% upper bound 0.084%). Under `REPLICA IDENTITY DEFAULT`, the naive applier wrote NULL over 193 of 200 updates that left the TOASTed column unchanged (96.5%, 95% CI 93.0% to 98.3%). `REPLICA IDENTITY FULL` cost 3,680 bytes of WAL per update against 347 to 535 under `DEFAULT` (medians, n = 36 runs each). H4 is only partly supported. Under `FULL` the naive applier was correct in our runs only because our decoder fills an unchanged column from the old-row image. `pgoutput` still flags the column as unchanged in the new-row image, so a consumer that reads only the new-row image would write wrong values. That case was not measured separately. [Report §4.1](REPORT.md#41-which-conditions-break-which-strategy-rq1-h2-h4), [§4.4](REPORT.md#44-cdc-cost-in-strategy-level-units-h4)

Rows left wrong (missed or misapplied) after the final sync, per change applied (one seeded run per cell; [Report Table 1b](REPORT.md#41-which-conditions-break-which-strategy-rq1-h2-h4) has 95% intervals). A 0% cell with n = 200 has a 95% upper bound of 1.5%.

<!-- generated:readme_matrix -->
| Strategy | `null_shift` | `delim_shift` | `same_timestamp` | `clock_skew_behind` | `long_tx` | `unchanged_toast` |
| --- | --- | --- | --- | --- | --- | --- |
| Hash, naive `concat_ws` | 100% (200/200) | 51.3% (80/156) | 0% (0/400) | 0% (0/400) | 0% (0/200) | 0% (0/200) |
| Hash, sentinel (dbt-style) | 0% (0/200) | 48.7% (76/156) | 0% (0/400) | 0% (0/400) | 0% (0/200) | 0% (0/200) |
| Hash, injective | 0% (0/200) | 0% (0/156) | 0% (0/400) | 0% (0/400) | 0% (0/200) | 0% (0/200) |
| Timestamp, `clock_timestamp()` | 0% (0/200) | 0% (0/156) | 50.0% (200/400) | 50.0% (200/400) | 100% (200/200) | 0% (0/200) |
| Timestamp, 10 s lookback | 0% (0/200) | 0% (0/156) | 0% (0/400) | 0% (0/400) | 0% (0/200) | 0% (0/200) |
| CDC, `DEFAULT`, naive applier | 100% (200/200) | 100% (156/156) | 94.5% (378/400) | 94.5% (378/400) | 201/200 † | 96.5% (193/200) |
| CDC, `DEFAULT`, TOAST-aware applier | 0% (0/200) | 0% (0/156) | 0% (0/400) | 0% (0/400) | 0% (0/200) | 0% (0/200) |
<!-- /generated -->

† 201 rows: the count includes the one row the background session updates, so no rate is given.

Every failure in the "CDC, `DEFAULT`, naive applier" row has the same cause: the updates in those conditions leave the TOASTed column unchanged, and the naive applier writes NULL over it.

![Median seconds per sync against churn at 1,000,000 rows, for five strategies](figures/cost_1m_readme.png)

*Medians of 3 runs; ranges in [Report Table 4](REPORT.md#43-cost-against-table-size-and-churn-rq2-h3-and-the-cost-side-of-h2-and-h4) and Figure 2. Full reload is flat; every other strategy except default-identity CDC crosses it between 10% and 30% churn. CDC times come from a row-by-row Python applier and are upper bounds for the strategy ([Report §4.4](REPORT.md#44-cdc-cost-in-strategy-level-units-h4)).*

## Reproduce

```
docker compose run --rm --build runner
```

This one command builds the runner image, starts PostgreSQL 17.11 (pinned by digest) with `wal_level=logical` and `track_commit_timestamp=on`, and runs all three experiments at full size. Each run writes to a new `results/raw/<UTC timestamp>_<experiment>/` folder with `config.json` (seed, parameters, versions, server settings) and `results.jsonl`. A run never writes into an existing folder.

- **Hardware for the reported runs:** one Azure `Standard_D4s_v5` VM (4 vCPUs, 16 GB RAM) with a Premium SSD at the P30 tier, recorded manually in [results/ENVIRONMENT.md](results/ENVIRONMENT.md).
- **Total runtime:** not recorded. The 1M-row grid needs a disk with sustained write throughput; a burst-limited disk slowed it badly (see the threats to validity on disk throttling).

Regenerate the report's tables, the README table and the figures from the committed raw results, without running any experiment:

```
python -m etl.report                                              # with requirements.txt installed
docker compose run --rm --no-deps -v .:/app runner python -m etl.report   # or in the runner image
```

Other commands:

```
docker compose run --rm runner python -m etl.run --quick              # small grids: smoke-test the harness
docker compose run --rm runner python -m etl.run matrix late_commit   # chosen experiments
docker compose run --rm runner python -m unittest discover -s tests   # test suite
```

The report uses `results/raw/20261002T170614Z_matrix`, `20261002T195551Z_late_commit` and `20261002T203510Z_cost`. The other committed folders are earlier runs: a laptop `matrix` under Docker Desktop, and a `late_commit` made before a fix to the missed/misapplied classification (see its `NOTE.md` and the threats to validity).

### Without Docker (development only)

Measurements for the write-up must come from the Docker Compose setup. For development, any PostgreSQL 17.11 with the two settings above works; point `DATABASE_URL` at it. The default `DATABASE_URL` is a throwaway instance on port 5433 created from a local PostgreSQL install:

```
initdb -D .pgdata -U postgres -A trust -E UTF8 --locale=C
# append to .pgdata/postgresql.conf:  port = 5433 / wal_level = logical / track_commit_timestamp = on
pg_ctl -D .pgdata -l .pgdata/server.log start
python -m venv .venv && .venv/Scripts/pip install -r requirements.txt
.venv/Scripts/python -m unittest discover -v -s tests
.venv/Scripts/python -m etl.run --quick
```

## Repo map

- `REPORT.md`: the full write-up (method, results, threats to validity, future work).
- `docs/research-summary.md`: one-page summary ([PDF](docs/Lokesh_Chauhan_Research_Summary.pdf)).
- `etl/`: generator (`gen.py`), strategies (`strategies.py`, `cdc.py`), correctness comparison (`compare.py`), experiment runner (`run.py`), tables and figures (`report.py`).
- `tests/`: unit and integration tests (integration tests need PostgreSQL).
- `results/raw/`: raw results, one folder per run, never overwritten.
- `results/incomplete/20261002T174717Z_cost/`: a stopped run, kept only as evidence for the disk-throttling threat.
- `results/ENVIRONMENT.md`: the VM hardware, recorded manually.
- `figures/`: PNG figures generated by `etl/report.py`.
- `notes/literature.md`: reading notes on related work.
- `docker-compose.yml`, `Dockerfile`, `requirements.txt`: pinned environment.
- `CITATION.cff`, `LICENSE`: how to cite; MIT licence.

## Experiments

| Experiment | Answers | What it does |
| --- | --- | --- |
| `matrix` | RQ1, H2, H4 | Every condition against every strategy; counts missed and misapplied rows after a final sync. |
| `late_commit` | H1, RQ3 | Timestamp detection while transactions stay open after stamping; sweeps stamp expression, time before the write, hold time, extraction interval and lookback. |
| `cost` | RQ2, H3, cost side of H2 and H4 | Table size by churn by strategy; runtime, rows read and written, buffer traffic, CPU time, WAL volume. |
| `miss_model` | H1, RQ3 (Dec 2026) | Out-of-sample test of the miss-rate model: hold by sync interval by lookback, 5 runs each, measured gap per row. |
| `unbounded`, `unbounded_max_xmin` | H1, RQ3 stretch (Dec 2026) | Heavy-tailed and idle transactions against lookback windows, the snapshot-xmin watermark and a max-xmin cursor. |
| `matrix_xmin` | RQ3 stretch (Dec 2026) | The `matrix` conditions for the snapshot-xmin watermark. |

`python -m etl.model` regenerates [docs/miss-model-results.md](docs/miss-model-results.md) and its two figures from the December runs. Those runs were made on PostgreSQL 16.15 in a 2-vCPU sandbox, not on the pinned Docker setup; rerun them there with `docker compose run --rm --build runner python -m etl.run miss_model unbounded unbounded_max_xmin matrix_xmin`.

Conditions in `matrix`: `baseline`, `hard_delete`, `soft_delete`, `unchanged_toast`, `same_timestamp`, `clock_skew_ahead`, `clock_skew_behind`, `out_of_order`, `null_shift`, `delim_shift`, `long_tx`. Their definitions are in `etl/run.py`. The snapshot-xmin watermark is `strategies.xmin_sync`; `matrix_xmin` runs it through these conditions.

## Design decisions that shape the measurements


- **Layout.** `src.items` and `tgt.items` live in one database. Columns: `id`, `a`, `b` (short nullable text), `amount`, `big` (about 3 kB of text, stored out of line), `is_deleted`, `updated_at`.
- **Correctness comparison** (`etl/compare.py`). One statement diffs target against source at one snapshot. A wrong target row counts as *misapplied* if it carries the current source version's `updated_at` and was written after that version committed (the strategy saw the change and wrote the wrong thing), otherwise as *missed*. Counts are rows left wrong at comparison time, not change events.
- **Row hashing** hashes the data columns but not `updated_at`: hashing the timestamp would hide every encoding collision. The stored hash is compared, so the target is not re-read in full. An update that leaves every hashed column as it was is therefore invisible to hashing; the target keeps the old `updated_at` and the comparison counts the row as missed. The generator produces such an update with probability of about 1e-7.
- **Timestamp detection** takes rows with `updated_at > watermark - lookback` and moves the watermark to the newest stamp seen. The source has an index on `updated_at`.
- **CDC** reads `pgoutput` messages from a logical replication slot through SQL and applies them one row at a time from Python, while the other strategies are single set-based SQL statements. Runtime comparisons across that boundary include client overhead.

## Research questions and hypotheses (written before the experiments were run)

### Research questions

**RQ1:** Under which source conditions (long-running concurrent transactions, same-timestamp updates, clock skew, soft deletes, NULL-valued and delimiter-bearing columns, large TOASTed columns) do timestamp detection, row hashing and log-based CDC silently miss or misapply changes, and how often?

**RQ2:** How does each strategy's cost scale with table size and churn rate, and where does incremental loading stop beating a full reload?

**RQ3:** For timestamp detection, how large a lookback window eliminates missed changes, and what does it cost? (Stretch: compare with a snapshot-xmin watermark.)

### Hypotheses

**H1 (late commit):** A change is missed when the extractor's watermark passes the row's timestamp before the row commits. The exposure window is (commit time − stamp time). `now()` returns the transaction start time, so it stretches that window to the whole transaction; `clock_timestamp()` narrows it but doesn't close it. The miss rate rises with (commit − stamp) and with extraction frequency. It falls to zero once the lookback window is at least the largest (commit − stamp) observed. No fixed window is safe when transaction duration is unbounded (idle-in-transaction).

**H2 (non-injective hash encoding):** Encodings that are not injective give false "no change" results. Two cases:
- `concat_ws` skips NULLs: `concat_ws('|','a',NULL) = concat_ws('|',NULL,'a') = 'a'` (NULL shift).
- Delimiter in data: the common fix (`coalesce(x, sentinel)` joined with `'-'`) still collides, e.g. `('a-b','c')` and `('a','b-c')` both become `a-b-c`.
An injective encoding (e.g. `row(...)::text` or length-prefixed fields) removes both at negligible cost.

**H3 (cost crossover):** Hashing reads the whole table every run, so its cost scales with table size, not churn. Its only saving over a full reload is in writes. Above a measurable churn rate, a full reload is as cheap or cheaper. Timestamp and CDC costs scale with churn.

**H4 (CDC):** Log-based CDC misses no committed insert, update or delete under any tested condition. Under `REPLICA IDENTITY DEFAULT`, updates that leave a TOASTed column unchanged arrive without that column's value, so an applier that treats events as full rows writes wrong values. `REPLICA IDENTITY FULL` removes this failure at a measurable cost in WAL volume.

**Exploratory (no hypothesis):** same-timestamp updates, clock skew, out-of-order writes, soft deletes.

## Not claims of this project

- "Timestamp detection misses hard deletes" is already known from prior work. We measure it but don't present it as a finding.
- Consistent snapshot + log interleaving (DBLog) is related work only, not an experiment.

## Related work

Section 2 of [REPORT.md](REPORT.md#2-background-and-related-work) places the study in the literature on snapshot differentials, ETL change capture and log-based CDC, and in practitioner sources (dbt-utils, Data Vault 2.0, Debezium). Reading notes are in [notes/literature.md](notes/literature.md).

## How to cite

Citation metadata is in [CITATION.cff](CITATION.cff); GitHub's "Cite this repository" button reads it.

## License

MIT, see [LICENSE](LICENSE).
