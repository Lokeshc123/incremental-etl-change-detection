# incremental-etl-change-detection

An independent empirical study: a systematic, reproducible characterization of when incremental ETL change-detection strategies silently miss or misapply changes, and what each strategy costs. PostgreSQL only. Synthetic data only, from a seeded generator.

## Status / TODO

Build order (see `CLAUDE.md`). Tick a step when its tests pass.

- [x] 1. Docker Compose + PostgreSQL (`wal_level=logical`)
- [x] 2. Seeded synthetic data generator
- [x] 3. Full reload + correctness comparison
- [x] 4. Row hashing (three encodings)
- [x] 5. Timestamp detection (stamping and lookback variants). The stretch snapshot-xmin watermark is not built.
- [x] 6. Log-based CDC
- [x] 7. Experiment runner, then the adversarial conditions
- [x] Run the full grids under Docker Compose (Azure `Standard_D4s_v5`, P30 disk; see `REPORT.md` §2)
- [ ] Write-up, including threats to validity (mandatory). `REPORT.md` has method, results, hypothesis summary and threats; related work is still a stub.

Open items:

- H4 was reworded after measurement. With `pgoutput`, the new-row image marks an untouched TOASTed column as unchanged under `REPLICA IDENTITY FULL` as well as `DEFAULT`; under `FULL` the value is in the old-row image. `etl/cdc.py` fills it from there at decode time, which is why the naive applier is correct under `FULL`. An applier that reads only the new-row image is not one of the tested variants.
- The report uses `results/raw/20261002T170614Z_matrix`, `20261002T195551Z_late_commit` and `20261002T203510Z_cost`. The other folders are earlier runs: a laptop `matrix` under Docker Desktop, and a `late_commit` made before the classification fix (see its `NOTE.md`). `python -m etl.report` regenerates the report's tables and the SVGs in `figures/`.
- The default `cost` grid goes up to 1,000,000 rows (about 3.3 GB each for source and target) and needs a disk that sustains well over 50 MB/s of writes; see the threats to validity on disk throttling.
- Raw results under `results/raw/` are committed, except `--quick` smoke runs. Runs made on the Windows dev instance are kept in `results/dev/`, which is not committed and not for the write-up.

## Run

```
docker compose run --rm --build runner
```

This builds the runner image, starts PostgreSQL 17.11 with `wal_level=logical` and `track_commit_timestamp=on`, and runs every experiment at full size. Image digests and Python package versions are pinned in `docker-compose.yml`, `Dockerfile` and `requirements.txt`.

```
docker compose run --rm runner python -m etl.run --quick              # small grids: smoke-test the harness
docker compose run --rm runner python -m etl.run matrix late_commit   # chosen experiments
docker compose run --rm runner python -m unittest discover -s tests   # test suite (about 80 s)
```

Each run creates `results/raw/<UTC timestamp>_<experiment>/` with `config.json` (parameters, seed, versions, server settings) and `results.jsonl` (one measurement per line). A run never writes into an existing directory.

| Experiment | Answers | What it does |
| --- | --- | --- |
| `matrix` | RQ1, H2, H4 | Every condition against every strategy; counts missed and misapplied rows after a final sync. |
| `late_commit` | H1, RQ3 | Timestamp detection while transactions stay open after stamping; sweeps stamp expression, time before the write, hold time, extraction interval and lookback. |
| `cost` | RQ2, H3, cost side of H2 and H4 | Table size by churn by strategy; runtime, rows read and written, buffer traffic, CPU time, WAL volume. |

Conditions in `matrix`: `baseline`, `hard_delete`, `soft_delete`, `unchanged_toast`, `same_timestamp`, `clock_skew_ahead`, `clock_skew_behind`, `out_of_order`, `null_shift`, `delim_shift`, `long_tx`. Their definitions are in `etl/run.py`.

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

## Design decisions that shape the measurements

These belong in the write-up (method and threats to validity).

- **Layout.** `src.items` and `tgt.items` live in one database. Columns: `id`, `a`, `b` (short nullable text), `amount`, `big` (about 3 kB of text, stored out of line), `is_deleted`, `updated_at`.
- **Correctness comparison** (`etl/compare.py`). One statement diffs target against source at one snapshot. A wrong target row counts as *misapplied* if it carries the current source version's `updated_at` and was written after that version committed (the strategy saw the change and wrote the wrong thing), otherwise as *missed*. Counts are rows left wrong at comparison time, not change events.
- **Row hashing** hashes the data columns but not `updated_at`: hashing the timestamp would hide every encoding collision. The stored hash is compared, so the target is not re-read in full. An update that leaves every hashed column as it was is therefore invisible to hashing; the target keeps the old `updated_at` and the comparison counts the row as missed. The generator produces such an update with probability of about 1e-7.
- **Timestamp detection** takes rows with `updated_at > watermark - lookback` and moves the watermark to the newest stamp seen. The source has an index on `updated_at`.
- **CDC** reads `pgoutput` messages from a logical replication slot through SQL and applies them one row at a time from Python, while the other strategies are single set-based SQL statements. Runtime comparisons across that boundary include client overhead.

## Research questions

**RQ1:** Under which source conditions (long-running concurrent transactions, same-timestamp updates, clock skew, soft deletes, NULL-valued and delimiter-bearing columns, large TOASTed columns) do timestamp detection, row hashing and log-based CDC silently miss or misapply changes, and how often?

**RQ2:** How does each strategy's cost scale with table size and churn rate, and where does incremental loading stop beating a full reload?

**RQ3:** For timestamp detection, how large a lookback window eliminates missed changes, and what does it cost? (Stretch: compare with a snapshot-xmin watermark.)

## Hypotheses

**H1 (late commit):** A change is missed when the extractor's watermark passes the row's timestamp before the row commits. The exposure window is (commit time − stamp time). `now()` returns the transaction start time, so it stretches that window to the whole transaction; `clock_timestamp()` narrows it but doesn't close it. The miss rate rises with (commit − stamp) and with extraction frequency. It falls to zero once the lookback window is at least the largest (commit − stamp) observed. No fixed window is safe when transaction duration is unbounded (idle-in-transaction).

**H2 (non-injective hash encoding):** Encodings that are not injective give false "no change" results. Two cases:
- `concat_ws` skips NULLs: `concat_ws('|','a',NULL) = concat_ws('|',NULL,'a') = 'a'` (NULL shift).
- Delimiter in data: the common fix (`coalesce(x, sentinel)` joined with `'-'`) still collides, e.g. `('a-b','c')` and `('a','b-c')` both become `a-b-c`.
An injective encoding (e.g. `row(...)::text` or length-prefixed fields) removes both at negligible cost.

**H3 (cost crossover):** Hashing reads the whole table every run, so its cost scales with table size, not churn. Its only saving over a full reload is in writes. Above a measurable churn rate, a full reload is as cheap or cheaper. Timestamp and CDC costs scale with churn.

**H4 (CDC):** Log-based CDC misses no committed insert, update or delete under any tested condition. Under `REPLICA IDENTITY DEFAULT`, updates that leave a TOASTed column unchanged arrive without that column's value, so an applier that treats events as full rows writes wrong values. `REPLICA IDENTITY FULL` makes the value available in the old-row image, so a consumer that reads it avoids the failure, at a measurable cost in WAL volume.

**Exploratory (no hypothesis):** same-timestamp updates, clock skew, out-of-order writes, soft deletes.

## Not claims of this project

- "Timestamp detection misses hard deletes" is already covered by prior work. It is measured here but not presented as a finding.
- Consistent snapshot + log interleaving (DBLog) is related work only, not an experiment.
