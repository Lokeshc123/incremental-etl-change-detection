# incremental-etl-change-detection

An independent empirical study: a systematic, reproducible characterization of when incremental ETL change-detection strategies silently miss or misapply changes, and what each strategy costs. PostgreSQL only. Synthetic data only, from a seeded generator.

## Status / TODO

Build order (see `CLAUDE.md`). Tick a step when its tests pass.

- [x] 1. Docker Compose + PostgreSQL (`wal_level=logical`)
- [x] 2. Seeded synthetic data generator
- [x] 3. Full reload + correctness comparison
- [x] 4. Row hashing (three encodings)
- [x] 5. Timestamp detection (stamping and lookback variants). The stretch snapshot-xmin watermark is not built.
- [ ] 6. Log-based CDC
- [ ] 7. Experiment runner, then the adversarial conditions
- [ ] Write-up, including threats to validity (mandatory)

Open items:

- The Docker Compose path has not been run yet: the development machine has no Docker. Tests so far ran against the local dev instance described below. Run `docker compose run --rm --build runner` once on a machine with Docker before trusting it.

## Run

```
docker compose run --rm --build runner
```

This builds the runner image, starts PostgreSQL 17.11 with `wal_level=logical` and `track_commit_timestamp=on`, and runs the test suite. Image digests and Python package versions are pinned in `docker-compose.yml`, `Dockerfile` and `requirements.txt`.

### Without Docker (development only)

Measurements for the write-up must come from the Docker Compose setup. For development, any PostgreSQL 17.11 with the two settings above works; point `DATABASE_URL` at it. The default `DATABASE_URL` is a throwaway instance on port 5433 created from a local PostgreSQL install:

```
initdb -D .pgdata -U postgres -A trust -E UTF8 --locale=C
# append to .pgdata/postgresql.conf:  port = 5433 / wal_level = logical / track_commit_timestamp = on
pg_ctl -D .pgdata -l .pgdata/server.log start
python -m venv .venv && .venv/Scripts/pip install -r requirements.txt
.venv/Scripts/python -m unittest discover -v -s tests
```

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

**H4 (CDC):** Log-based CDC misses no committed insert, update or delete under any tested condition. Under `REPLICA IDENTITY DEFAULT`, updates that leave a TOASTed column unchanged arrive without that column's value, so an applier that treats events as full rows writes wrong values. `REPLICA IDENTITY FULL` removes this failure at a measurable cost in WAL volume.

**Exploratory (no hypothesis):** same-timestamp updates, clock skew, out-of-order writes, soft deletes.

## Not claims of this project

- "Timestamp detection misses hard deletes" is already covered by prior work. It is measured here but not presented as a finding.
- Consistent snapshot + log interleaving (DBLog) is related work only, not an experiment.
