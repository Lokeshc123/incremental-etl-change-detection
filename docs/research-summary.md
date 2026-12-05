# When incremental ETL change detection silently misses changes

**Lokesh Chauhan** · lokeshchauhan629@gmail.com · https://github.com/Lokeshc123/incremental-etl-change-detection

## Problem

Data pipelines that copy only changed rows must decide which rows changed. When that decision is wrong, nothing raises an error: the copy is silently stale or corrupt. Practitioners have documented the mechanisms, but how often they cause errors, and what each fix costs, had not been measured side by side.

## Method

A systematic, reproducible characterization on PostgreSQL 17.11. Four strategies: full reload (the correctness oracle), row hashing with three encodings, timestamp detection with and without a lookback window, and log-based CDC through logical decoding. Eleven conditions target known failure mechanisms: late commits, identical stamps, clock skew, out-of-order stamps, hard and soft deletes, NULL and delimiter shifts, and unchanged large (TOASTed) values. After each run, one SQL statement compares target and source at a single snapshot and classifies each wrong row as missed or misapplied. Cost runs cover 10,000 to 1,000,000 rows and 0.1% to 100% churn, with 3 runs per configuration. Data comes from a seeded generator; one Docker Compose command with pinned versions reruns everything, and every raw result is kept.

## Key findings

1. **Late commits.** Without a lookback, timestamp detection missed 79.0% of changes made in held-open transactions (11,375 of 14,400; 95% CI 78.3% to 79.7%). A window of twice the stamp-to-commit gap missed 0 of 14,400 (95% upper bound 0.021%), but no fixed window helped against a transaction held open longer than the window.
2. **Hash encodings.** The naive `concat_ws` encoding missed 200 of 200 NULL shifts, and the dbt-style sentinel encoding missed 76 of 156 delimiter shifts. An injective encoding left 0 of 3,556 changes wrong (95% upper bound 0.084%), for about 5% more CPU than the sentinel encoding at 1,000,000 rows but 2.3 times as much at 10,000 rows.
3. **A model, and the case no window covers (Dec 2026).** A parameter-free model, P(miss) = clamp((gap − lookback) / sync period, 0, 1), predicted 40 new settings with a mean absolute error of 1.7 percentage points, out of sample. Under heavy-tailed transaction lengths a 4 s lookback still missed 5 of 2,000 changes while rewriting about 25,000 rows per run; a snapshot-xmin watermark, the PostgreSQL counterpart of SQL Server's `MIN_ACTIVE_ROWVERSION`, missed 0 of 2,000 and rewrote about 1,000.
4. **CDC and cost.** Log-based CDC missed 0 of 3,556 committed changes, but a naive applier wrote NULL over 193 of 200 unchanged large values. On the test VM at 1,000,000 rows, hashing and timestamp detection lost their cost advantage over a full reload between 10% and 30% churn.

## Limitations

The data is synthetic, with one table shape and one database engine, and costs come from one cloud VM with 3 runs per configuration. The December runs used PostgreSQL 16.15 on a smaller machine. The CDC applier works row by row from Python, so its runtimes are upper bounds for the strategy. Crossover points are measured values for this setup, not general constants.

## Future directions

Natural next steps are fitting the miss-rate model to transaction-length distributions from production traces, which would turn it into a sizing rule for lookback windows and say when the xmin watermark's re-read cost outweighs a window's losses, and the same characterization for other engines' change mechanisms (MySQL binary log, SQL Server change tracking). Runtime detectors that make silent misses visible are a further direction.
