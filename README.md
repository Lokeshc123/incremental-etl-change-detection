# Incremental-Etl-Change-Detection

An empirical study of correctness and cost trade-offs between incremental ETL change-detection strategies in PostgreSQL. It focuses on **silent failures**: cases where changes in the source are missed or misapplied and nothing raises an error.

## Status

Work in progress. The research questions and hypotheses below were frozen before any experiments were run.

## Research questions

**RQ1.** Under which source conditions do timestamp detection, row hashing, and log-based CDC silently miss or misapply changes, and how often? The conditions tested are:
- long-running concurrent transactions
- same-timestamp updates
- clock skew
- soft deletes
- NULL-valued and delimiter-bearing columns
- large TOASTed columns

**RQ2.** How does each strategy's cost scale with table size and churn rate, and at what point does incremental loading stop beating a full reload?

**RQ3.** For timestamp detection, how large a lookback window eliminates missed changes, and what does it cost? *(Stretch: compare against a transaction-snapshot watermark using `pg_snapshot_xmin(pg_current_snapshot())`.)*

## Hypotheses

**H1 (late commit).** Timestamp detection misses a change when the extractor's watermark passes a row's timestamp before the row commits. The miss rate rises with the gap between stamp time and commit time, and with extraction frequency. It falls to zero once the lookback window is at least the largest such gap observed. When transaction duration is unbounded (for example, a session left idle in transaction), no fixed lookback window is safe.

*Mechanism:* in PostgreSQL, `now()` returns the transaction **start** time. Suppose a transaction stamps rows at 10:00:00 and commits at 10:00:05. An extractor running at 10:00:03 advances its watermark past 10:00:00 without seeing the uncommitted rows. After commit, those rows' timestamps are already behind the watermark. They are never extracted, and no error is raised. `clock_timestamp()` narrows this window but does not close it.

**H2 (non-injective hash encoding).** Row hashes built on an encoding that is not injective report false "no change" results. There are two cases:

- (a) NULL shift. `concat_ws` skips NULLs, so `concat_ws('|','a',NULL) = concat_ws('|',NULL,'a') = 'a'`.
- (b) Delimiter-in-data collisions. These survive the common sentinel-plus-delimiter fix: `('a-b','c')` and `('a','b-c')` both encode to `a-b-c`.

An injective encoding, such as `row(...)::text` or length-prefixed fields, eliminates both at negligible cost.

**H3 (cost crossover).** Row hashing reads the whole table on every run, so its cost scales with table size, not churn. It saves work over a full reload only on the write side. Above a measurable churn rate, a full reload is as cheap or cheaper. Timestamp detection and CDC costs scale with churn.

**H4 (CDC baseline).** Log-based CDC (PostgreSQL logical decoding) misses no committed insert, update, or delete under any tested condition. However, under `REPLICA IDENTITY DEFAULT`, an update that leaves a TOASTed column unchanged arrives without that column's value. An applier that treats each event as a full row image will then write incorrect values. `REPLICA IDENTITY FULL` removes this failure at a measurable cost in WAL volume.

**Exploratory (no prior hypothesis):** same-timestamp updates, clock skew, out-of-order writes, soft deletes.

## Scope

**Strategies**
- Full reload (baseline)
- Row hashing, with naive and injective encodings
- Timestamp / high-watermark detection, with lookback-window variants
- Log-based CDC (PostgreSQL logical decoding)

**What is varied**
- Row count
- Churn rate
- Change type: insert, update, hard delete, soft delete
- Column width: below and above the TOAST threshold

**Adversarial conditions**
- Long-running concurrent transactions
- Same-timestamp updates
- Clock skew
- Out-of-order writes
- Soft deletes
- NULL-shifting columns
- Delimiter-bearing values
- Unchanged TOASTed columns

**Metrics**
- Missed changes (count and rate)
- Misapplied changes
- Runtime
- Rows scanned
- CPU / IO
- WAL volume (CDC only)

## Data and reproducibility

- PostgreSQL only, run in Docker.
- Synthetic data only, generated with a fixed seed. No employer data, schemas, figures, or code are used.
- Every raw result is saved and never overwritten.
- The final report includes a threats-to-validity section.

## Contribution

This is a systematic, reproducible characterization, not a claim of discovery. The failure mechanisms above are documented in practitioner sources: connector documentation, mailing lists, and engineering blogs. This study measures how often they cause silent errors and what each fix costs, across four strategies, on one reproducible benchmark.

## Related work

### Incremental view maintenance
- Gupta, A., Mumick, I.S., Subrahmanian, V.S. *Maintaining Views Incrementally.* Proc. ACM SIGMOD 1993, Washington, DC, pp. 157–166. [PDF](https://www.cs.umd.edu/projects/hermes/publications/abstracts/mvi.html)
- Olteanu, D. *Recent Increments in Incremental View Maintenance.* 2024. [arXiv:2404.17679](https://arxiv.org/abs/2404.17679)

### Change data capture and incremental loading
- Labio, W., Garcia-Molina, H. *Efficient Snapshot Differential Algorithms for Data Warehousing.* VLDB 1996, pp. 63–74.
- Jörg, T., Deßloch, S. *Formalizing ETL Jobs for Incremental Loading of Data Warehouses.* BTW 2009, LNI P-144, pp. 327–346. [PDF](https://citeseerx.ist.psu.edu/document?doi=7acac88aa7bfabc71af8175475a26a1281f614f6&repid=rep1&type=pdf)
- Jörg, T., Deßloch, S. *Near Real-Time Data Warehousing Using State-of-the-Art ETL Tools.* BIRTE 2009, LNBIP 41, pp. 100–117 (2010).
- Suprayogi, H., Dachlan, H.S., Aswin, M. *Modifikasi Metode Timestamped Change Data Capture pada RDBMS* [Modification of the Timestamped Change Data Capture Method in RDBMS]. JNTETI 5(3), pp. 168–176, August 2016. In Indonesian, with an English abstract. [Paper](https://journal.ugm.ac.id/v3/JNTETI/article/view/2930)
- Muddasir, M., Raghuveer, K., Dayanand, R. *Towards Handling Incremental Load for Anomalies in Near Real Time Data Warehouse.* WSEAS Trans. Systems and Control 15, pp. 684–690 (2020).
- Qu, W., Liu, X., Deßloch, S. *A Workload-Aware Change Data Capture Framework for Data Warehousing.* DaWaK 2021, LNCS 12925, pp. 222–231.
- Hao, L. et al. *Methods for Solving the Change Data Capture Problem.* LNDECT 153, pp. 781–788 (2023).
- Lekkala, H. *An Implementation of Change Data Capture (CDC).* IJCTT 71(2), 2023. [PDF](https://ijcttjournal.org/Volume-71/Issue-2/IJCTT-V71I2P103.pdf)

### Log-based CDC systems
- Andreakis, A., Papapanagiotou, I. *DBLog: A Watermark Based Change-Data-Capture Framework.* arXiv:2010.12597 (2020).

### Practitioner sources
- Confluent. *JDBC Source Connector configuration* (`timestamp.delay.interval.ms`). [Docs](https://docs.confluent.io/kafka-connectors/jdbc/current/source-connector/source_config_options.html)
- Debezium. *Handling Unchanged Postgres TOAST Values* (2019). [Blog](https://debezium.io/blog/2019/10/08/handling-unchanged-postgres-toast-values/)
- dbt Labs. *Generating Surrogate Keys Across Warehouses* (2021). [Blog](https://docs.getdbt.com/blog/sql-surrogate-keys)
