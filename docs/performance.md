# D8 performance pass (5M and 10M ledger rows)

Machine: Windows laptop, 16 cores, Docker Desktop with 12 GB. Spark 3.5 runs in local mode inside the
Airflow scheduler container, one Spark session per step (as in the DAGs). Storage is MinIO over `s3a://`.

Timings come from `pipeline/run_all.py`, which runs every step in its own process and writes
`docs/metrics/<label>.json`. Row count is scaled with `LEDGER_TOTAL_ROWS` (no config edit), memory with
`SPARK_DRIVER_MEMORY`. Every run below was checked afterwards: recon accuracy stayed 100%.

## 1. Baseline: the D1-D7 code fails at 5M rows

| Run | Result |
| --- | --- |
| `baseline_5m` (2 GB driver, original code) | **Fails** in silver settlement: `java.lang.OutOfMemoryError: Java heap space` |

Two causes, found from the stack trace and the Delta table details:

1. **Write layout.** Silver and gold wrote straight after a 200-partition shuffle with `partitionBy(date)`.
   Every task held rows of every date, so it kept one Parquet writer (and row-group buffer) open per date
   at once, and every date got up to 200 files. Silver and gold tables had **1,291 to 1,800 files of
   0.01 to 0.16 MB**: the classic small-file problem, which on S3/MinIO also means one request per file.
2. **Memory per core.** 2 GB across 16 task slots is ~128 MB per task, too little for the dedup shuffle at 5M.

## 2. Before / after at 5M rows (same data, same 6 GB driver)

`baseline_5m_mem6g` = original code with only more memory; `optimized_5m_mem6g` = after the code changes below.

| Step | Before (s) | After (s) | Change |
| --- | ---: | ---: | ---: |
| bronze ledger / settlement / bank | 28.2 / 26.6 / 26.0 | 28.9 / 26.0 / 25.9 | ~0% |
| silver ledger | 96.8 | 83.7 | -14% |
| silver settlement | 88.5 | 77.7 | -12% |
| silver bank | 88.7 | 78.2 | -12% |
| quality gate | 19.2 | 16.9 | -12% |
| reconcile | 61.9 | 44.3 | **-28%** |
| merchant summary | 31.5 | 24.0 | -24% |
| load to Postgres | 52.0 | 25.6 | **-51%** |
| **Pipeline, bronze to Postgres** | **519.5** | **431.3** | **-17%** |

| Table (5M) | Files before | Files after | Size before | Size after |
| --- | ---: | ---: | ---: | ---: |
| silver/ledger | 1,400 | 7 | 229.0 MB | 192.6 MB |
| silver/settlement | 1,800 | 9 | 109.8 MB | 99.4 MB |
| silver/bank | 1,800 | 9 | 142.0 MB | 131.9 MB |
| gold/recon_results | 1,400 | 7 | 160.7 MB | 149.2 MB |
| gold/merchant_daily_summary | 1,291 | 7 | 7.6 MB | 0.3 MB |

Fewer, larger files also compress better (Parquet dictionaries and min/max stats work per file), which is
why the tables got smaller too. Bronze did not change: it already had one CSV per date as input.

## 3. What was changed, and why

**Partitioning the writes (biggest win).** Before every partitioned Delta write (bronze, silver, quarantine,
DQ report, gold, labels) the DataFrame is now `repartition(<date column>)`. All rows of a date land in one
task, so each task writes exactly one file with one open writer. Result: one file per date, ~200x fewer
files, faster writes, and every later reader (recon, summary, Postgres load, checks) lists and opens 7-9
files instead of ~1,400. The steps that only read (reconcile, load) gained the most.

**Partition pruning in the silver reference check.** Silver settlement and bank check every RRN against the
silver ledger. They used to read the *whole* ledger; now they read only the ledger dates a record can refer
to (`REFERENCE_LOOKBACK_DAYS = 7` before the record's own date). For a full-week backfill this reads the same
dates as before; for a daily run it reads ~8 days instead of the full history, so its cost stops growing
with the size of the table.

**Driver memory.** 6 GB instead of 2 GB is required from 5M rows on 16 cores. With the optimized code,
2 GB still runs out of heap in the silver dedup shuffle at 5M (`optimized_5m_mem2g`), so this is a real
requirement, not a substitute for the code fix. The default stays 2 GB, which is enough for 1M rows.

## 4. Broadcast joins: measured, no change needed

The recon joins "payments in scope" with the settlement and bank lines on `rrn`.

| Run | Join strategy Spark chose |
| --- | --- |
| Daily run, 1 business date (~700k payments) | **BroadcastHashJoin** for the payments side, already by default |
| Backfill, 7 dates (4.9M payments) | **SortMergeJoin** for all 4 joins |

Spark's planner uses the Delta statistics: one day of payments is small enough to broadcast, so it does so
without a hint. Raising `spark.sql.autoBroadcastJoinThreshold` to 200 MB produced the *same* plan, and the
timing differences between runs (33-41 s) were noise. For a 7-day backfill, broadcasting 4.9M rows to every
task would cost more memory than the shuffle it saves, so sort-merge is the right choice. Conclusion: no
broadcast hint was added; the lesson is to read the physical plan before forcing one.

## 5. Skew: real in the data, neutralised in the pipeline

From `pipeline/analyze_skew.py` on the 5M run:

| Measure | Value |
| --- | --- |
| Biggest merchant (M00001) | 619,210 payments = 12.6%, 119x the median merchant |
| Top 10 merchants / top 10% of merchants | 27.2% / 46.5% of payments |
| Rows per shuffle partition if shuffled by `merchant_id` | max 628,023 vs median 17,758 (**35x**) |
| Rows per shuffle partition when shuffled by `rrn` | max 24,845 vs median 24,504 (**1.01x**) |
| Rows the merchant summary actually shuffles | at most 49,000 partial aggregates instead of 4.9M payments |

- Every join in silver and recon is on `rrn`, which is unique per payment, so join partitions are even.
- The only grouping by merchant is the merchant summary. Spark's map-side partial aggregation sums each
  merchant-day inside every input task before the shuffle, so the hot merchant becomes one row per task,
  not 619k rows in one partition.
- So no salting was needed. If a future change joined on `merchant_id` (e.g. a merchant dimension), the
  options would be to broadcast the small side or rely on AQE skew-join splitting (`spark.sql.adaptive.skewJoin.enabled`,
  on by default), and only then salt the hot keys.

## 6. Scale: 10M rows

| Run | Payments reconciled | Pipeline, bronze to Postgres | Recon accuracy |
| --- | ---: | ---: | --- |
| `optimized_5m_mem6g` | 4,900,428 | 431.3 s | 100% (161,928 faults caught, 0 false alarms) |
| `optimized_10m_mem6g` | 9,800,888 | 671.2 s | 100% (323,918 faults caught, 0 false alarms) |

Twice the data took 1.56x the time: fixed costs (one Spark start-up per step, Airflow-style) are spread over
more rows. At 10M the silver steps dominate (ledger 181 s, settlement 120 s, bank 131 s), because silver
deduplicates on every business column; recon itself took 65 s. Generating the 10M synthetic files took 92 s.

## 7. Proof the changes did not change any result

After the changes the lake was regenerated and reprocessed at the default 1M rows (`optimized_1m`,
2 GB driver, 309.8 s bronze to Postgres). Every data fingerprint is identical to the one recorded before D8:

| Check | Fingerprint before and after D8 |
| --- | --- |
| `check_ledger_bronze.py` | `-654983500420` |
| `check_downstream.py` | `-1376100012250` |
| `check_silver.py` | `-879526137409` |
| `check_recon.py` | `-539121524837` (100% accuracy) |
| `check_postgres.py` | `83297fa9fa4aba34895644ee4e1ba855` |

So the optimisation changed how data is laid out in files, not a single value.

## 8. What was not done (and would be next)

- **One Spark session for the whole chain.** Each step starts its own JVM (~10-15 s each, ~12 steps). Fine for
  a daily batch, and it keeps Airflow retries per step; a single session would save ~2 minutes per run.
- **Delta `OPTIMIZE` / Z-ORDER.** Not needed once writes produce one file per date; useful if small appends
  pile up over months.
- **A real cluster.** Local mode on 16 cores is the ceiling here; on EMR or Databricks the same code scales out.
