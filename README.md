# upi-recon-pipeline

A daily batch pipeline, with a [live streaming view](#second-project-live-streaming-view) beside it, that reconciles UPI payments across three sources (the platform ledger, the NPCI/acquirer settlement report and the merchant's bank statement credits), gives every payment exactly one reconciliation status, and serves merchant settlement reports through a FastAPI layer.

> All data is synthetic. File formats are simplified and are **not** real NPCI layouts.

**Stack:** PySpark 3.5 (batch and Structured Streaming), Kafka 4.3, Delta Lake 3.2, MinIO (S3), Airflow 2.10, PostgreSQL 16, FastAPI, all local with Docker Compose. No paid cloud services.

## Results

| | |
| --- | --- |
| Recon accuracy vs the ground-truth answer key | **100%** at 1M, 5M and 10M ledger rows (980,254 / 4,900,428 / 9,800,888 payments) |
| Injected faults caught | 32,209 / 161,928 / 323,918 (100%), **0 false alarms** on clean payments |
| End-to-end pipeline, bronze to Postgres | 1M rows: 310 s - 5M: 431 s - 10M: 671 s (laptop, 16 cores) |
| Performance pass (5M rows) | out-of-memory failure fixed; 519.5 s to 431.3 s (**-17%**); files per table ~1,400 to 7 |
| Idempotency | reruns and backfills give identical data fingerprints at every layer |
| Tests and checks | 22 API tests + 8 data checks (rules unit checks, bronze, downstream, silver, recon, Postgres), all passing |

## Architecture

```mermaid
flowchart LR
    subgraph sources["Source systems (synthetic)"]
        L["Platform ledger"]
        S["Settlement report (T+1)"]
        B["Bank statement"]
        GT[("Ground-truth labels")]
    end
    subgraph lake["MinIO s3a://lake, Delta Lake"]
        BR[("Bronze: raw")]
        SI[("Silver: typed, deduped, validated")]
        Q[("Quarantine + DQ report")]
        GO[("Gold: recon results,<br/>exceptions, merchant summary")]
    end
    PG[("Postgres: serving tables")]
    API["FastAPI"]
    AF{{"Airflow: daily + backfill DAGs"}}
    L --> BR
    S --> BR
    B --> BR
    BR --> SI
    BR -.-> Q
    SI -->|"quality gate, recon on rrn"| GO
    GT -.->|"validates"| GO
    GO --> PG --> API
    API -->|"POST /pipeline/backfill"| AF
    AF -.->|"runs every step"| BR
```

Details, components and a cloud mapping (AWS, Azure, Databricks): [docs/architecture.md](docs/architecture.md).
Performance report: [docs/performance.md](docs/performance.md). Resume bullets and interview talking points: [docs/interview.md](docs/interview.md).

1. **Generate**: a deterministic PySpark generator writes 1M ledger payments over 7 days, then the settlement and bank files with 7 injected fault types, plus a ground-truth label per payment.
2. **Bronze**: each daily file is loaded as raw strings with lineage columns.
3. **Silver**: rows are validated against per-source contracts; bad rows go to quarantine with their reasons; exact duplicate lines are removed, business duplicates kept; a data quality report is written and a gate stops the run if a day is broken.
4. **Gold**: recon joins the three sources on `rrn` and applies an ordered decision table from `pipeline/recon/recon_rules.yaml` (first match wins) with a T+1 cutoff, giving one of `matched`, `amount_mismatch`, `missing_in_settlement`, `missing_in_bank`, `duplicate`, `reversed_or_refunded`, `pending`. A merchant daily settlement summary is built from the results.
5. **Serve**: gold is loaded into Postgres in one transaction and exposed by FastAPI; Airflow runs everything daily or as a parameterised backfill.

## Second project: live streaming view

[`streaming/`](streaming/README.md) runs the same reconciliation on live events, beside the batch pipeline and with the
same rules. Batch gives the final answer for a day; streaming shows duplicates and wrong amounts while the day is still
running. The events are replayed from the same synthetic files, so both results can be compared payment by payment.

```mermaid
flowchart LR
    F["Landing files"] -->|"replayer,<br/>simulated time"| K["Kafka"]
    K --> J["Spark Structured Streaming<br/>bronze, silver, live recon"]
    J --> D[("Delta: streaming/*")]
    J --> P[("Postgres: stream_recon_live")] --> A["FastAPI /live/..."]
    BG[("Batch gold")] -.->|"parity check"| D
```

| | |
| --- | --- |
| Final results vs batch | 98,297 of 98,297 payments identical (10% sample, 297,249 events) |
| Latency, Kafka to Postgres | 16 s median, 22 s for 95% of events (laptop, live-paced run of about 480 events/s) |
| Throughput when catching up | about 3,000 events/s |
| Failure test | job killed 3 times with SIGKILL while events came late, twice and out of order: nothing lost, nothing stored twice, final results still equal batch |

Batch does not need any of this: `docker compose up` starts only the batch stack.

## Quick start

```powershell
Copy-Item .env.example .env   # then replace the change-me values
```

```powershell
docker compose up -d --build
```

```powershell
docker compose exec airflow-scheduler python /opt/project/pipeline/run_all.py --start-date 2026-11-01 --end-date 2026-11-07 --generate --label first_run
```

```powershell
docker compose exec airflow-scheduler python /opt/project/tests/check_recon.py
```

Then open http://localhost:8000/docs (API) and http://localhost:8080 (Airflow). Every step can also be run on its own; the sections below list the commands per stage.

## Design decisions and tradeoffs

| Decision | Why | Tradeoff |
| --- | --- | --- |
| Join on `rrn` | The only key present in all three records | Assumes the network and bank always carry the RRN; real feeds sometimes need fuzzy matching on amount and time |
| Ordered decision table in YAML, first match wins | Rules are reviewable and changeable without code; the order is the priority when several things are wrong | Each payment gets one status, so a secondary problem is not shown (the evidence columns still are) |
| Fixed T+1 cutoff | Makes `pending` precise and results stable on reruns | A payment that settles later stays `pending` for that date until the date is reconciled again |
| Synthetic data with an answer key | Accuracy is measured, not claimed | 100% reflects rules and generator designed together; real data would surface new cases |
| Quarantine instead of drop, plus a 1% gate | Nothing disappears silently; a broken file stops the run instead of looking like thousands of missing payments | A bad day blocks recon until someone looks |
| Two kinds of duplicates | File glitches are removed in silver; paid-twice is a money problem for recon | Needs a stable natural key per source |
| Delta `replaceWhere` + transactional Postgres reload | Idempotent retries and backfills, readers never see half a day | Rewrites whole dates rather than single rows (MERGE would be needed for row-level corrections) |
| Spark local mode inside Airflow, one session per task | Small stack, per-step retries | ~10-15 s JVM start-up per step; does not scale out (see the cloud mapping) |
| Postgres holds only what the API serves | 32k exceptions and summaries instead of 980k results | Per-payment lookups for matched payments need the lake |
| `repartition(date)` before every partitioned write | One file per date, fixed an out-of-memory failure at 5M rows | Write parallelism is limited to the number of dates per run |

## Repository layout

```
generator/   synthetic data generator + config.yaml (rows, dates, fault rates)
pipeline/    bronze/ silver/ recon/ gold/ serving/, spark_session.py, run_all.py, analyze_skew.py
dags/        Airflow DAGs: upi_recon_daily, upi_recon_backfill, generate_synthetic_data
api/         FastAPI service (batch endpoints and /live)
streaming/   second project: Kafka replayer and Spark Structured Streaming job (own README)
tests/       data checks (check_*.py) and API tests (test_api.py)
docs/        architecture.md, performance.md, interview.md, streaming-plan.md, metrics/*.json
```

---

# Build log: every stage in detail

## Local stack (Docker Compose)

| Service | What it does | URL |
| --- | --- | --- |
| `minio` | S3-compatible lake storage (`s3a://lake/...`) | API http://localhost:9000 (no web console in this build; browse with `mc`, see below) |
| `minio-init` | One-shot: creates the `lake` bucket | - |
| `postgres` | Airflow metadata DB (`airflow`) + serving DB (`recon`) | localhost:5432 |
| `airflow-init` | One-shot: migrates the Airflow DB, creates the admin user | - |
| `airflow-webserver` | Airflow UI | http://localhost:8080 |
| `api` | FastAPI over the Postgres serving DB | http://localhost:8000 (docs at /docs) |
| `airflow-scheduler` | Runs DAG tasks. PySpark + Delta run here in local mode | Spark UI http://localhost:4040 (while a job runs) |

MinIO's official Docker images were removed from Docker Hub and quay.io in 2025, so the stack uses Bitnami's archived build of the same server (`bitnamilegacy/minio`). Any S3-compatible MinIO works, because Spark only talks to it over the S3 API.

The Airflow image (`docker/airflow-spark/Dockerfile`) adds Java 17, PySpark 3.5.3, Delta Lake 3.2.1 and the S3A jars, so Spark jobs run inside Airflow with no separate Spark cluster.

### Run

```powershell
Copy-Item .env.example .env   # then replace the change-me values
```

```powershell
docker compose up -d --build
```

### Smoke test

```powershell
docker compose exec airflow-scheduler python /opt/project/tests/smoke_test.py
```

The smoke test checks that:
1. Spark writes a Delta table to MinIO over `s3a://`, reads it back, and overwriting it gives the same rows.
2. The Postgres `recon` DB accepts queries.
3. Airflow reports a healthy metadata DB and scheduler.

### Browse the lake

Bitnami's MinIO build has no browser console, so use the `mc` client inside the MinIO container:

```powershell
docker compose exec minio mc ls local/lake
```

```powershell
docker compose exec minio mc du --depth 2 local/lake
```

```powershell
docker compose exec minio mc find local/lake/landing/settlement/settlement_date=2026-11-03 --name "*.csv" --exec "mc head -n 5 {}"
```

### Stop

```powershell
docker compose down        # keep data
```

```powershell
docker compose down -v     # also delete the MinIO and Postgres volumes
```

## Platform ledger to bronze (D2)

The generator (`generator/generate_ledger.py`, settings in `generator/config.yaml`) creates the synthetic platform ledger: 1M UPI payments over 7 business dates, ~2% failed, with a skewed merchant mix. Every "random" value is a hash of (row id, seed, column), so the same seed always produces identical data.

```
generator  ->  s3a://lake/landing/ledger/business_date=YYYY-MM-DD/*.csv   (one CSV "export" per day)
ingest     ->  s3a://lake/bronze/ledger                                     (Delta, partitioned by business_date)
```

Bronze keeps every column as a string, as received, and adds `_source_file` and `_ingested_at`. The ingest replaces only the requested dates (Delta `replaceWhere`), so reruns never duplicate rows, and it fails if a day's export is missing.

```powershell
docker compose exec airflow-scheduler python /opt/project/generator/generate_ledger.py
```

```powershell
docker compose exec airflow-scheduler python /opt/project/pipeline/bronze/ingest.py --source ledger --start-date 2026-11-01 --end-date 2026-11-07
```

```powershell
docker compose exec airflow-scheduler python /opt/project/tests/check_ledger_bronze.py
```

The check validates row counts, uniqueness, formats, ranges, the failed share and merchant skew (11 checks), and prints a fingerprint of the data. Rerunning the generator and ingest gives the same counts and fingerprint.

| Metric (1M rows, laptop) | Value |
| --- | --- |
| Generate ledger CSVs | ~11 s |
| Ingest to bronze Delta | ~16-18 s |

## Settlement, bank and fault injection (D3)

`generator/generate_downstream.py` rebuilds the same ledger from the seed and produces what the other two parties report, with deliberate faults, plus the **ground-truth labels** that say what recon should find for every payment.

```
settlement report  ->  s3a://lake/landing/settlement/settlement_date=YYYY-MM-DD/*.csv   (normal cycle: T+1)
bank statement     ->  s3a://lake/landing/bank/value_date=YYYY-MM-DD/*.csv
labels             ->  s3a://lake/ground_truth/recon_labels                            (Delta)
```

Only SUCCESS payments go downstream; FAILED payments moved no money and are outside recon. Each SUCCESS payment gets at most one fault (rates in `generator/config.yaml`):

| Injected fault | Settlement report | Bank statement | Expected status | Count (1M run) |
| --- | --- | --- | --- | --- |
| none | 1 SALE, SETTLED | 1 credit | `matched` | 946,092 |
| missing_in_settlement | nothing | nothing | `missing_in_settlement` | 4,886 |
| missing_in_bank | 1 SALE, SETTLED | nothing | `missing_in_bank` | 4,764 |
| amount_mismatch | amount 1-10% off, or correct if only the bank is off | wrong amount credited | `amount_mismatch` | 4,869 |
| duplicate | 2 SALE rows, 2 settlement ids | 2 credits | `duplicate` | 2,862 |
| reversed | SALE + REVERSAL | nothing | `reversed_or_refunded` | 4,993 |
| late_arrival | PENDING at T+1, SETTLED 1-2 days later | credit on the later day | `pending` | 9,835 |
| exact_duplicate_row | same line twice in one file (settlement or bank) | | `matched` (silver removes the copy) | 1,953 |

`pending` is defined against the normal T+1 cycle: when recon looks at the T+1 settlement report, a late payment shows as PENDING.

Two kinds of duplicates are injected on purpose: a **business duplicate** (paid twice, a real money problem that recon must flag) and an **exact duplicate row** (a file delivery glitch that silver dedup must remove without flagging).

All three sources load into bronze with the same ingest script:

```powershell
docker compose exec airflow-scheduler python /opt/project/generator/generate_downstream.py
```

```powershell
docker compose exec airflow-scheduler python /opt/project/pipeline/bronze/ingest.py --source settlement --start-date 2026-11-02 --end-date 2026-11-10
```

```powershell
docker compose exec airflow-scheduler python /opt/project/pipeline/bronze/ingest.py --source bank --start-date 2026-11-02 --end-date 2026-11-10
```

```powershell
docker compose exec airflow-scheduler python /opt/project/tests/check_downstream.py
```

The check gathers the evidence for every labelled payment from bronze settlement and bank, and confirms the files really show the injected fault (0 wrong out of 980,254). It also checks fault rates against the config and that no downstream row lacks a SUCCESS payment. Reruns give the same fingerprint.

| Metric (1M ledger rows, laptop) | Value |
| --- | --- |
| Labelled SUCCESS payments | 980,254 |
| Settlement rows / bank rows | 994,027 / 969,457 |
| Generate settlement + bank + labels | ~22 s |
| Ingest settlement / bank to bronze | ~16 s each |

## Bronze to silver (D4)

`pipeline/silver/transform.py` turns each bronze table into a typed, deduplicated silver table. The rules for every source (types, natural key, required columns, formats, allowed values, amount limit) live in `pipeline/silver/rules.py`.

```
bronze/<source>  ->  silver/<source>               typed, one row per key (txn_id / settlement_id / bank_txn_id)
                     silver/_quarantine/<source>    rows that broke a rule: raw strings + _dq_errors
                     silver/_dq_report              one row per source, date and check
```

For each source:

1. **Validate** every bronze row: required columns, types, formats (12-digit RRN), allowed values, `0 < amount <= 1,00,000` (the UPI limit) and one date rule (ledger `txn_ts` falls on its business date; settlement never before its transaction date). A bad row goes to quarantine with every reason, never silently dropped.
2. **Cast** good rows to silver types (`decimal(12,2)` amounts, real dates and timestamps).
3. **Remove exact duplicates**: rows with identical business values collapse to one; `_copies` records how many arrived.
4. **Key check**: if a key still has two *different* versions, all versions go to quarantine. Silver never guesses which one is true.
5. **Referential sanity** (settlement, bank): count rows whose RRN is missing from the silver ledger, belongs to a FAILED payment, or names another merchant. These rows stay in silver, because they are what recon must flag; the report lists them as warnings.

A **business duplicate** (two settlement ids for one RRN, paid twice) is not removed: both rows stay in silver for recon to flag as `duplicate`.

The job writes silver, quarantine and report with Delta `replaceWhere` on the requested dates, so reruns give identical results. If more than 1% of a day's rows are quarantined, it still writes everything and then exits with an error, so a broken file stops the pipeline instead of reaching recon.

Run the ledger first, because settlement and bank are checked against the silver ledger:

```powershell
docker compose exec airflow-scheduler python /opt/project/pipeline/silver/transform.py --source ledger --start-date 2026-11-01 --end-date 2026-11-07
```

```powershell
docker compose exec airflow-scheduler python /opt/project/pipeline/silver/transform.py --source settlement --start-date 2026-11-02 --end-date 2026-11-10
```

```powershell
docker compose exec airflow-scheduler python /opt/project/pipeline/silver/transform.py --source bank --start-date 2026-11-02 --end-date 2026-11-10
```

Checks:

```powershell
docker compose exec airflow-scheduler python /opt/project/tests/check_silver_rules.py
```

```powershell
docker compose exec airflow-scheduler python /opt/project/tests/check_silver.py
```

`check_silver_rules.py` runs the rules on hand-made rows in memory (no MinIO needed), one row per rule. `check_silver.py` checks the real silver tables against the D3 labels: planted exact copies are gone, business duplicates are still there, nothing is quarantined on clean data, and every report check passed. It prints a fingerprint to prove reruns are identical.

Each silver run prints its report rows (counts, warnings, and any rule that failed), and `check_silver.py` prints the totals.

| Metric (1M ledger rows, laptop, 16 cores, MinIO) | Value |
| --- | --- |
| Silver rows: ledger / settlement / bank | 1,000,000 / 993,058 / 968,473 |
| Exact duplicate copies removed: settlement / bank | 969 / 984 (matches the planted copies) |
| Rows quarantined | 0 |
| Referential warnings (RRN not in ledger, FAILED payment, other merchant) | 0 |
| Business duplicates kept (2 rows each) | 2,862 RRNs in settlement and in bank |
| Silver run time: ledger / settlement / bank (Spark job) | ~46 s / ~55 s / ~55 s |
| Silver run time incl. Spark startup: ledger / settlement / bank | ~55-60 s / ~64-66 s / ~65-67 s |
| Rerun fingerprint (`check_silver.py`) | identical (`-879526137409`) |

## Reconciliation engine and gold (D5)

`pipeline/recon/reconcile.py` gives every SUCCESS payment exactly one of the seven recon statuses. The rules are not in the code: they live in `pipeline/recon/recon_rules.yaml` as an ordered decision table.

```
silver/ledger + silver/settlement + silver/bank  ->  gold/recon_results          every payment: status, reason, evidence
  (joined on rrn)                                     gold/recon_exceptions       only payments that are not matched
gold/recon_results                               ->  gold/merchant_daily_summary one row per merchant per business date
```

How a status is decided:

1. **Scope**: SUCCESS payments in the silver ledger for the business dates. FAILED payments moved no money and are not reconciled.
2. **Cutoff**: for business date D, only settlement and bank records dated up to D+1 count (the normal T+1 cycle, `settlement_lag_days`). A rerun of a date therefore always sees the same records.
3. **Evidence** per payment, from settlement and bank up to the cutoff: SALE rows, SETTLED rows, PENDING rows, REVERSAL rows, bank credits, and whether any amount differs from the ledger (`amount_tolerance_inr`, 0.00 by default).
4. **Decision table**: rules are checked top to bottom and the first match wins, so a payment with several problems gets the highest-priority one.

| Priority | Status | Rule (evidence) |
| --- | --- | --- |
| 1 | `reversed_or_refunded` | `reversal_rows > 0` (no payout is then expected, so a missing credit is correct) |
| 2 | `duplicate` | `settled_sale_rows > 1 OR bank_credits > 1` (paid twice outranks an amount difference) |
| 3 | `pending` | `pending_sale_rows > 0 AND settled_sale_rows = 0` |
| 4 | `missing_in_settlement` | `sale_rows = 0` |
| 5 | `amount_mismatch` | `settlement_amount_off OR bank_amount_off` |
| 6 | `missing_in_bank` | `bank_credits = 0` |
| 7 | `matched` | everything else |

The engine turns the table into one SQL `CASE WHEN`, and refuses a rules file with an unknown status, a status listed twice, or no catch-all last rule. Every exception carries a human-readable `reason` from the same file.

The merchant summary gives per merchant and day: payments, ledger amount, matched and exception payments and amounts, net settled amount, bank credited amount, `bank_minus_ledger` (negative = money still owed to the merchant, positive = overpaid), match rate, and a count per status.

```powershell
docker compose exec airflow-scheduler python /opt/project/pipeline/recon/reconcile.py --start-date 2026-11-01 --end-date 2026-11-07
```

```powershell
docker compose exec airflow-scheduler python /opt/project/pipeline/gold/merchant_summary.py --start-date 2026-11-01 --end-date 2026-11-07
```

Checks:

```powershell
docker compose exec airflow-scheduler python /opt/project/tests/check_recon_rules.py
```

```powershell
docker compose exec airflow-scheduler python /opt/project/tests/check_recon.py
```

`check_recon_rules.py` runs the decision table on hand-made evidence rows (no MinIO needed), including priority cases where two things are wrong at once, and checks that a broken rules file is rejected. `check_recon.py` scores the gold results against the D3 ground-truth labels: confusion matrix, recall and precision per status, detection rate, false alarms, and that the exceptions and summary tables agree with the results.

### Accuracy vs the injected faults (1M ledger rows)

| Status | Injected (expected) | Detected by recon | Recall | Precision |
| --- | --- | --- | --- | --- |
| `matched` | 948,045 | 948,045 | 100% | 100% |
| `pending` | 9,835 | 9,835 | 100% | 100% |
| `reversed_or_refunded` | 4,993 | 4,993 | 100% | 100% |
| `missing_in_settlement` | 4,886 | 4,886 | 100% | 100% |
| `amount_mismatch` | 4,869 | 4,869 | 100% | 100% |
| `missing_in_bank` | 4,764 | 4,764 | 100% | 100% |
| `duplicate` | 2,862 | 2,862 | 100% | 100% |

- Injected fault rate: 32,209 of 980,254 SUCCESS payments (3.29%). Detection rate: 32,209 / 32,209 (100%), with 0 false alarms on clean payments.
- The 1,953 exact duplicate lines planted in D3 end up `matched`, as intended: silver removed the copies, so recon never sees them.
- 100% is expected here, because the generator and the rules were designed together on synthetic data. The value of the check is that any change to the rules, cutoff or silver logic that breaks a case shows up immediately as a number below 100%.

| Metric (1M ledger rows, laptop, MinIO) | Value |
| --- | --- |
| Payments reconciled | 980,254 (INR 5,748,115,828.76) |
| Exceptions | 32,209 |
| Merchant-days in the summary | 3,500 (500 merchants x 7 days) |
| Recon run time (Spark job / incl. startup) | ~70-74 s / ~79 s |
| Merchant summary run time (Spark job / incl. startup) | ~39 s / ~48 s |
| Rerun fingerprint (`check_recon.py`) | identical (`-539121524837`), also after re-reconciling one day alone |

## Orchestration and serving DB (D6)

Three Airflow DAGs in `dags/` run the same scripts as the manual commands above:

| DAG | Trigger | What it does |
| --- | --- | --- |
| `upi_recon_daily` | `@daily`, 2026-11-01 to 2026-11-07, catchup on | Reconciles one business date `{{ ds }}` per run, with the settlement and bank files of its T+1 cycle. Runs dates in order (`max_active_runs=1`). |
| `upi_recon_backfill` | manual, Airflow REST API or `POST /pipeline/backfill` | Same chain for any range, parameterised by `start_date` and `end_date`. |
| `generate_synthetic_data` | manual | Rewrites the landing files from `generator/config.yaml`. |

The recon chain (`dags/recon_pipeline.py`) is:

```
start_run -> ingest ledger / settlement / bank -> silver ledger -> silver settlement, bank
          -> quality_checks -> reconcile -> merchant_summary -> load_postgres -> finish_run
```

- **Idempotent and retry-safe**: every task replaces only its own dates (Delta `replaceWhere`, Postgres delete + insert), so Airflow retries (`retries=1`) and reruns never duplicate data.
- **Quality gate** (`pipeline/silver/dq_gate.py`): stops the run before recon if any silver error or quarantine-gate check failed for the dates, or if a source has no data quality report at all. Warnings are printed but never fatal.
- **Run log**: `start_run` and `finish_run` (always runs, `trigger_rule=all_done`) write each DAG run to the `pipeline_runs` table; `finish_run` fails the DAG run if any task failed.

`pipeline/serving/load_postgres.py` loads gold into the Postgres `recon` database (schema in `pipeline/serving/schema.sql`): `recon_daily_summary` (status totals per date), `recon_exceptions` (only non-matched payments) and `merchant_daily_summary`. All 980k per-payment results stay in the lake; Postgres holds only what the API serves. The load deletes and re-inserts the requested dates in **one transaction** with Postgres `COPY`, so it is idempotent and the API never sees a half-loaded day.

```powershell
docker compose exec airflow-scheduler airflow dags trigger upi_recon_backfill --conf '{\"start_date\": \"2026-11-01\", \"end_date\": \"2026-11-07\"}'
```

```powershell
docker compose exec airflow-scheduler airflow dags test upi_recon_daily 2026-11-03
```

```powershell
docker compose exec airflow-scheduler python /opt/project/pipeline/serving/load_postgres.py --start-date 2026-11-01 --end-date 2026-11-07
```

```powershell
docker compose exec airflow-scheduler python /opt/project/tests/check_postgres.py
```

`check_postgres.py` compares Postgres with gold (status totals per date, exceptions, merchant summary, counts and amounts) and prints a fingerprint of the served exceptions. The daily DAG can be unpaused in the Airflow UI (http://localhost:8080) to process all seven dates in order.

| Metric (1M ledger rows, laptop) | Value |
| --- | --- |
| Backfill DAG, 7 business dates, all 12 tasks (real scheduler) | 6 min 42 s |
| Daily DAG, 1 business date | 5 min 29 s (mostly Spark start-up per task) |
| Rows served in Postgres | 49 date-status totals, 32,209 exceptions, 3,500 merchant-days |
| Postgres vs gold | identical counts and amounts; fingerprint unchanged after a daily rerun |

## API (D7)

A FastAPI service (`api/`, container `api`) serves the Postgres tables. Interactive docs: http://localhost:8000/docs

| Endpoint | Returns |
| --- | --- |
| `GET /recon/{date}/summary` | Total payments and amount for a business date, matched vs exceptions, match rate, and totals per status |
| `GET /mismatches?merchant=&type=&date=&limit=&offset=` | Exceptions with their reason and evidence, filtered by merchant, mismatch type and date, paged |
| `GET /settlements/{merchant}/{date}` | A merchant's daily settlement summary: ledger, matched, settled and bank-credited amounts, `bank_minus_ledger`, counts per status |
| `GET /pipeline/runs?limit=` | Recent Airflow DAG runs from the run log, newest first |
| `POST /pipeline/backfill` | Starts the `upi_recon_backfill` DAG for `{"start_date", "end_date"}` (at most 31 days) through Airflow's REST API; returns 202 and the DAG run id |
| `GET /health` | Liveness, including a database round trip |

Inputs are validated by FastAPI and Pydantic: a malformed date, merchant id (`M` + 5 digits), unknown mismatch type, `matched` as a mismatch type, or an inverted backfill range returns 422; a date or merchant with no data returns 404; Airflow being unreachable returns 502. All SQL is parameterised.

```powershell
docker compose up -d --build api
```

```powershell
curl.exe http://localhost:8000/recon/2026-11-01/summary
```

```powershell
curl.exe "http://localhost:8000/mismatches?merchant=M00001&type=duplicate&limit=5"
```

```powershell
docker compose exec api pytest -q /app/tests/test_api.py
```

`tests/test_api.py` (22 tests, pytest + FastAPI `TestClient`) runs against the real serving data: totals add up per status and match the database, filters return only matching rows, paging does not overlap, bad inputs give 422 and missing data 404, and the backfill endpoint calls Airflow correctly (Airflow is replaced by a fake there, so tests never start a pipeline run). An end-to-end check of the real path, `POST /pipeline/backfill` -> Airflow REST API -> DAG run -> `GET /pipeline/runs`, was also run by hand.

## Performance at 5M-10M rows (D8)

Full report: [docs/performance.md](docs/performance.md). Raw timings: `docs/metrics/*.json`.

| Finding | Before | After |
| --- | --- | --- |
| Original code at 5M rows, 2 GB driver | fails: `OutOfMemoryError` in silver | - |
| Files per silver / gold table (5M) | 1,291 - 1,800 files of 0.01 - 0.16 MB | 7 - 9 files (one per date) |
| Pipeline bronze to Postgres, 5M rows, 6 GB | 519.5 s | 431.3 s (**-17%**) |
| Recon / Postgres load (5M) | 61.9 s / 52.0 s | 44.3 s (-28%) / 25.6 s (-51%) |
| 10M rows (9.8M payments) | - | 671.2 s, recon 100% accurate |

- **Partitioning**: every partitioned Delta write now does `repartition(<date column>)` first, so each task writes one date: one file per date instead of up to 200, one open Parquet writer per task.
- **Partition pruning**: silver's reference check reads only the ledger dates a record can refer to, not the whole ledger.
- **Broadcast join**: measured from physical plans. Spark already broadcasts one day of payments in a daily run and correctly uses sort-merge joins for a 7-day backfill; forcing a bigger threshold changed nothing, so no hint was added.
- **Skew**: the top merchant has 12.6% of payments (35x the median partition if rows were shuffled by merchant), but all joins are on `rrn` (partitions 1.01x even) and the merchant summary uses map-side partial aggregation (~49k rows shuffled instead of 4.9M), so no salting is needed.
- **Memory**: 5M+ rows need `SPARK_DRIVER_MEMORY=6g` on 16 cores; 2 GB is enough for the default 1M.

Run the pipeline end to end and record timings (scale with `LEDGER_TOTAL_ROWS`, no config edit):

```powershell
docker compose exec -e LEDGER_TOTAL_ROWS=5000000 -e SPARK_DRIVER_MEMORY=6g airflow-scheduler python /opt/project/pipeline/run_all.py --start-date 2026-11-01 --end-date 2026-11-07 --generate --label my_5m_run
```

```powershell
docker compose exec airflow-scheduler python /opt/project/pipeline/analyze_skew.py
```
