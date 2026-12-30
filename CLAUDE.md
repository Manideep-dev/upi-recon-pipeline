# UPI Reconciliation Pipeline

## Goal
A daily batch pipeline that reconciles UPI/payment transactions across three sources, flags every mismatch, and serves merchant settlement reports through a FastAPI layer.

Persona: the data team of a payment aggregator. Money moves through three records that must agree:

1. **Platform ledger** - what the platform says it processed (order, UPI txn, merchant, amount, status)
2. **NPCI / acquirer settlement report** - what the network says settled
3. **Bank statement credits** - what actually landed in the merchant's account

All data is synthetic. File formats are simplified and are NOT real NPCI layouts (say so in the README).

## Join key
`rrn` (retrieval reference number) links ledger, settlement and bank records.

## Reconciliation statuses
Every transaction ends with exactly one status:

- `matched`
- `amount_mismatch`
- `missing_in_settlement`
- `missing_in_bank`
- `duplicate`
- `reversed_or_refunded`
- `pending` (settles in a later cycle)

## Architecture
Bronze (raw files) -> Silver (typed, deduplicated, quality-checked) -> Gold (recon results, merchant daily settlement summary).

- Storage: MinIO (S3-compatible, use `s3a://` paths)
- Table format: Delta Lake
- Processing: PySpark
- Orchestration: Airflow (daily ingest, daily recon, quality checks, parameterized idempotent backfill)
- Serving DB: PostgreSQL
- API: FastAPI (Uvicorn, Pydantic)
- Everything runs locally with Docker Compose. No paid cloud services.

## Synthetic data and fault injection
The generator is configurable by row count (start at 1M, scale to 5-10M later). It injects: duplicates, missing records in each downstream source, amount mismatches, late arrivals, and reversals/refunds. It also writes a **ground-truth labels file** so recon accuracy can be measured (detection rate vs injected faults).

## API endpoints (FastAPI)
- `GET /recon/{date}/summary`
- `GET /mismatches?merchant=&type=`
- `GET /settlements/{merchant}/{date}`
- `GET /pipeline/runs`
- `POST /pipeline/backfill` (triggers the Airflow backfill DAG; first thing to drop if time is short)
- Streaming: `GET /live/recon/{date}/summary`, `GET /live/payments/{rrn}`, `GET /live/health`

## Repo layout
```
CLAUDE.md
README.md
docker-compose.yml
generator/   synthetic data generation
pipeline/    PySpark: bronze, silver, gold, recon
dags/        Airflow DAGs
api/         FastAPI service
streaming/   second project: Kafka + Spark Structured Streaming
tests/
docs/        architecture diagram, metrics
```

## Rules for Claude Code
- Work only on the task listed under "Current milestone". Do not build ahead.
- Do not add libraries or services without asking first.
- Every piece must come with a run command and at least a basic test or check.
- Run the code and show the result before moving on. Do not claim something works without running it.
- Keep reconciliation logic simple, readable and commented. The owner must be able to explain every line in an interview.
- Reconciliation rules live in a config file, not hardcoded.
- Runs must be idempotent: rerunning the same date range must give identical results (use Delta MERGE or overwrite-by-partition).
- Start with 1M rows. Do not scale up until the performance task.
- Ask before changing the scope, stack or layout in this file.
- Never commit secrets or credentials. Use `.env` (git-ignored) with a `.env.example`.
- Commit messages: short and descriptive.

## Out of scope
Real NPCI integration, real customer data, ML fraud detection (belongs to the separate streaming project), polished UI.

## Plan
| Day | Task |
| --- | --- |
| D0 | Decisions, repo, this file |
| D1 | Docker Compose (MinIO, Postgres, PySpark + Delta, Airflow) + smoke test |
| D2 | Generator part 1: platform ledger to bronze |
| D3 | Generator part 2: settlement + bank files with faults + ground-truth labels |
| D4 | Bronze to silver: schema, dedup, data quality checks |
| D5 | Recon engine, gold exceptions + merchant summary, validate vs ground truth |
| D6 | Airflow DAGs, idempotent backfill, load gold into Postgres |
| D7 | FastAPI endpoints + tests |
| D8 | Performance pass at 5-10M rows (skew, broadcast join, partitioning) with before/after numbers |
| D9 | README: architecture diagram, results, tradeoffs |
| D10 | Resume bullets and interview talking points |

## Second project: streaming (approved 2026-12-29)
This repo holds two projects: the batch pipeline above, and a streaming version beside it in `streaming/`.
Batch stays the final result and never depends on streaming. Full design: `docs/streaming-plan.md`.
Everything must be free: local Docker and open-source tools only, no paid services, cloud accounts or trials.

| Step | Task |
| --- | --- |
| S1 | Kafka, Spark connector, replayer (landing files to events) |
| S2 | Streaming bronze and silver, equal to batch silver |
| S3 | Live recon with deadlines and provisional/final results, equal to batch |
| S4 | Postgres upserts and `/live` API endpoints |
| S5 | Failure tests and Airflow parity check against batch |
| S6 | Latency and throughput numbers, compaction, streaming README |

## Current milestone
S6 (streaming) done: all streaming milestones S1-S6 are built. (Update this line at the start of each day.)

## Metrics to record (for the README)
- Row counts and end-to-end runtime
- Before/after numbers from the performance pass
- Injected fault rate vs detected rate
