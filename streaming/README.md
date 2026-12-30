# Streaming project

A live view of the same UPI reconciliation, running beside the batch pipeline. It uses the batch rules, so its final
results must equal the batch results, and the checks below prove that they do.

All data is synthetic. The "live" events are replayed from the batch landing files in simulated time (one day takes
about a minute). Real settlement reports usually arrive as files several times a day, not as single events.

Design and tradeoffs: [docs/streaming-plan.md](../docs/streaming-plan.md).

## How it works

```
landing files -> replayer.py -> Kafka -> stream_job.py -> Delta (streaming/*) -> Postgres -> FastAPI /live
```

For every micro-batch, `process.py` runs these steps:

| Step | File | Writes to |
| --- | --- | --- |
| 1. Save the raw events | `bronze.py` | `s3a://lake/streaming/bronze/*` |
| 2. Validate, type, remove copies (batch rules) | `silver.py` | `streaming/silver/*`, `streaming/silver/_quarantine/*` |
| 3. Reconcile the payments that changed or reached their deadline | `recon.py` | `streaming/gold/recon_live` |
| 4. Copy the changed results | `serving.py` | Postgres `stream_recon_live`, `stream_batches` |

How to read a result:

- `is_final = false`: the deadline has not passed. A missing record shows as `pending`; a duplicate or a wrong amount
  shows at once.
- `is_final = true`: the deadline (end of the cutoff date plus `grace_minutes`) has passed.
- `revision`: how often a final result changed because a record was delivered after the deadline.

## Run it

The batch data must exist first: follow the quick start in the [main README](../README.md). The commands below need both
Compose files. Set this once in every PowerShell window you use:

```powershell
$env:COMPOSE_FILE = "docker-compose.yml;docker-compose.streaming.yml"
```

```powershell
docker compose up -d --build
```

Start from zero. This empties the `upi.*` topics and deletes `lake/streaming/` and the `stream_*` tables. Batch data is
not touched. Stop the streaming job first if it is running:

```powershell
docker compose exec stream python /opt/project/streaming/reset.py
```

Start the job (runs until Ctrl+C):

```powershell
docker compose exec stream python /opt/project/streaming/stream_job.py
```

In a second window, start the live replay (about 10 minutes):

```powershell
docker compose exec stream python /opt/project/streaming/replayer.py
```

Then watch the results at http://localhost:8000/docs, or here:

```powershell
Invoke-RestMethod http://localhost:8000/live/health
```

```powershell
Invoke-RestMethod http://localhost:8000/live/recon/2026-11-01/summary | ConvertTo-Json -Depth 4
```

```powershell
Invoke-RestMethod http://localhost:8000/live/payments/630500010598
```

That last payment is credited twice: it goes from `pending` to `duplicate`, and later becomes final. If `/live` returns
404 "Not Found" for every address, the API container still runs older code: `docker compose restart api`.

In a hurry? `replayer.py --no-wait` sends everything in about 20 seconds, and `stream_job.py --available-now` processes it
and stops. `show_live.py` prints the results from Delta without the API.

## Checks

| Check | Proves | Needs |
| --- | --- | --- |
| `check_stream_cases.py` | 11 hand-made payment stories: late, repeated, conflicting, broken and out-of-order events, and a crash between Delta and Postgres | nothing |
| `check_stream_replay.py` | events equal the landing rows, two replays are identical, clock ticks are correct | two finished replays |
| `check_stream_silver.py` | streaming silver equals batch silver | a processed replay |
| `check_stream_recon.py` | live results equal batch and the answer key | a processed replay |
| `check_stream_postgres.py` | Postgres equals Delta, all columns | a processed replay |
| `check_stream_restart.py` | nothing is lost or doubled after 3 hard kills on a chaotic stream. **Resets the streaming data first** | job stopped; takes about 6 minutes |

```powershell
docker compose exec stream python /opt/project/tests/check_stream_recon.py
```

API tests:

```powershell
docker compose exec api pytest -q /app/tests/test_api_live.py
```

The silver, recon and Postgres checks also run as an Airflow DAG, logged in `GET /pipeline/runs`:

```powershell
docker compose exec airflow-scheduler airflow dags trigger stream_parity
```

## Results

Laptop, 16 cores, Spark in local mode, 10% of the payments (297,249 events). Measured with `measure.py`; raw numbers are in
`docs/metrics/stream_*.json`. Each number comes from one run, so expect some variation.

| Live-paced run (`stream_live.json`) | |
| --- | --- |
| Latency from Kafka to Postgres | 16.1 s median, 22.1 s p95, 27.9 s max |
| Micro-batch duration | 9.7 s median, 14.1 s max |
| Payments closed too early | 0 |
| Final results equal to batch | 98,297 of 98,297 |
| Duplicates visible before batch could run | 13 simulated hours earlier (median) |
| Wrong amounts and reversals visible before batch could run | 9 simulated hours earlier (median) |

"Before batch could run" compares with the end of the cutoff date, when that day's files are complete.

| Catching up on a backlog, 50,000 events per micro-batch | Events per second |
| --- | --- |
| Sources processed one after another (S3, no Postgres), from its log | about 2,000 |
| Sources in parallel, with Postgres (`stream_backlog_before.json`) | 2,760 |
| Plus fewer tasks for reading the Delta log (`stream_backlog.json`) | 3,070 |

What was tuned, and why:

- **Parallel sources.** Bronze and silver of the three sources are independent, so they run at the same time.
- **Fewer tasks.** Delta reads its transaction log with 50 tasks and Spark shuffles into 200 partitions by default. For
  tables this small, starting the tasks costs more than the work.
- **Compaction.** Every 40 micro-batches the job merges small files (about 6 s). It runs inside the job, between two
  micro-batches, so it never conflicts with the job's own `MERGE`. Old files stay until a `VACUUM`, which is not automated.

## Limits

- Small micro-batches still take about 9 s, mostly many small reads and writes on object storage. That is the main part
  of the latency.
- Processing is at-least-once with idempotent writes, not exactly-once.
- One Spark process and one Kafka broker: a restart recovers, but there is no failover.
- A payment that never gets a ledger event is not reported, as in batch.
