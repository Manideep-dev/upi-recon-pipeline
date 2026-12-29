# Streaming project

Live view of the same UPI reconciliation, running beside the batch pipeline. Design and milestones:
[docs/streaming-plan.md](../docs/streaming-plan.md). All data is synthetic, and the "live" events are
replayed from the batch landing files.

**Built so far: S1 to S3** (replayer, streaming bronze and silver, live recon). Next: S4, Postgres and the API.

The commands need both Compose files. Set this once per PowerShell window to keep them short:

```powershell
$env:COMPOSE_FILE = "docker-compose.yml;docker-compose.streaming.yml"
```

## S1: replay files as events

The landing files must exist first (see "generator" in the main README). Then start the services:

```powershell
docker compose up -d --build kafka kafka-init stream
```

Replay with live pacing (one simulated day per minute, about 10 minutes in total):

```powershell
docker compose exec stream python /opt/project/streaming/replayer.py
```

Or send everything at once (about 20 seconds):

```powershell
docker compose exec stream python /opt/project/streaming/replayer.py --no-wait
```

Watch events arrive:

```powershell
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic upi.ledger --max-messages 3
```

Check (needs two finished replays in Kafka):

```powershell
docker compose exec stream python /opt/project/tests/check_stream_replay.py
```

The check proves that the events equal the selected landing rows, that two replays send identical events,
that each payment's events are in time order, and that the clock moves forward past the last event.

Settings (sample size, dates, speed) are in `streaming/config.yaml`. The `rrn` is the Kafka key, so all
records of one payment on a topic stay in order.

## S2 and S3: bronze, silver and live recon

One Spark job does all three steps for every micro-batch (`streaming/process.py`):

| Step | File | Table under `s3a://lake/streaming/` |
| --- | --- | --- |
| Save raw events | `bronze.py` | `bronze/<source>`, `bronze/clock` |
| Validate, type, dedup (batch rules) | `silver.py` | `silver/<source>`, `silver/_quarantine/<source>` |
| Reconcile the changed payments (batch rules + deadline) | `recon.py` | `gold/recon_live` |

Start from zero (empties the `upi.*` topics and deletes `lake/streaming/`; batch data is not touched).
Stop the streaming job and the replayer first:

```powershell
docker compose exec stream python /opt/project/streaming/reset.py
```

Start the job. It keeps running until Ctrl+C:

```powershell
docker compose exec stream python /opt/project/streaming/stream_job.py
```

In a second window (set `COMPOSE_FILE` there too), start the replayer, then look at the live results:

```powershell
docker compose exec stream python /opt/project/streaming/replayer.py
```

```powershell
docker compose exec stream python /opt/project/streaming/show_live.py
```

For a quick run without live pacing, use `replayer.py --no-wait`, then `stream_job.py --available-now`.

### How to read a live result

- `is_final = false`: the deadline has not passed. A missing record shows as `pending`; a duplicate or a wrong
  amount shows at once.
- `is_final = true`: the simulated clock passed the end of the cutoff date plus `grace_minutes`.
- `revision`: how often a final result changed because a record was delivered after the deadline.

### Checks

```powershell
docker compose exec stream python /opt/project/tests/check_stream_silver.py
```

```powershell
docker compose exec stream python /opt/project/tests/check_stream_recon.py
```

```powershell
docker compose exec stream python /opt/project/tests/check_stream_cases.py
```

The first two need a finished replay and compare every row with the batch tables (the recon check also uses the
answer key). The third needs no replay: it sends hand-made late, repeated, conflicting and broken events through
the same code.
