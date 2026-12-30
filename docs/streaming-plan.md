# Streaming project design (approved 2026-12-29, S1-S6 built)

This repo will hold two projects on the same UPI reconciliation problem:

| | Batch (D0-D10) | Streaming (S1-S6) |
| --- | --- | --- |
| Question it answers | "What is the final result for this business date?" | "What do we know about this payment right now?" |
| Input | Daily files in `landing/` | Kafka events replayed from those same files |
| Code | `pipeline/`, `dags/` | `streaming/` |
| Lake paths | `bronze/`, `silver/`, `gold/` | `streaming/bronze/`, `streaming/silver/`, `streaming/gold/` |
| Postgres tables | existing tables | new tables prefixed `stream_` |
| Start command | `docker compose up -d` | the same, plus `-f docker-compose.streaming.yml` |
| Authority | **Final result** | Early view, checked against batch |

Batch never depends on streaming. Streaming reuses only the shared rules: the silver contracts
(`pipeline/silver/rules.py`), the decision table (`recon_rules.yaml`) and the functions that apply them.

## Fixed rule: everything is free
Both projects run locally in Docker with free, open-source tools. No cloud accounts, no paid services, no trials
and no licence keys. Any new tool must meet this rule before it is proposed.

## Data flow

```
landing files (already generated)
      |
   replayer            sends rows as events, in simulated time
      |
   Kafka               topics: ledger, settlement, bank (clock ticks travel inside them)
      |
   one Spark Structured Streaming query, per micro-batch:
      1. append raw events             -> streaming/bronze
      2. validate, type, dedup         -> streaming/silver (bad rows to quarantine)
      3. reconcile the changed RRNs    -> streaming/gold/recon_live
      4. upsert the same rows          -> Postgres stream_recon_live
      |
   FastAPI /live/...

   parity check: streaming final statuses  vs  batch gold  vs  ground-truth labels
```

## Design decisions

**Replay the batch files; do not write a second generator.** Both projects then see exactly the same
records, so their results can be compared one payment at a time. Ledger rows have a real `txn_ts`.
Settlement and bank rows only have a date, so the replayer gives each a repeatable time on that date
(hash-based, like the generator). For development it replays a fixed sample of RRNs.

**Simulated clock.** Waiting for T+1 in real time would take days, so one business day is squeezed into a
few minutes (configurable). After each slice of events the replayer sends a clock tick into **every partition** of
every topic, meaning "everything up to this time is in front of me". The job's time is the *slowest* partition's
latest tick. Flink watermarks work the same way.

The first version used a separate clock topic. With a large backlog the clock was read ahead of the payments, and
15,921 payments were closed too early and corrected afterwards. Kafka only keeps order inside a partition, so the
time signal has to travel in the same partitions as the data.

**Recompute, do not count.** For each micro-batch, take the RRNs present in it, read all their silver records,
and rebuild their evidence with the same logic as batch. Adding to running counters would double count when Spark
retries a micro-batch; recomputing gives the same answer every time. It also handles events in any order.

**Deadlines.** No event ever says "the credit did not arrive". A payment closes when the clock passes the
end of its cutoff date (`business_date + settlement_lag_days`) plus a short grace period. Every micro-batch also
picks up payments that just passed their deadline. Clock events keep micro-batches running when payments go quiet.

**Still exactly seven statuses, plus `is_final`.**

| Situation | Status shown | `is_final` |
| --- | --- | --- |
| Before the deadline, a settlement or bank record is still missing | `pending` | false |
| Before the deadline, evidence shows any other result | that status (e.g. `duplicate`) | false |
| Deadline passed | result of the full decision table | true |
| An event dated within the cutoff is delivered after closing | recomputed, `revision` + 1 | true |

**One streaming query, not one per layer.** One Spark process suits a laptop and is easy to follow.
The tradeoff is that layers cannot scale or restart separately.

**Retries.** `foreachBatch` can run a micro-batch twice, so each write must tolerate it: bronze uses Delta's
`txnAppId`/`txnVersion`, silver and gold use `MERGE` on the key, and Postgres uses `ON CONFLICT DO UPDATE`.
The rows for Postgres are found by the `_batch_id` stored in Delta, not by "what did I just change": if the job dies
between Delta and Postgres, the repeated micro-batch changes nothing in Delta but still finds the rows to copy.

**Parallel sources.** Bronze and silver of the three sources do not depend on each other, so they run at the same time.

**Quality gate.** Batch can stop a bad day; a stream cannot wait for the day to end. Bad rows are quarantined
as they arrive and the quarantine rate is reported. The batch gate stays the final word.

## New pieces (approved)

| Piece | Proposal | Why |
| --- | --- | --- |
| Broker | `apache/kafka:4.3.2`, single node, no ZooKeeper | Official image and the best-known tool |
| Spark connector | `spark-sql-kafka-0-10_2.12:3.5.3`, `spark-token-provider-kafka-0-10_2.12:3.5.3`, `kafka-clients:3.4.1`, `commons-pool2:2.11.1` | The versions Spark 3.5.3 is built with |
| Containers | `kafka`, `stream` (a thin image on top of the existing Spark image, which stays unchanged) | Separate from Airflow |
| Folder and file | `streaming/`, `docker-compose.streaming.yml` | Keeps the two projects apart |

No new Python library: the replayer uses Spark's own Kafka writer. Broker and connector have not been run together
yet; S1 tests that first.

**One change to batch code:** `build_evidence` in `pipeline/recon/reconcile.py` reads silver tables itself. It would
be split so the evidence logic accepts DataFrames, and both projects call it. The batch checks must give the same
fingerprints before and after.

## Milestones

| Step | Build | Done when |
| --- | --- | --- |
| S1 | Kafka, connector, replayer | Events sent per topic equal the landing rows selected; replaying twice sends identical events |
| S2 | Streaming bronze and silver | For the replayed RRNs, silver equals batch silver (ignoring lineage columns) |
| S3 | Live recon: evidence split, deadlines, `is_final`, revisions | Final statuses equal batch; batch fingerprints unchanged |
| S4 | Postgres upserts and `/live` endpoints | API tests pass; Postgres equals streaming gold |
| S5 | Failure tests and Airflow parity DAG | Results are unchanged after a kill and restart, duplicate delivery, shuffled order and late delivery |
| S6 | Latency and throughput numbers, file compaction, streaming README | p50/p95 latency and maximum sustained events/s recorded |

If time is short, drop the parity DAG first (the check still runs by hand), then the `/live` endpoints.

### Endpoints (S4)
- `GET /live/recon/{date}/summary` - counts per status, split into provisional and final
- `GET /live/payments/{rrn}` - current status, evidence, `is_final`, `revision`
- `GET /live/health` - last micro-batch, seconds since its commit, simulated time reached

## Metrics to record
- Latency: from Kafka timestamp to Postgres commit, p50 and p95, in real seconds
- Highest event rate at which the query keeps up
- Parity with batch and accuracy against ground truth, on final statuses
- How much earlier a duplicate or mismatch is visible than in the daily batch, in simulated time

## Risks
- **Memory.** Docker has 12 GB on this laptop. Do not run the batch DAG and the stream together during development.
- **Small files.** Every micro-batch writes files. The query runs Delta `OPTIMIZE` itself every N batches, so
  compaction never conflicts with its own `MERGE`.
- **Realism.** Settlement reports usually arrive as files per cycle, not single events. The README must say this
  is a simulation.
- **MERGE cost.** It grows with table size. Limit reads and merges to the dates in the micro-batch, and measure.

## Out of scope
Real NPCI integration, fraud detection (separate project), Flink, a schema registry, a multi-broker cluster,
live dashboards, and end-to-end exactly-once claims. The claim is at-least-once processing with idempotent writes.
