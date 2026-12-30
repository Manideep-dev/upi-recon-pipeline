# Resume bullets and interview talking points

Every number here comes from a run recorded in this repo (README, `docs/performance.md`, `docs/metrics/`).
All data is synthetic.

## Resume bullets

Pick 3-4. Each one is a claim you can back with a run command.

- Built a daily **UPI payment reconciliation pipeline** (PySpark, Delta Lake, Airflow, PostgreSQL, FastAPI on
  Docker Compose) that matches 1M+ transactions across a platform ledger, an NPCI-style settlement report and
  bank statement credits, and assigns each payment exactly one of 7 recon statuses.
- Designed a **config-driven reconciliation engine** (an ordered decision table in YAML, first match wins) with
  a T+1 settlement cutoff; validated against a ground-truth answer key at **100% accuracy on up to 9.8M payments,
  catching all 323,918 injected faults with zero false alarms**.
- Built a **medallion lakehouse** (bronze/silver/gold on MinIO S3) with schema contracts, quarantine of bad rows
  with reasons, a data quality report and a pipeline-stopping quality gate; separated file-delivery duplicates
  (removed) from paid-twice business duplicates (flagged).
- Orchestrated with **Airflow**: a daily DAG and a **parameterised, idempotent backfill DAG** (Delta
  `replaceWhere`, transactional Postgres reloads), so retries and reruns give byte-identical results, verified
  by data fingerprints.
- Served results through a **FastAPI** service (recon summary, mismatches by merchant/type, merchant settlement,
  pipeline runs, backfill trigger via the Airflow REST API) with 22 pytest tests.
- Ran a **performance pass at 5M-10M rows**: fixed an out-of-memory failure and a small-file problem
  (1,400-1,800 files per table down to 7-9) by repartitioning writes by date, cutting the 5M pipeline from
  519 s to 431 s (-17%; recon -28%, Postgres load -51%) and scaling to 10M rows in 11 minutes end to end;
  measured skew and broadcast behaviour from physical plans.

## 60-second project summary

"A payment aggregator has to prove that every UPI payment it processed was settled by the network and actually
credited to the merchant's bank. I built that reconciliation as a daily batch pipeline. Three synthetic sources
land as daily files: our ledger, the settlement report and the bank statement. Bronze keeps them raw, silver
types and validates them and quarantines bad rows, and gold reconciles them on the RRN and gives every payment
one status, like matched, amount mismatch, missing in bank, duplicate or pending. The rules live in a YAML
decision table, not in code. Because I generated the data myself, I injected known faults and wrote an answer
key, so I can measure accuracy instead of claiming it: 100% at 1M, 5M and 10M rows. Airflow runs it daily and can
backfill any date range idempotently, results land in Postgres, and FastAPI serves them. Then I scaled it to
10M rows and fixed what broke."

## Questions you should expect, and your answers

**Why is RRN the join key?** It is the retrieval reference number that the payment network assigns and that
appears in all three records. The ledger's own `txn_id` never reaches the bank statement.

**How do you decide a status when several things are wrong?** The decision table is ordered and the first match
wins, so the order is the priority. Reversed comes first because after a reversal no payout is expected, so a
missing bank credit is correct. Duplicate outranks an amount mismatch because paying twice costs more. This is
tested with "two things wrong at once" cases in `tests/check_recon_rules.py`.

**How do you tell "pending" from "missing"?** The cutoff. Recon for business date D only looks at records up to
D+1, the normal T+1 cycle. If the network's T+1 report lists the payment as PENDING, it is pending; if there is
no line at all, it is missing in settlement. The cutoff also makes results stable: rerunning a date always sees
the same records.

**How do you know recon is correct?** The generator injects 7 fault types at known rates and writes a label per
payment with the expected status. `tests/check_recon.py` prints a confusion matrix, recall and precision per
status, detection rate and false alarms. It is 100% because generator and rules were designed together; the
value is regression safety: any change that breaks a case shows up as a number below 100%.

**What is the difference between the two kinds of duplicates?** An exact duplicate row is a file delivery glitch:
the same line twice. Silver removes it and records `_copies`. A business duplicate is two different settlement ids
and two bank credits for one payment: the merchant was paid twice. Silver keeps both rows and recon flags it.

**What does idempotent mean here, and how did you get it?** Rerunning any date range gives identical results.
Every Delta write uses `replaceWhere` on its dates, the Postgres load deletes and re-inserts the dates in one
transaction, and the generator uses hashes instead of `rand()`. Proven with fingerprints before and after reruns.
That is what makes Airflow retries and backfills safe.

**Why quarantine instead of dropping bad rows?** Nothing disappears without a reason: you can count, inspect and
replay them. And the quality gate stops the pipeline if more than 1% of a day is bad, so a broken file does not
reach recon looking like thousands of missing payments.

**What did the performance pass find?** At 5M rows the original pipeline ran out of heap. Writes after a
200-partition shuffle kept a Parquet writer open per date in every task and produced ~1,400 tiny files per table.
Repartitioning by the date column before each write gave one file per date, fixed the write memory problem and
cut the pipeline by 17% (Postgres load -51%, recon -28%). 2 GB was still too little for 16 cores, so memory was
raised to 6 GB as well.

**Did you use broadcast joins?** I checked the physical plans. For a daily run Spark already broadcasts the one
day of payments; for a 7-day backfill it uses sort-merge joins, which is right for 4.9M rows. Forcing a bigger
broadcast threshold did not change the plan, so I did not add a hint.

**What about skew?** The data is skewed: the top merchant has 12.6% of payments, and shuffling raw rows by
merchant would put 35x the median into one partition. But all joins are on RRN (max/median 1.01) and the merchant
summary uses map-side partial aggregation, so only ~49k partial rows are shuffled. No salting needed.

**How would this run in the cloud?** MinIO becomes S3 or ADLS, Spark runs on EMR, Glue or Databricks, Airflow
becomes MWAA or Databricks Workflows, Postgres becomes RDS. Only the Spark session config and the base path change;
the pipeline logic, rules and checks stay the same.

**What would you do next?** Real file arrival sensors instead of a fixed schedule, one Spark session per DAG run
to save JVM start-up, alerting on the quality gate and on exception rates, and a merchant dimension with
settlement accounts instead of the synthetic account-to-merchant mapping.

## Numbers to remember

| | |
| --- | --- |
| Statuses | 7, exactly one per payment |
| 1M run | 980,254 payments reconciled, 32,209 exceptions, 100% accuracy |
| 5M run | 4,900,428 payments, 161,928 faults caught, 100% accuracy, 0 false alarms |
| 10M run | 9,800,888 payments, 323,918 faults caught, 100% accuracy; 671 s bronze to Postgres |
| 5M pipeline | 519.5 s before, 431.3 s after (-17%) |
| Files per table | ~1,400-1,800 before, 7-9 after |
| Skew | top merchant 12.6% of payments; rrn partitions 1.01x even |
| Tests and checks | 22 API tests, rule unit checks, 8 data checks, all passing |

# Streaming project

Numbers come from `docs/metrics/stream_*.json` and the checks in `streaming/README.md`. All data is synthetic and the
events are replayed from files, so say "simulated live events", not "production traffic".

## Resume bullets

- Extended the batch reconciliation with a **live view on Kafka and Spark Structured Streaming** that shares the batch
  rules; final results for 98,297 payments were **identical to batch**, with a median latency of 16 s from Kafka to Postgres.
- Made the stream **crash-safe with idempotent writes** (Delta transaction ids, `MERGE`, Postgres upserts): after three
  hard kills under late, repeated and out-of-order events, no event was lost or stored twice.

## Questions you should expect, and your answers

**Why both batch and streaming?** They answer different questions. Streaming shows a duplicate or a wrong amount on the
same day. Batch works on complete files and gives the final numbers. A parity check proves that they agree.

**How do you detect that something is missing in a stream?** No event says "the credit did not arrive", so every payment
has a deadline: the end of its cutoff date plus a grace period. Until then a missing record is `pending` and
`is_final` is false. When the clock passes the deadline, the full decision table applies.

**What happens to a record that is delivered after the deadline?** If it is dated within the cutoff, the payment is
worked out again and `revision` goes up by one. If it is dated after the cutoff, it does not count, as in batch.

**Is it exactly-once?** No, and I would not claim it. A micro-batch can run twice, so it is at-least-once processing with
idempotent writes. The effect is that repeating a micro-batch changes nothing.

**What was the hardest bug?** The clock first had its own Kafka topic. With a large backlog, Spark read the clock ahead of
the payments and closed 15,921 of them too early (they were corrected later). Kafka keeps order only inside a partition,
so I now send a clock tick into every partition and use the slowest one. Flink watermarks work the same way.

**What if the job dies between Delta and Postgres?** The repeated micro-batch finds nothing left to change in Delta, so
"copy what I just changed" would skip those rows for ever. Each Delta row stores the id of the micro-batch that changed
it, and Postgres is filled from that id. A test crashes the job at exactly this point.

**Why not a stream-stream join?** Three-way outer joins with duplicates, late data and corrections need a lot of state and
are hard to explain. Recomputing the touched payments from silver reuses the batch logic and is safe to repeat. The price
is a fixed cost of several seconds per micro-batch.

**What limits the latency?** Each micro-batch takes about 10 s even when it is small, mostly many small Delta reads and
writes on object storage. If a few seconds were required, I would keep the state in the stream (Flink, or Spark's state
store) and write to Delta less often.
