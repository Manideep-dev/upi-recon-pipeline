# Architecture

All data is synthetic. File formats are simplified and are not real NPCI layouts.

## Data flow

```mermaid
flowchart LR
    subgraph sources["Source systems (synthetic generator)"]
        L["Platform ledger<br/>CSV per business date"]
        S["NPCI / acquirer settlement report<br/>CSV per settlement date (T+1)"]
        B["Bank statement credits<br/>CSV per value date"]
        GT[("Ground-truth labels<br/>expected status per payment")]
    end

    subgraph lake["Lakehouse on MinIO (s3a://lake), Delta Lake"]
        BR[("Bronze<br/>raw strings + lineage")]
        SI[("Silver<br/>typed, deduplicated, validated")]
        Q[("Quarantine + DQ report")]
        GO[("Gold<br/>recon_results, recon_exceptions,<br/>merchant_daily_summary")]
    end

    PG[("PostgreSQL 'recon'<br/>serving tables + pipeline_runs")]
    API["FastAPI<br/>summary, mismatches, settlements,<br/>runs, backfill"]
    AF{{"Airflow<br/>daily DAG + backfill DAG"}}

    L --> BR
    S --> BR
    B --> BR
    BR -->|"contracts, dedup"| SI
    BR -.->|"bad rows + reasons"| Q
    SI -->|"quality gate, then recon on rrn<br/>(YAML decision table, T+1 cutoff)"| GO
    GT -.->|"validates accuracy"| GO
    GO -->|"delete + COPY in one transaction"| PG
    PG --> API
    API -->|"POST /pipeline/backfill<br/>(Airflow REST API)"| AF
    AF -.->|"runs every step"| BR
```

## Components

| Layer | Code | Output | Idempotency |
| --- | --- | --- | --- |
| Generator | `generator/` | landing CSVs, ground-truth labels | hash-based randomness: same seed, same files |
| Bronze | `pipeline/bronze/ingest.py` | `bronze/{ledger,settlement,bank}` | Delta `replaceWhere` on the dates |
| Silver | `pipeline/silver/transform.py`, `rules.py` | `silver/*`, `silver/_quarantine/*`, `silver/_dq_report` | Delta `replaceWhere` |
| Quality gate | `pipeline/silver/dq_gate.py` | pass / stop the run | read-only |
| Recon | `pipeline/recon/reconcile.py`, `recon_rules.yaml` | `gold/recon_results`, `gold/recon_exceptions` | `replaceWhere` + fixed T+1 cutoff |
| Merchant summary | `pipeline/gold/merchant_summary.py` | `gold/merchant_daily_summary` | `replaceWhere` |
| Serving | `pipeline/serving/load_postgres.py` | Postgres `recon` tables | delete + insert in one transaction |
| Orchestration | `dags/` | daily, backfill and generator DAGs; `pipeline_runs` log | every task replaces only its dates |
| API | `api/` | REST endpoints on Postgres | read-only (backfill triggers Airflow) |

## Runtime

One Docker Compose stack on a laptop: MinIO, Postgres (Airflow metadata + `recon`), Airflow 2.10
(LocalExecutor) whose image also carries Java 17, PySpark 3.5 and Delta 3.2, and the FastAPI service.
Spark runs in local mode inside the Airflow scheduler, one Spark session per task.

## Cloud mapping

| Local | AWS | Azure | Databricks |
| --- | --- | --- | --- |
| MinIO `s3a://` | S3 | ADLS Gen2 `abfss://` | Unity Catalog volumes / tables |
| Spark local mode | EMR / Glue | Synapse Spark | Databricks jobs |
| Airflow | MWAA | Data Factory (managed Airflow) | Databricks Workflows |
| Postgres | RDS / Aurora | Azure Database for PostgreSQL | Databricks SQL warehouse |
| FastAPI container | ECS / Lambda | Container Apps / Functions | Databricks Apps |
| `.env` | Secrets Manager | Key Vault | Databricks secrets |

Only `pipeline/spark_session.py` (credentials, endpoint) and the lake base path would change; the
pipeline steps, recon rules and checks stay the same.
