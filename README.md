# upi-recon-pipeline
A daily batch pipeline that reconciles UPI/payment transactions across three sources (platform ledger, NPCI/acquirer settlement report, bank credits), flags every mismatch, and serves merchant settlement reports through a FastAPI layer.

> All data is synthetic. File formats are simplified and are **not** real NPCI layouts.

## Local stack (Docker Compose)

| Service | What it does | URL |
| --- | --- | --- |
| `minio` | S3-compatible lake storage (`s3a://lake/...`) | API http://localhost:9000, console http://localhost:9001 |
| `minio-init` | One-shot: creates the `lake` bucket | - |
| `postgres` | Airflow metadata DB (`airflow`) + serving DB (`recon`) | localhost:5432 |
| `airflow-init` | One-shot: migrates the Airflow DB, creates the admin user | - |
| `airflow-webserver` | Airflow UI | http://localhost:8080 |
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
docker compose exec airflow-scheduler python /opt/project/pipeline/bronze/ingest_ledger.py --start-date 2026-11-01 --end-date 2026-11-07
```

```powershell
docker compose exec airflow-scheduler python /opt/project/tests/check_ledger_bronze.py
```

The check validates row counts, uniqueness, formats, ranges, the failed share and merchant skew (11 checks), and prints a fingerprint of the data. Rerunning the generator and ingest gives the same counts and fingerprint.

| Metric (1M rows, laptop) | Value |
| --- | --- |
| Generate ledger CSVs | ~11 s |
| Ingest to bronze Delta | ~16-18 s |
