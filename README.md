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
