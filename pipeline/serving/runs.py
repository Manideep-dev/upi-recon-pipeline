"""Pipeline run log in Postgres (table pipeline_runs), served by GET /pipeline/runs.

Each Airflow DAG run calls start_run() in its first task and finish_run() in
its last task. Re-running the same Airflow run overwrites its row.
"""
from datetime import date

from pipeline.serving.db import connect, ensure_schema


def start_run(run_id: str, dag_id: str, run_type: str, data_start: date, data_end: date) -> None:
    conn = connect()
    try:
        with conn, conn.cursor() as cur:
            ensure_schema(conn)
            cur.execute(
                """
                INSERT INTO pipeline_runs (run_id, dag_id, run_type, data_start, data_end, status, started_at)
                VALUES (%s, %s, %s, %s, %s, 'running', now())
                ON CONFLICT (run_id) DO UPDATE SET
                    status = 'running', data_start = EXCLUDED.data_start, data_end = EXCLUDED.data_end,
                    started_at = now(), finished_at = NULL, details = NULL
                """,
                (run_id, dag_id, run_type, data_start, data_end),
            )
    finally:
        conn.close()


def finish_run(run_id: str, status: str, details: str = "") -> None:
    conn = connect()
    try:
        with conn, conn.cursor() as cur:
            cur.execute(
                "UPDATE pipeline_runs SET status = %s, finished_at = now(), details = %s WHERE run_id = %s",
                (status, details or None, run_id),
            )
    finally:
        conn.close()
