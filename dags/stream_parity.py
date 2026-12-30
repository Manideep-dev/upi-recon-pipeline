"""Parity DAG: do the final streaming results equal the batch results?

Batch is the final word, so this is how streaming is audited. It runs the same check
scripts you can run by hand, and logs the run in pipeline_runs (GET /pipeline/runs).
Trigger it after a replay has finished:
    docker compose exec airflow-scheduler airflow dags trigger stream_parity

The DAG only exists when the streaming code is mounted (docker-compose.streaming.yml),
so the batch project on its own does not show it.
"""
import os

import pendulum
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

from recon_pipeline import DEFAULT_ARGS, _finish_run, _start_run

if os.path.isdir("/opt/project/streaming"):
    from streaming.common import load_config

    replay = load_config()["replay"]
    with DAG(
        dag_id="stream_parity",
        description="Compare final streaming results with batch",
        schedule=None,
        start_date=pendulum.datetime(2026, 11, 1, tz="UTC"),
        catchup=False,
        is_paused_upon_creation=False,  # manual only
        max_active_runs=1,
        max_active_tasks=1,             # each check starts a Spark JVM; keep memory in check
        default_args={**DEFAULT_ARGS, "retries": 0},  # a real difference will not go away by itself
        tags=["streaming", "check"],
    ) as dag:
        start = PythonOperator(
            task_id="start_run", python_callable=_start_run,
            op_kwargs={"run_id": "{{ run_id }}", "dag_id": "stream_parity", "run_type": "{{ dag_run.run_type }}",
                       "start": replay["start_date"], "end": replay["end_date"]},
        )
        checks = [
            BashOperator(task_id=name, bash_command=f"python /opt/project/tests/check_stream_{name}.py")
            for name in ("silver", "recon", "postgres")
        ]
        finish = PythonOperator(task_id="finish_run", python_callable=_finish_run, trigger_rule="all_done")
        start >> checks >> finish
