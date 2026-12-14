"""Backfill DAG: reprocess any range of business dates on demand.

Parameterised by start_date and end_date (trigger with config, from the
Airflow UI, the CLI or POST /pipeline/backfill). Runs the same task chain as
the daily DAG over the whole range at once. Idempotent: every step replaces
only these dates, so backfilling a range twice gives identical results.

Trigger from the CLI:
    docker compose exec airflow-scheduler airflow dags trigger upi_recon_backfill \
        --conf '{"start_date": "2026-11-01", "end_date": "2026-11-07"}'
"""
import pendulum
from airflow import DAG
from airflow.models.param import Param

from recon_pipeline import DEFAULT_ARGS, build_recon_chain

with DAG(
    dag_id="upi_recon_backfill",
    description="Reprocess a range of business dates (parameterised, idempotent)",
    schedule=None,                     # manual / API trigger only
    start_date=pendulum.datetime(2026, 11, 1, tz="UTC"),
    catchup=False,
    is_paused_upon_creation=False,     # manual-only, so it is safe to leave on for the API
    max_active_runs=1,
    max_active_tasks=3,
    default_args=DEFAULT_ARGS,
    params={
        "start_date": Param("2026-11-01", type="string", format="date", description="First business date"),
        "end_date": Param("2026-11-07", type="string", format="date", description="Last business date"),
    },
    tags=["recon", "backfill"],
) as dag:
    build_recon_chain(dag, start="{{ params.start_date }}", end="{{ params.end_date }}")
