"""Daily recon DAG: one run per business date.

Each run reconciles business date {{ ds }}: ledger files for that date and the
settlement/bank files of the next cycle (T+1). Scheduled @daily over the
synthetic date range; catchup=True means unpausing it processes every date
in the range, one run at a time, in order.

Try one date without the scheduler:
    docker compose exec airflow-scheduler airflow dags test upi_recon_daily 2026-11-03
"""
import pendulum
from airflow import DAG

from recon_pipeline import DEFAULT_ARGS, build_recon_chain

with DAG(
    dag_id="upi_recon_daily",
    description="Daily UPI reconciliation for one business date",
    schedule="@daily",
    # UTC on purpose: {{ ds }} is the logical date in UTC, and must equal the business date.
    start_date=pendulum.datetime(2026, 11, 1, tz="UTC"),
    end_date=pendulum.datetime(2026, 11, 7, tz="UTC"),
    catchup=True,
    max_active_runs=1,   # dates run in order: a day's settlement file also carries late rows of earlier days
    max_active_tasks=3,  # each task starts a Spark JVM; keep memory in check
    default_args=DEFAULT_ARGS,
    tags=["recon"],
) as dag:
    build_recon_chain(dag, start="{{ ds }}", end="{{ ds }}")
