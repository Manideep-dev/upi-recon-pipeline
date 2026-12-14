"""Shared task chain for the recon DAGs (not a DAG itself).

    start_run
      -> ingest ledger, settlement, bank            (landing CSV -> bronze)
      -> silver ledger -> silver settlement, bank   (bronze -> silver; ledger first)
      -> quality_checks                             (stop if silver data quality failed)
      -> reconcile -> merchant_summary              (silver -> gold)
      -> load_postgres                              (gold -> serving DB)
    -> finish_run                                   (always runs; records success/failure)

Every step is one of the scripts you can also run by hand, and every step
replaces only its own dates, so a retry or a rerun is always safe (idempotent).

Dates are Jinja templates, so the same chain serves the daily DAG ({{ ds }})
and the backfill DAG ({{ params.start_date }} .. {{ params.end_date }}).
Settlement and bank are read for the same dates + settlement_lag_days (T+1).
"""
from datetime import timedelta

from airflow.exceptions import AirflowFailException
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

from pipeline.recon.reconcile import load_rules

PY = "python /opt/project"

DEFAULT_ARGS = {
    "owner": "data-team",
    "retries": 1,                       # safe, because every step is idempotent
    "retry_delay": timedelta(minutes=1),
}


def _start_run(run_id, dag_id, run_type, start, end):
    from datetime import date

    from pipeline.serving.runs import start_run

    if date.fromisoformat(end) < date.fromisoformat(start):
        raise AirflowFailException(f"end_date {end} is before start_date {start}")
    start_run(run_id, dag_id, run_type, date.fromisoformat(start), date.fromisoformat(end))


def _finish_run(**context):
    from pipeline.serving.runs import finish_run

    dag_run = context["dag_run"]
    failed = [
        ti.task_id for ti in dag_run.get_task_instances()
        if ti.task_id != "finish_run" and ti.state in ("failed", "upstream_failed")
    ]
    finish_run(dag_run.run_id, "failed" if failed else "success", ", ".join(failed))
    if failed:  # make the DAG run itself fail too
        raise AirflowFailException(f"Failed tasks: {', '.join(failed)}")


def build_recon_chain(dag, start: str, end: str) -> None:
    """Add the pipeline tasks to `dag` for business dates start..end (Jinja templates)."""
    lag = load_rules()["settlement_lag_days"]
    s_start = "{{ macros.ds_add(%s, %d) }}" % (start.strip("{} "), lag)
    s_end = "{{ macros.ds_add(%s, %d) }}" % (end.strip("{} "), lag)

    def bash(task_id, script, args):
        return BashOperator(task_id=task_id, bash_command=f"{PY}/{script} {args}", dag=dag)

    ledger_dates = f"--start-date {start} --end-date {end}"
    cycle_dates = f"--start-date {s_start} --end-date {s_end}"

    start_task = PythonOperator(
        task_id="start_run", python_callable=_start_run, dag=dag,
        op_kwargs={"run_id": "{{ run_id }}", "dag_id": dag.dag_id, "run_type": "{{ dag_run.run_type }}",
                   "start": start, "end": end},
    )
    ingest = {
        "ledger": bash("ingest_ledger", "pipeline/bronze/ingest.py", f"--source ledger {ledger_dates}"),
        "settlement": bash("ingest_settlement", "pipeline/bronze/ingest.py", f"--source settlement {cycle_dates}"),
        "bank": bash("ingest_bank", "pipeline/bronze/ingest.py", f"--source bank {cycle_dates}"),
    }
    silver = {
        "ledger": bash("silver_ledger", "pipeline/silver/transform.py", f"--source ledger {ledger_dates}"),
        "settlement": bash("silver_settlement", "pipeline/silver/transform.py", f"--source settlement {cycle_dates}"),
        "bank": bash("silver_bank", "pipeline/silver/transform.py", f"--source bank {cycle_dates}"),
    }
    quality = bash("quality_checks", "pipeline/silver/dq_gate.py", ledger_dates)
    recon = bash("reconcile", "pipeline/recon/reconcile.py", ledger_dates)
    summary = bash("merchant_summary", "pipeline/gold/merchant_summary.py", ledger_dates)
    load = bash("load_postgres", "pipeline/serving/load_postgres.py", ledger_dates)
    finish = PythonOperator(task_id="finish_run", python_callable=_finish_run, trigger_rule="all_done", dag=dag)

    start_task >> list(ingest.values())
    ingest["ledger"] >> silver["ledger"]
    # Silver settlement and bank are checked against the silver ledger, so the ledger goes first.
    [silver["ledger"], ingest["settlement"]] >> silver["settlement"]
    [silver["ledger"], ingest["bank"]] >> silver["bank"]
    list(silver.values()) >> quality >> recon >> summary >> load >> finish
