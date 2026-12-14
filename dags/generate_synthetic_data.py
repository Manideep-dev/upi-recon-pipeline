"""Manual DAG: (re)generate the synthetic source files in the landing zone.

Stands in for the three outside systems dropping their daily files. Settings
(row count, dates, fault rates) come from generator/config.yaml. Deterministic:
the same config always writes the same files.
"""
import pendulum
from airflow import DAG
from airflow.operators.bash import BashOperator

with DAG(
    dag_id="generate_synthetic_data",
    description="Write synthetic ledger, settlement and bank files + ground-truth labels",
    schedule=None,
    start_date=pendulum.datetime(2026, 11, 1, tz="UTC"),
    catchup=False,
    tags=["generator"],
) as dag:
    ledger = BashOperator(task_id="generate_ledger", bash_command="python /opt/project/generator/generate_ledger.py")
    downstream = BashOperator(
        task_id="generate_downstream", bash_command="python /opt/project/generator/generate_downstream.py"
    )
    ledger >> downstream
