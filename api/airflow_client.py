"""Triggers the Airflow backfill DAG through Airflow's stable REST API.

Kept in its own module so tests can replace it without a running Airflow.
Uses only the standard library (urllib).
"""
import base64
import json
import os
import urllib.error
import urllib.request

BACKFILL_DAG_ID = "upi_recon_backfill"


class AirflowError(Exception):
    pass


def trigger_backfill(start_date: str, end_date: str) -> dict:
    """POST /api/v1/dags/upi_recon_backfill/dagRuns with the date range as conf. Returns Airflow's answer."""
    url = f"{os.environ['AIRFLOW_URL']}/api/v1/dags/{BACKFILL_DAG_ID}/dagRuns"
    user, password = os.environ["AIRFLOW_ADMIN_USER"], os.environ["AIRFLOW_ADMIN_PASSWORD"]
    body = json.dumps({"conf": {"start_date": start_date, "end_date": end_date}}).encode()
    req = urllib.request.Request(url, data=body, method="POST")
    req.add_header("Content-Type", "application/json")
    req.add_header("Authorization", "Basic " + base64.b64encode(f"{user}:{password}".encode()).decode())
    try:
        with urllib.request.urlopen(req, timeout=15) as resp:
            return json.load(resp)
    except urllib.error.HTTPError as exc:
        raise AirflowError(f"Airflow answered {exc.code}: {exc.read().decode()[:300]}") from exc
    except urllib.error.URLError as exc:
        raise AirflowError(f"Airflow is not reachable: {exc.reason}") from exc
