"""D7 API tests (pytest + FastAPI TestClient) against the real Postgres serving DB.

Needs the serving tables loaded (load_postgres.py or a recon DAG run).
The backfill endpoint's call to Airflow is replaced by a fake, so these tests
never start a real pipeline run.

Run:
    docker compose exec api pytest -q /app/tests/test_api.py
"""
import pytest
from fastapi.testclient import TestClient

from api import airflow_client
from api.db import fetch_one
from api.main import app

client = TestClient(app)


@pytest.fixture(scope="module")
def loaded_date():
    row = fetch_one("SELECT min(business_date) AS d FROM recon_daily_summary")
    if row["d"] is None:
        pytest.skip("Postgres serving DB is empty: run load_postgres.py first")
    return row["d"].isoformat()


@pytest.fixture(scope="module")
def big_merchant(loaded_date):
    return fetch_one(
        "SELECT merchant_id FROM merchant_daily_summary WHERE business_date = %s ORDER BY payments DESC LIMIT 1",
        (loaded_date,),
    )["merchant_id"]


def test_health():
    assert client.get("/health").json() == {"status": "ok"}


# ---------------------------------------------------------- /recon/{date}/summary
def test_summary_totals_add_up(loaded_date):
    body = client.get(f"/recon/{loaded_date}/summary").json()
    assert body["total_payments"] == sum(s["payments"] for s in body["by_status"])
    assert body["matched_payments"] + body["exception_payments"] == body["total_payments"]
    assert {s["status"] for s in body["by_status"]} <= {
        "matched", "amount_mismatch", "missing_in_settlement", "missing_in_bank",
        "duplicate", "reversed_or_refunded", "pending",
    }
    assert 0 < body["match_rate"] <= 1


def test_summary_matches_database(loaded_date):
    db = fetch_one("SELECT sum(payments) AS n FROM recon_daily_summary WHERE business_date = %s", (loaded_date,))
    assert client.get(f"/recon/{loaded_date}/summary").json()["total_payments"] == db["n"]


def test_summary_unknown_date_is_404():
    assert client.get("/recon/2020-01-01/summary").status_code == 404


def test_summary_bad_date_is_422():
    assert client.get("/recon/not-a-date/summary").status_code == 422


# ------------------------------------------------------------------ /mismatches
def test_mismatches_filter_by_type():
    body = client.get("/mismatches", params={"type": "duplicate", "limit": 50}).json()
    assert body["total"] > 0
    assert all(item["status"] == "duplicate" for item in body["items"])
    db = fetch_one("SELECT count(*) AS n FROM recon_exceptions WHERE status = 'duplicate'")
    assert body["total"] == db["n"]


def test_mismatches_filter_by_merchant_and_date(loaded_date, big_merchant):
    body = client.get("/mismatches", params={"merchant": big_merchant, "date": loaded_date}).json()
    assert body["total"] > 0
    assert all(i["merchant_id"] == big_merchant and i["business_date"] == loaded_date for i in body["items"])


def test_mismatches_never_include_matched():
    body = client.get("/mismatches", params={"limit": 1000}).json()
    assert all(item["status"] != "matched" for item in body["items"])


def test_mismatches_paging():
    first = client.get("/mismatches", params={"limit": 5, "offset": 0}).json()["items"]
    second = client.get("/mismatches", params={"limit": 5, "offset": 5}).json()["items"]
    assert len(first) == len(second) == 5
    assert not {i["rrn"] for i in first} & {i["rrn"] for i in second}


@pytest.mark.parametrize("params", [{"type": "matched"}, {"type": "lost"}, {"merchant": "X1"}, {"limit": 0}])
def test_mismatches_bad_filters_are_422(params):
    assert client.get("/mismatches", params=params).status_code == 422


# --------------------------------------------------- /settlements/{merchant}/{date}
def test_settlement_for_merchant(loaded_date, big_merchant):
    body = client.get(f"/settlements/{big_merchant}/{loaded_date}").json()
    assert body["merchant_id"] == big_merchant
    assert sum(body["payments_by_status"].values()) == body["payments"]
    assert body["matched_payments"] + body["exception_payments"] == body["payments"]
    assert body["payments_by_status"]["matched"] == body["matched_payments"]


def test_settlement_unknown_merchant_is_404(loaded_date):
    assert client.get(f"/settlements/M99999/{loaded_date}").status_code == 404


def test_settlement_bad_merchant_id_is_422(loaded_date):
    assert client.get(f"/settlements/merchant1/{loaded_date}").status_code == 422


# --------------------------------------------------------------- /pipeline/...
def test_pipeline_runs_listed():
    runs = client.get("/pipeline/runs", params={"limit": 5}).json()
    assert isinstance(runs, list)
    for run in runs:
        assert run["status"] in {"running", "success", "failed"}
        assert run["data_start"] <= run["data_end"]


def test_backfill_triggers_airflow(monkeypatch):
    calls = []

    def fake_trigger(start, end):
        calls.append((start, end))
        return {"dag_run_id": "manual__test", "state": "queued"}

    monkeypatch.setattr(airflow_client, "trigger_backfill", fake_trigger)
    resp = client.post("/pipeline/backfill", json={"start_date": "2026-11-02", "end_date": "2026-11-03"})
    assert resp.status_code == 202
    assert resp.json()["dag_run_id"] == "manual__test"
    assert calls == [("2026-11-02", "2026-11-03")]


def test_backfill_airflow_down_is_502(monkeypatch):
    def broken(start, end):
        raise airflow_client.AirflowError("Airflow is not reachable")

    monkeypatch.setattr(airflow_client, "trigger_backfill", broken)
    assert client.post("/pipeline/backfill", json={"start_date": "2026-11-02", "end_date": "2026-11-02"}).status_code == 502


@pytest.mark.parametrize("body", [
    {"start_date": "2026-11-05", "end_date": "2026-11-01"},   # end before start
    {"start_date": "2026-01-01", "end_date": "2026-03-01"},   # longer than 31 days
    {"start_date": "2026-11-01"},                             # missing end_date
])
def test_backfill_bad_request_is_422(body):
    assert client.post("/pipeline/backfill", json=body).status_code == 422
