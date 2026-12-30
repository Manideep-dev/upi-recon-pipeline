"""S4 API tests for the /live endpoints, against the real Postgres tables.

Needs live results (streaming/stream_job.py has processed a replay).

Run:
    docker compose exec api pytest -q /app/tests/test_api_live.py
"""
import pytest
from fastapi.testclient import TestClient

from api import main
from api.db import fetch_one, table_exists

client = TestClient(main.app)


@pytest.fixture(scope="module")
def live_date():
    row = fetch_one("SELECT min(business_date) AS d FROM stream_recon_live") if table_exists("stream_recon_live") else None
    if not row or row["d"] is None:
        pytest.skip("No live results: run streaming/stream_job.py first")
    return row["d"].isoformat()


def test_summary_adds_up_and_matches_database(live_date):
    body = client.get(f"/live/recon/{live_date}/summary").json()
    db = fetch_one(
        "SELECT count(*) AS n, count(*) FILTER (WHERE is_final) AS f FROM stream_recon_live WHERE business_date = %s",
        (live_date,))
    assert body["total_payments"] == db["n"] == sum(s["provisional"] + s["final"] for s in body["by_status"])
    assert body["final_payments"] == db["f"]


def test_summary_unknown_date_is_404():
    assert client.get("/live/recon/2020-01-01/summary").status_code == 404


def test_summary_bad_date_is_422():
    assert client.get("/live/recon/not-a-date/summary").status_code == 422


@pytest.mark.parametrize("status", ["matched", "duplicate", "missing_in_bank"])
def test_payment(live_date, status):
    row = fetch_one("SELECT rrn, revision FROM stream_recon_live WHERE status = %s LIMIT 1", (status,))
    if row is None:
        pytest.skip(f"no {status} payment yet")
    body = client.get(f"/live/payments/{row['rrn']}").json()
    assert (body["rrn"], body["status"], body["revision"]) == (row["rrn"], status, row["revision"])
    if status == "duplicate":
        assert body["settled_sale_rows"] > 1 or body["bank_credits"] > 1
    if status == "missing_in_bank":
        assert body["bank_credits"] == 0 and body["is_final"]


def test_payment_unknown_rrn_is_404(live_date):
    assert client.get("/live/payments/000000000000").status_code == 404


def test_payment_bad_rrn_is_422():
    assert client.get("/live/payments/abc").status_code == 422


def test_health(live_date):
    body = client.get("/live/health").json()
    assert body["payments"] > 0 and body["not_final"] >= 0
    assert body["last_batch_id"] >= 0 and body["seconds_since_last_commit"] >= 0


def test_without_streaming_project_is_503(monkeypatch):
    monkeypatch.setattr(main, "table_exists", lambda name: False)
    for path in ("/live/health", "/live/recon/2026-11-01/summary", "/live/payments/000000000000"):
        assert client.get(path).status_code == 503
