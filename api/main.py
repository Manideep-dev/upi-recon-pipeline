"""D7: FastAPI service over the Postgres serving DB.

    GET  /health
    GET  /recon/{date}/summary            status totals for one business date
    GET  /mismatches?merchant=&type=&date=&limit=&offset=
    GET  /settlements/{merchant}/{date}   one merchant's daily settlement summary
    GET  /pipeline/runs?limit=            recent Airflow DAG runs
    POST /pipeline/backfill               trigger the Airflow backfill DAG for a date range

All reads are parameterised SQL on the tables load_postgres.py fills.
Interactive docs: http://localhost:8000/docs

Run (inside Docker Compose):
    docker compose up -d api
"""
from datetime import date
from typing import List, Optional

from fastapi import FastAPI, HTTPException, Path, Query

from api import airflow_client
from api.db import fetch_all, fetch_one
from api.models import (
    BackfillRequest, BackfillResponse, ExceptionType, MerchantSettlement, Mismatch, MismatchPage,
    PipelineRun, ReconStatus, ReconSummary, StatusTotal,
)

app = FastAPI(
    title="UPI Reconciliation API",
    description="Recon results and merchant settlement reports (synthetic data).",
    version="1.0.0",
)

MERCHANT_ID = Path(..., pattern=r"^M\d{5}$", description="Merchant id, e.g. M00001")


@app.get("/health")
def health() -> dict:
    fetch_one("SELECT 1 AS ok")
    return {"status": "ok"}


@app.get("/recon/{business_date}/summary", response_model=ReconSummary)
def recon_summary(business_date: date) -> ReconSummary:
    rows = fetch_all(
        "SELECT status, payments, ledger_amount FROM recon_daily_summary WHERE business_date = %s ORDER BY payments DESC",
        (business_date,),
    )
    if not rows:
        raise HTTPException(404, f"No recon results for {business_date}")
    total = sum(r["payments"] for r in rows)
    matched = sum(r["payments"] for r in rows if r["status"] == ReconStatus.matched.value)
    return ReconSummary(
        business_date=business_date,
        total_payments=total,
        total_amount=sum(r["ledger_amount"] for r in rows),
        matched_payments=matched,
        exception_payments=total - matched,
        match_rate=round(matched / total, 4),
        by_status=[StatusTotal(status=r["status"], payments=r["payments"], amount=r["ledger_amount"]) for r in rows],
    )


@app.get("/mismatches", response_model=MismatchPage)
def mismatches(
    merchant: Optional[str] = Query(None, pattern=r"^M\d{5}$", description="Merchant id"),
    type: Optional[ExceptionType] = Query(None, description="Mismatch type (any status except matched)"),
    business_date: Optional[date] = Query(None, alias="date", description="Business date"),
    limit: int = Query(100, ge=1, le=1000),
    offset: int = Query(0, ge=0),
) -> MismatchPage:
    # Build the WHERE clause from the filters given. Values always go in as parameters, never as text.
    where, params = [], []
    if merchant:
        where.append("merchant_id = %s")
        params.append(merchant)
    if type:
        where.append("status = %s")
        params.append(type.value)
    if business_date:
        where.append("business_date = %s")
        params.append(business_date)
    clause = ("WHERE " + " AND ".join(where)) if where else ""

    total = fetch_one(f"SELECT count(*) AS n FROM recon_exceptions {clause}", tuple(params))["n"]
    items = fetch_all(
        f"""SELECT business_date, rrn, txn_id, merchant_id, ledger_amount, status, reason,
                   settlement_net_amount, bank_credited_amount, settled_sale_rows, bank_credits
            FROM recon_exceptions {clause}
            ORDER BY business_date, rrn LIMIT %s OFFSET %s""",
        tuple(params) + (limit, offset),
    )
    return MismatchPage(total=total, limit=limit, offset=offset, items=[Mismatch(**r) for r in items])


@app.get("/settlements/{merchant}/{business_date}", response_model=MerchantSettlement)
def merchant_settlement(business_date: date, merchant: str = MERCHANT_ID) -> MerchantSettlement:
    row = fetch_one(
        "SELECT * FROM merchant_daily_summary WHERE merchant_id = %s AND business_date = %s",
        (merchant, business_date),
    )
    if row is None:
        raise HTTPException(404, f"No settlement summary for {merchant} on {business_date}")
    by_status = {s.value: row.pop(f"payments_{s.value}") for s in ReconStatus}
    return MerchantSettlement(**row, payments_by_status=by_status)


@app.get("/pipeline/runs", response_model=List[PipelineRun])
def pipeline_runs(limit: int = Query(20, ge=1, le=200)) -> List[PipelineRun]:
    rows = fetch_all("SELECT * FROM pipeline_runs ORDER BY started_at DESC LIMIT %s", (limit,))
    return [PipelineRun(**r) for r in rows]


@app.post("/pipeline/backfill", response_model=BackfillResponse, status_code=202)
def backfill(req: BackfillRequest) -> BackfillResponse:
    """Start the idempotent backfill DAG. 202 = accepted; follow it in GET /pipeline/runs."""
    try:
        run = airflow_client.trigger_backfill(req.start_date.isoformat(), req.end_date.isoformat())
    except airflow_client.AirflowError as exc:
        raise HTTPException(502, str(exc)) from exc
    return BackfillResponse(
        dag_id=airflow_client.BACKFILL_DAG_ID,
        dag_run_id=run["dag_run_id"],
        state=run.get("state", "queued"),
        start_date=req.start_date,
        end_date=req.end_date,
    )
