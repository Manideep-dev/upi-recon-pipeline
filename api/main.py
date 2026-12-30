"""D7: FastAPI service over the Postgres serving DB.

    GET  /health
    GET  /recon/{date}/summary            status totals for one business date
    GET  /mismatches?merchant=&type=&date=&limit=&offset=
    GET  /settlements/{merchant}/{date}   one merchant's daily settlement summary
    GET  /pipeline/runs?limit=            recent Airflow DAG runs
    POST /pipeline/backfill               trigger the Airflow backfill DAG for a date range

    Streaming project (streaming/), live and possibly still changing:
    GET  /live/recon/{date}/summary       counts per status, provisional and final
    GET  /live/payments/{rrn}             current status of one payment
    GET  /live/health                     how fresh the live results are

All reads are parameterised SQL on the tables load_postgres.py (batch) and
streaming/serving.py (live) fill.
Interactive docs: http://localhost:8000/docs

Run (inside Docker Compose):
    docker compose up -d api
"""
from datetime import date
from typing import List, Optional

from fastapi import FastAPI, HTTPException, Path, Query

from api import airflow_client
from api.db import fetch_all, fetch_one, table_exists
from api.models import (
    BackfillRequest, BackfillResponse, ExceptionType, MerchantSettlement, Mismatch, MismatchPage,
    LiveHealth, LivePayment, LiveStatusTotal, LiveSummary, PipelineRun, ReconStatus, ReconSummary, StatusTotal,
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


# ------------------------------------------------ streaming project (/live)
def require_live_tables() -> None:
    """The API also runs without the streaming project; then these tables do not exist."""
    if not table_exists("stream_recon_live"):
        raise HTTPException(503, "No live results: the streaming job has not been started (see streaming/README.md)")


@app.get("/live/recon/{business_date}/summary", response_model=LiveSummary)
def live_summary(business_date: date) -> LiveSummary:
    require_live_tables()
    rows = fetch_all(
        """SELECT status, count(*) FILTER (WHERE NOT is_final) AS provisional,
                  count(*) FILTER (WHERE is_final) AS final, sum(ledger_amount) AS amount
           FROM stream_recon_live WHERE business_date = %s GROUP BY status ORDER BY count(*) DESC""",
        (business_date,),
    )
    if not rows:
        raise HTTPException(404, f"No live results for {business_date}")
    final = sum(r["final"] for r in rows)
    return LiveSummary(
        business_date=business_date,
        total_payments=final + sum(r["provisional"] for r in rows),
        final_payments=final,
        by_status=[LiveStatusTotal(**r) for r in rows],
    )


@app.get("/live/payments/{rrn}", response_model=LivePayment)
def live_payment(rrn: str = Path(..., pattern=r"^\d{12}$", description="12-digit rrn")) -> LivePayment:
    require_live_tables()
    row = fetch_one("SELECT * FROM stream_recon_live WHERE rrn = %s", (rrn,))
    if row is None:
        raise HTTPException(404, f"No live result for rrn {rrn}")
    return LivePayment(**row)


@app.get("/live/health", response_model=LiveHealth)
def live_health() -> LiveHealth:
    require_live_tables()
    last = fetch_one(
        """SELECT batch_id, committed_at, extract(epoch FROM now() - committed_at) AS age, sim_time
           FROM stream_batches ORDER BY batch_id DESC LIMIT 1"""
    ) or {}
    counts = fetch_one("SELECT count(*) AS n, count(*) FILTER (WHERE NOT is_final) AS open FROM stream_recon_live")
    return LiveHealth(
        last_batch_id=last.get("batch_id"), last_commit_at=last.get("committed_at"),
        seconds_since_last_commit=last.get("age"), simulated_time=last.get("sim_time"),
        payments=counts["n"], not_final=counts["open"],
    )
