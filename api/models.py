"""Pydantic models: the shape of every request and response."""
from datetime import date, datetime
from decimal import Decimal
from enum import Enum
from typing import List, Optional

from pydantic import BaseModel, Field, model_validator


class ReconStatus(str, Enum):
    """The seven recon statuses (CLAUDE.md)."""
    matched = "matched"
    amount_mismatch = "amount_mismatch"
    missing_in_settlement = "missing_in_settlement"
    missing_in_bank = "missing_in_bank"
    duplicate = "duplicate"
    reversed_or_refunded = "reversed_or_refunded"
    pending = "pending"


class ExceptionType(str, Enum):
    """Statuses that count as a mismatch (everything except matched)."""
    amount_mismatch = "amount_mismatch"
    missing_in_settlement = "missing_in_settlement"
    missing_in_bank = "missing_in_bank"
    duplicate = "duplicate"
    reversed_or_refunded = "reversed_or_refunded"
    pending = "pending"


class StatusTotal(BaseModel):
    status: ReconStatus
    payments: int
    amount: Decimal


class ReconSummary(BaseModel):
    business_date: date
    total_payments: int
    total_amount: Decimal
    matched_payments: int
    exception_payments: int
    match_rate: float
    by_status: List[StatusTotal]


class Mismatch(BaseModel):
    business_date: date
    rrn: str
    txn_id: str
    merchant_id: str
    ledger_amount: Decimal
    status: ExceptionType
    reason: str
    settlement_net_amount: Decimal
    bank_credited_amount: Decimal
    settled_sale_rows: int
    bank_credits: int


class MismatchPage(BaseModel):
    total: int
    limit: int
    offset: int
    items: List[Mismatch]


class MerchantSettlement(BaseModel):
    merchant_id: str
    business_date: date
    payments: int
    ledger_amount: Decimal
    matched_payments: int
    matched_amount: Decimal
    exception_payments: int
    exception_amount: Decimal
    settled_amount: Decimal
    bank_credited_amount: Decimal
    bank_minus_ledger: Decimal = Field(description="Negative: still owed to the merchant. Positive: overpaid.")
    match_rate: float
    payments_by_status: dict


class PipelineRun(BaseModel):
    run_id: str
    dag_id: str
    run_type: str
    data_start: date
    data_end: date
    status: str
    started_at: datetime
    finished_at: Optional[datetime]
    details: Optional[str]


class BackfillRequest(BaseModel):
    start_date: date
    end_date: date

    @model_validator(mode="after")
    def check_range(self):
        if self.end_date < self.start_date:
            raise ValueError("end_date must be on or after start_date")
        if (self.end_date - self.start_date).days > 30:
            raise ValueError("a backfill may cover at most 31 days")
        return self


class BackfillResponse(BaseModel):
    dag_id: str
    dag_run_id: str
    state: str
    start_date: date
    end_date: date
