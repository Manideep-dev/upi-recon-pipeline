"""Silver contracts: the typed schema, key and quality rules for each source.

Everything silver promises about a table is written down here, in one place,
so the transform code stays generic and the rules are easy to review.

Per source:
    date_col     partition column (already a DATE in bronze)
    key          natural key: exactly one row per key in silver
    columns      business column -> silver type (bronze has them all as strings)
    required     columns that must not be null
    allowed      column -> the only values allowed
    patterns     column -> regex the raw string must match
    amount_max   upper bound for amount (amount must also be > 0)

Rows that break a rule go to quarantine with the reason, never silently dropped.
"""

# UPI caps a normal person-to-merchant payment at INR 1,00,000. Anything above
# is not a believable UPI amount, so it is a data error, not a recon finding.
UPI_AMOUNT_MAX = 100000

# If more than this share of a day's bronze rows is quarantined, the load
# fails AFTER writing quarantine + report. A broken file should stop the
# pipeline, not flow into recon looking like thousands of "missing" payments.
MAX_QUARANTINE_SHARE = 0.01

# A settlement or bank record refers to a payment at most this many days older
# than the record's own date (T+1 cycle plus late arrivals). The referential check
# reads only those ledger dates instead of the whole ledger (D8: partition pruning).
REFERENCE_LOOKBACK_DAYS = 7

RRN_PATTERN = r"^\d{12}$"

SOURCES = {
    "ledger": {
        "date_col": "business_date",
        "key": ["txn_id"],
        "columns": {
            "txn_id": "string",
            "order_id": "string",
            "rrn": "string",
            "merchant_id": "string",
            "payer_vpa": "string",
            "amount": "decimal(12,2)",
            "currency": "string",
            "status": "string",
            "txn_ts": "timestamp",
        },
        "required": ["txn_id", "order_id", "rrn", "merchant_id", "amount", "currency", "status", "txn_ts"],
        "allowed": {"currency": ["INR"], "status": ["SUCCESS", "FAILED"]},
        "patterns": {"rrn": RRN_PATTERN, "merchant_id": r"^M\d{5}$", "payer_vpa": r"^[\w.\-]+@[\w\-]+$"},
        "amount_max": UPI_AMOUNT_MAX,
    },
    "settlement": {
        "date_col": "settlement_date",
        "key": ["settlement_id"],
        "columns": {
            "settlement_id": "string",
            "rrn": "string",
            "merchant_id": "string",
            "txn_type": "string",
            "amount": "decimal(12,2)",
            "settlement_status": "string",
            "txn_date": "date",
        },
        "required": ["settlement_id", "rrn", "merchant_id", "txn_type", "amount", "settlement_status", "txn_date"],
        "allowed": {"txn_type": ["SALE", "REVERSAL"], "settlement_status": ["SETTLED", "PENDING"]},
        "patterns": {"rrn": RRN_PATTERN, "merchant_id": r"^M\d{5}$"},
        "amount_max": UPI_AMOUNT_MAX,
    },
    "bank": {
        "date_col": "value_date",
        "key": ["bank_txn_id"],
        "columns": {
            "bank_txn_id": "string",
            "account_no": "string",
            "rrn": "string",
            "amount": "decimal(12,2)",
            "dr_cr": "string",
            "narration": "string",
        },
        "required": ["bank_txn_id", "account_no", "rrn", "amount", "dr_cr"],
        "allowed": {"dr_cr": ["CR"]},  # the merchant's statement feed only carries credits
        "patterns": {"rrn": RRN_PATTERN, "account_no": r"^ACC\d{5}$"},
        "amount_max": UPI_AMOUNT_MAX,
    },
}
