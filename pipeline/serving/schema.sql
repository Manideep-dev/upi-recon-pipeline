-- Serving tables in the Postgres "recon" database, read by the FastAPI layer.
-- Only what the API serves is loaded: daily status totals, the exceptions and the
-- merchant summary. The full per-payment results stay in the lake (gold/recon_results).
-- Safe to run many times (IF NOT EXISTS).

CREATE TABLE IF NOT EXISTS recon_daily_summary (
    business_date   date    NOT NULL,
    status          text    NOT NULL,
    payments        bigint  NOT NULL,
    ledger_amount   numeric NOT NULL,
    PRIMARY KEY (business_date, status)
);

CREATE TABLE IF NOT EXISTS recon_exceptions (
    rrn                    text    PRIMARY KEY,
    business_date          date    NOT NULL,
    txn_id                 text    NOT NULL,
    merchant_id            text    NOT NULL,
    ledger_amount          numeric NOT NULL,
    status                 text    NOT NULL,
    reason                 text    NOT NULL,
    sale_rows              int     NOT NULL,
    settled_sale_rows      int     NOT NULL,
    pending_sale_rows      int     NOT NULL,
    reversal_rows          int     NOT NULL,
    bank_credits           int     NOT NULL,
    settlement_amount_off  boolean NOT NULL,
    bank_amount_off        boolean NOT NULL,
    settlement_net_amount  numeric NOT NULL,
    bank_credited_amount   numeric NOT NULL,
    cutoff_date            date    NOT NULL
);
-- The API filters exceptions by merchant and by type, usually within a date.
CREATE INDEX IF NOT EXISTS recon_exceptions_merchant ON recon_exceptions (merchant_id, business_date);
CREATE INDEX IF NOT EXISTS recon_exceptions_status ON recon_exceptions (status, business_date);

CREATE TABLE IF NOT EXISTS merchant_daily_summary (
    business_date                  date    NOT NULL,
    merchant_id                    text    NOT NULL,
    payments                       bigint  NOT NULL,
    ledger_amount                  numeric NOT NULL,
    matched_payments               bigint  NOT NULL,
    matched_amount                 numeric NOT NULL,
    exception_payments             bigint  NOT NULL,
    exception_amount               numeric NOT NULL,
    settled_amount                 numeric NOT NULL,
    bank_credited_amount           numeric NOT NULL,
    bank_minus_ledger              numeric NOT NULL,
    match_rate                     numeric NOT NULL,
    payments_reversed_or_refunded  bigint  NOT NULL,
    payments_duplicate             bigint  NOT NULL,
    payments_pending               bigint  NOT NULL,
    payments_missing_in_settlement bigint  NOT NULL,
    payments_amount_mismatch       bigint  NOT NULL,
    payments_missing_in_bank       bigint  NOT NULL,
    payments_matched               bigint  NOT NULL,
    PRIMARY KEY (merchant_id, business_date)
);

-- One row per Airflow DAG run, written by the DAG's first and last tasks.
CREATE TABLE IF NOT EXISTS pipeline_runs (
    run_id       text        PRIMARY KEY,
    dag_id       text        NOT NULL,
    run_type     text        NOT NULL,   -- scheduled / manual / backfill
    data_start   date        NOT NULL,   -- first business date processed
    data_end     date        NOT NULL,   -- last business date processed
    status       text        NOT NULL,   -- running / success / failed
    started_at   timestamptz NOT NULL,
    finished_at  timestamptz,
    details      text
);
