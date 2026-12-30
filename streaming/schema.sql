-- S4: Postgres tables of the streaming project, read by the /live endpoints.
-- Same database as the batch tables, separate names. Safe to run many times.

CREATE TABLE IF NOT EXISTS stream_recon_live (
    rrn                    text    PRIMARY KEY,
    business_date          date    NOT NULL,
    txn_id                 text    NOT NULL,
    merchant_id            text    NOT NULL,
    ledger_amount          numeric NOT NULL,
    status                 text    NOT NULL,
    reason                 text,
    is_final               boolean NOT NULL,   -- false until the payment's deadline has passed
    revision               int     NOT NULL,   -- how often a final result changed afterwards
    status_since           timestamp,          -- simulated time (IST) at which this status first showed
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
CREATE INDEX IF NOT EXISTS stream_recon_live_date ON stream_recon_live (business_date, status);

-- One row per micro-batch, written in the same transaction as its results.
CREATE TABLE IF NOT EXISTS stream_batches (
    batch_id      bigint      PRIMARY KEY,
    events        bigint      NOT NULL,
    rows_written  bigint      NOT NULL,
    sim_time      timestamp,                   -- simulated time (IST) reached, null until known
    started_at    timestamptz NOT NULL,
    committed_at  timestamptz NOT NULL
);
