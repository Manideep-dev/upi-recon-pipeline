# D4 silver review checklist

Built by Claude Code on branch `d4-bronze-to-silver`. Already run once on a cloud machine against a local-disk lake (not MinIO): `check_silver_rules.py` 25/25 and `check_silver.py` 16/16 passed, and a rerun gave the same fingerprint. Your Docker run is the first one on MinIO.

## 1. Run it (about 10 minutes)
- [ ] `docker compose up -d`, then run `tests/check_silver_rules.py`: all checks PASS (no MinIO needed).
- [ ] Run `transform.py` for ledger, then settlement, then bank (commands in the README, D4 section).
- [ ] Run `tests/check_silver.py`: all PASS. Note the fingerprint.
- [ ] Run the three transforms and the check again: same counts, same fingerprint (idempotency).
- [ ] Note the runtime of each transform and fill the README metrics table.

## 2. What each check does, and what to verify
| Check | What it does | Verify |
| --- | --- | --- |
| `null:<col>` | Required column is null or blank | Quarantined row keeps the raw value and the reason |
| `bad_type:<col>` | Value present but does not cast (amount `12x`, bad date) | The bad value is still visible in quarantine, not turned into null |
| `bad_format:rrn` | RRN is not 12 digits | Also merchant_id, account_no, payer VPA patterns |
| `not_allowed:<col>` | Value outside the allowed list (status, txn_type, dr_cr, currency) | PENDING and REVERSAL are allowed: they are recon cases, not errors |
| `amount_not_positive` / `amount_over_limit` | Amount <= 0 or above INR 1,00,000 | Mismatches are at most +10% of 50,000, so no false hits |
| Date rule | Ledger: txn_ts on its business date. Settlement: not before txn_date | Uses IST (session time zone) |
| Exact dedup | Identical business rows collapse to one, `_copies` counts them | Silver = bronze - planted copies (check_silver) |
| `conflicting_versions_of_key` | Same key, different values: all versions quarantined | check_silver_rules TXN...10 |
| `ref:*` warnings | RRN missing from ledger, FAILED payment, or other merchant | Rows stay in silver; warnings are 0 on clean data |
| `quarantine_share_ppm` gate | Fails the run if > 1% of a day is quarantined | Writes first, then exits 1 |

## 3. Design choices you should be able to explain
- [ ] Why quarantine instead of drop: nothing disappears without a reason, and you can count and replay bad rows.
- [ ] Exact duplicate vs business duplicate: a file glitch is removed; "paid twice" (two settlement ids, one RRN) stays for recon to flag.
- [ ] Why dedup on business columns, not lineage: the same line can arrive in two files; `min(_source_file)` keeps reruns deterministic.
- [ ] Why conflicting keys are quarantined, not "latest wins": there is no trustworthy ordering column in these files.
- [ ] Why referential problems are warnings, not quarantine: they are recon findings (D5), not broken data.
- [ ] Idempotency: Delta `replaceWhere` on the date range for silver, quarantine and report.
- [ ] Why the 1% gate: a broken file should stop the pipeline, not show up as thousands of `missing_in_settlement`.
- [ ] Why rules live in `rules.py`: the transform stays generic; a new source is a new dict.

## 4. Break and fix (pick 2 or 3)
- [ ] Edit one landing settlement CSV: put `12x` in an amount and `REFUND` in a txn_type. Re-ingest bronze and run silver: both rows in quarantine with the right reasons.
- [ ] Copy a whole day's bank CSV into the same folder under a new name. Silver count must not change; `_copies` = 2 for those rows. Then think: what if the copy lands on a different date folder? (Today dedup only looks inside the run's date range.)
- [ ] Change one copy of a duplicated line so the amounts differ. Both versions go to quarantine as `conflicting_versions_of_key`.
- [ ] Set `MAX_QUARANTINE_SHARE` to 0 and break one row: the run writes everything, then fails.
- [ ] Run settlement silver before ledger silver on a fresh lake: it must stop with "Run --source ledger first".

## 5. Known limits (fine for D4, worth a line in the README later)
- Key uniqueness is enforced inside one run's date range, not across the whole table.
- The bank account to merchant mapping (`ACC00012` = `M00012`) is a synthetic rule.
- Late-arriving corrections to an already-loaded day are not handled; that belongs to D6 backfill.
