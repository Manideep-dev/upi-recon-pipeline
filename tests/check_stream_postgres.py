"""S4 check: do the live tables in Postgres equal the Delta table recon_live?

Run (when the streaming job is stopped or idle):
    docker compose exec stream python /opt/project/tests/check_stream_postgres.py
Exits 1 if any check fails.
"""
import sys

from pipeline.serving.db import connect
from pipeline.spark_session import get_spark
from streaming.serving import COLUMNS
from streaming.tables import ROOT

COMPARE = [c for c in COLUMNS if c != "status_since"]  # text in Delta, timestamp in Postgres; compared separately


def main() -> int:
    spark = get_spark("check-stream-postgres")
    live = spark.read.format("delta").load(f"{ROOT}/gold/recon_live")
    # A matched payment has an empty reason: '' in Delta, NULL in Postgres (COPY loads an empty field as NULL).
    delta = {r["rrn"]: tuple(None if v == "" else v for v in r) for r in live.select(*COMPARE, "status_since").toLocalIterator()}
    conn = connect()
    with conn, conn.cursor() as cur:
        cur.execute(f"SELECT {', '.join(COMPARE)}, to_char(status_since, 'YYYY-MM-DD HH24:MI:SS') FROM stream_recon_live")
        postgres = {r[0]: tuple(r) for r in cur.fetchall()}
        cur.execute("SELECT count(*), count(DISTINCT batch_id), max(batch_id) + 1 FROM stream_batches")
        n_log, n_ids, expected = cur.fetchone()
    conn.close()

    different = sum(postgres.get(k) != v for k, v in delta.items())
    extra = len(postgres.keys() - delta.keys())
    checks = [
        ("every payment equal in Delta and Postgres, all columns", len(delta) > 0 and different == extra == 0,
         f"{len(delta):,} in Delta, {len(postgres):,} in Postgres, {different} different, {extra} extra"),
        ("every micro-batch logged once", n_log == n_ids == expected, f"{n_log} logged, {expected} expected"),
    ]
    failed = 0
    for name, ok, detail in checks:
        failed += not ok
        print(f"{'PASS' if ok else 'FAIL'}  {name}: {detail}")
    print(f"\n{len(checks) - failed}/{len(checks)} checks passed")
    spark.stop()
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
