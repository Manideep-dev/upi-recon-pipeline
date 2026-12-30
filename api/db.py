"""Read-only access to the Postgres serving DB ("recon")."""
import os

import psycopg2
from psycopg2.extras import RealDictCursor


def fetch_all(sql: str, params: tuple = ()) -> list:
    """Run a query and return the rows as dicts. One short connection per call keeps it simple."""
    conn = psycopg2.connect(os.environ["RECON_DB_URL"])
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(sql, params)
            return [dict(r) for r in cur.fetchall()]
    finally:
        conn.close()


def fetch_one(sql: str, params: tuple = ()):
    rows = fetch_all(sql, params)
    return rows[0] if rows else None


def table_exists(name: str) -> bool:
    return fetch_one("SELECT to_regclass(%s) IS NOT NULL AS ok", (name,))["ok"]
