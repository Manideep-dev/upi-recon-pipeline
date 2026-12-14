"""Small helpers for the Postgres serving database ("recon")."""
import os

import psycopg2

SCHEMA_PATH = os.path.join(os.path.dirname(__file__), "schema.sql")


def connect():
    """Connection to the recon DB. RECON_DB_URL comes from docker-compose / .env."""
    return psycopg2.connect(os.environ["RECON_DB_URL"])


def ensure_schema(conn) -> None:
    """Create the serving tables if they do not exist yet."""
    with open(SCHEMA_PATH) as f, conn.cursor() as cur:
        cur.execute(f.read())


def table_columns(conn, table: str) -> list:
    """Column names of a table, in table order. The loader selects exactly these from Spark."""
    with conn.cursor() as cur:
        cur.execute(
            "SELECT column_name FROM information_schema.columns WHERE table_name = %s ORDER BY ordinal_position",
            (table,),
        )
        return [r[0] for r in cur.fetchall()]
