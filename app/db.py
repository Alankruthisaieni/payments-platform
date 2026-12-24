from pathlib import Path

from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool

SCHEMA = Path(__file__).with_name("schema.sql").read_text()


def make_pool(url: str) -> ConnectionPool:
    # A pool reuses connections; opening one per request is slow and can exhaust PostgreSQL.
    return ConnectionPool(url, min_size=1, max_size=10, kwargs={"row_factory": dict_row}, open=True)


def init_schema(pool: ConnectionPool) -> None:
    with pool.connection() as conn:
        # Lock so that two processes starting together don't run the DDL at once.
        conn.execute("SELECT pg_advisory_xact_lock(1)")
        conn.execute(SCHEMA)
