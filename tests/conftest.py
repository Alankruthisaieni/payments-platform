import os

import pytest
from fastapi.testclient import TestClient

from app.config import settings
from app.db import init_schema

settings.database_url = os.getenv(
    "TEST_DATABASE_URL", "postgresql://postgres:postgres@localhost:5432/payments_test"
)


@pytest.fixture
def client():
    from app.main import app

    with TestClient(app) as c:
        with app.state.pool.connection() as conn:
            # Wipes data: only ever point TEST_DATABASE_URL at a throwaway database.
            conn.execute(
                "TRUNCATE payments, idempotency_keys, outbox, accounts, ledger_entries, "
                "processed_events, dead_letters"
            )
        init_schema(app.state.pool)  # puts the demo account balances back
        yield c


@pytest.fixture
def pool(client):
    return client.app.state.pool
