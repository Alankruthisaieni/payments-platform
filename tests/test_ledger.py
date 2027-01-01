import json
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace
from uuid import uuid4

import psycopg
import pytest

from app import consumer
from app.relay import relay_once

BODY = {"order_id": "ORD-1", "payer_account": "alice", "payee_account": "bob",
        "amount_minor": 5000, "currency": "INR"}


def make_event(client, pool, **changes) -> bytes:
    """Create a payment through the API and return the message the relay would publish."""
    body = {**BODY, "order_id": f"ORD-{uuid4()}", **changes}
    headers = {"Idempotency-Key": str(uuid4()), "X-API-Key": "test-shop1"}
    assert client.post("/payments", json=body, headers=headers).status_code == 201
    sent = []
    relay_once(pool, lambda topic, key, value: sent.append(json.dumps(value).encode()))
    return sent[-1]


def query(pool, sql):
    with pool.connection() as conn:
        return conn.execute(sql).fetchall()


def balance(pool, account):
    return query(pool, f"SELECT balance_minor AS b FROM accounts WHERE id = '{account}'")[0]["b"]


def status(pool):
    return query(pool, "SELECT status, failure_reason FROM payments")[0]


def no_sleep(_):
    pass


def test_success_moves_money_with_two_entries(client, pool):
    assert consumer.handle(pool, make_event(client, pool)) == "SUCCEEDED"
    assert (balance(pool, "alice"), balance(pool, "bob")) == (95000, 5000)
    entries = query(pool, "SELECT amount_minor AS a FROM ledger_entries")
    assert sorted(e["a"] for e in entries) == [-5000, 5000]
    assert status(pool)["status"] == "SUCCEEDED"


def test_same_event_five_times_moves_money_once(client, pool):
    raw = make_event(client, pool)
    outcomes = [consumer.handle(pool, raw) for _ in range(5)]
    assert outcomes == ["SUCCEEDED"] + ["DUPLICATE"] * 4
    assert balance(pool, "alice") == 95000


@pytest.mark.parametrize("changes,reason", [
    ({"amount_minor": 999999}, "insufficient funds"),
    ({"payee_account": "nobody"}, "unknown account"),
    ({"currency": "USD"}, "currency mismatch"),
])
def test_business_rejection(client, pool, changes, reason):
    assert consumer.handle(pool, make_event(client, pool, **changes)) == "REJECTED"
    assert status(pool) == {"status": "REJECTED", "failure_reason": reason}
    assert balance(pool, "alice") == 100000
    assert query(pool, "SELECT * FROM ledger_entries") == []


@pytest.mark.parametrize("raw", [
    b"not json", b"{}", b"[1]", b'{"event_id": 1, "payment": {"id": 2}}',
    json.dumps({"event_id": str(uuid4()), "payment": {"id": str(uuid4())}}).encode(),
])
def test_poison_message_is_dead_lettered_without_retry(pool, raw):
    assert consumer.handle(pool, raw, no_sleep) == "DEAD_LETTERED"
    assert query(pool, "SELECT attempts FROM dead_letters") == [{"attempts": 1}]
    assert query(pool, "SELECT * FROM processed_events") == []


def test_temporary_failure_is_retried_with_backoff(client, pool, monkeypatch):
    raw, real, calls, waits = make_event(client, pool), consumer.process_payment, [], []

    def flaky(*args):
        calls.append(1)
        if len(calls) < 3:
            raise RuntimeError("temporary")
        return real(*args)

    monkeypatch.setattr(consumer, "process_payment", flaky)
    assert consumer.handle(pool, raw, waits.append) == "SUCCEEDED"
    assert waits == [1, 2]


def test_retries_exhausted_goes_to_dead_letters(client, pool, monkeypatch):
    raw, waits = make_event(client, pool), []

    def broken(*_):
        raise RuntimeError("bug")

    monkeypatch.setattr(consumer, "process_payment", broken)
    assert consumer.handle(pool, raw, waits.append) == "DEAD_LETTERED"
    assert waits == [1, 2, 4, 8]
    assert status(pool)["status"] == "PENDING"


class FakeConsumer:
    def __init__(self):
        self.commits, self.seeks = 0, []

    def commit(self):
        self.commits += 1

    def seek(self, partition, offset):
        self.seeks.append(offset)


MESSAGE = SimpleNamespace(value=b"x", topic="payments.created", partition=0, offset=7)


def test_commits_after_the_message_is_finished(pool):
    fake = FakeConsumer()
    consumer.consume_one(fake, pool, MESSAGE, no_sleep)
    assert (fake.commits, fake.seeks) == (1, [])


def test_database_down_neither_commits_nor_dead_letters(client, pool, monkeypatch):
    fake, message = FakeConsumer(), SimpleNamespace(**{**vars(MESSAGE),
                                                       "value": make_event(client, pool)})

    def down(*_):
        raise psycopg.OperationalError("database down")

    monkeypatch.setattr(consumer, "process_payment", down)
    consumer.consume_one(fake, pool, message, no_sleep)
    assert (fake.commits, fake.seeks) == (0, [7])
    assert query(pool, "SELECT * FROM dead_letters") == []


def test_concurrent_payments_never_overdraw(client, pool):
    events = [make_event(client, pool, amount_minor=30000) for _ in range(10)]
    with ThreadPoolExecutor(10) as ex:
        outcomes = list(ex.map(lambda raw: consumer.handle(pool, raw), events))
    assert outcomes.count("SUCCEEDED") == 3 and outcomes.count("REJECTED") == 7
    assert balance(pool, "alice") == 10000
    assert query(pool, "SELECT sum(amount_minor) AS s FROM ledger_entries")[0]["s"] == 0


def test_failure_midway_rolls_everything_back(client, pool):
    raw = make_event(client, pool)
    # Make Bob's ledger entry fail, after Alice has already been debited.
    with pool.connection() as conn:
        conn.execute(
            "CREATE FUNCTION fail_bob() RETURNS trigger LANGUAGE plpgsql AS "
            "$$ BEGIN RAISE EXCEPTION 'boom'; END $$"
        )
        conn.execute(
            "CREATE TRIGGER fail_bob BEFORE INSERT ON ledger_entries "
            "FOR EACH ROW WHEN (NEW.account_id = 'bob') EXECUTE FUNCTION fail_bob()"
        )
    try:
        with pytest.raises(psycopg.errors.RaiseException):
            consumer.process_payment(pool, *consumer.parse(raw))
        assert (balance(pool, "alice"), balance(pool, "bob")) == (100000, 0)
        assert query(pool, "SELECT * FROM ledger_entries") == []
        assert query(pool, "SELECT * FROM processed_events") == []
        assert status(pool)["status"] == "PENDING"
    finally:
        with pool.connection() as conn:
            conn.execute("DROP TRIGGER fail_bob ON ledger_entries")
            conn.execute("DROP FUNCTION fail_bob()")

    # Nothing was saved, so trying the same event again works.
    assert consumer.handle(pool, raw) == "SUCCEEDED"
    assert (balance(pool, "alice"), balance(pool, "bob")) == (95000, 5000)
