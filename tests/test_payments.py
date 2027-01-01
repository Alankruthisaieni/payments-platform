from concurrent.futures import ThreadPoolExecutor

import pytest

from app import payments
from app.relay import relay_once
from app.schemas import PaymentRequest

BODY = {"order_id": "ORD-1", "payer_account": "alice", "payee_account": "bob", "amount_minor": 5000, "currency": "INR"}
HEADERS = {"Idempotency-Key": "key-00000001", "X-API-Key": "test-shop1"}


def count(pool, table):
    with pool.connection() as conn:
        return conn.execute(f"SELECT count(*) AS n FROM {table}").fetchone()["n"]


def test_retry_returns_same_payment(client, pool):
    first = client.post("/payments", json=BODY, headers=HEADERS)
    second = client.post("/payments", json=BODY, headers=HEADERS)
    assert first.status_code == second.status_code == 201
    assert first.json() == second.json()
    assert second.headers["Idempotent-Replayed"] == "true"
    assert count(pool, "payments") == count(pool, "outbox") == 1


def test_same_key_different_body_is_rejected(client):
    client.post("/payments", json=BODY, headers=HEADERS)
    res = client.post("/payments", json={**BODY, "amount_minor": 9}, headers=HEADERS)
    assert res.status_code == 422


def test_concurrent_duplicates_create_one_payment(client, pool):
    req = PaymentRequest(**BODY)
    with ThreadPoolExecutor(20) as ex:
        results = list(ex.map(
            lambda _: payments.create_payment(pool, "shop-1", "key-race-001", req), range(50)))
    assert len({body["id"] for body, _ in results}) == 1
    assert sum(not replayed for _, replayed in results) == 1
    assert count(pool, "payments") == count(pool, "outbox") == 1


@pytest.mark.parametrize("bad", [
    {"amount_minor": 0}, {"amount_minor": 10.5}, {"payee_account": "alice"}, {"currency": "rupees"},
])
def test_invalid_input(client, bad):
    assert client.post("/payments", json={**BODY, **bad}, headers=HEADERS).status_code == 422


def test_other_client_cannot_read_payment(client):
    pid = client.post("/payments", json=BODY, headers=HEADERS).json()["id"]
    assert client.get(f"/payments/{pid}", headers={"X-API-Key": "test-shop1"}).status_code == 200
    assert client.get(f"/payments/{pid}", headers={"X-API-Key": "test-shop2"}).status_code == 404


def test_failure_midway_rolls_everything_back(client, pool, monkeypatch):
    def boom(_):
        raise RuntimeError("crash while writing outbox")

    monkeypatch.setattr(payments, "Jsonb", boom)
    with pytest.raises(RuntimeError):
        payments.create_payment(pool, "shop-1", "key-00000001", PaymentRequest(**BODY))
    assert count(pool, "payments") == count(pool, "idempotency_keys") == 0


def test_relay_publishes_once(client, pool):
    client.post("/payments", json=BODY, headers=HEADERS)
    sent = []
    assert relay_once(pool, lambda *m: sent.append(m)) == 1
    assert relay_once(pool, lambda *m: sent.append(m)) == 0
    assert len(sent) == 1


def test_broker_down_keeps_event(client, pool):
    client.post("/payments", json=BODY, headers=HEADERS)

    def down(*_):
        raise ConnectionError("broker down")

    assert relay_once(pool, down) == 0
    with pool.connection() as conn:
        row = conn.execute("SELECT attempts, published_at FROM outbox").fetchone()
    assert row == {"attempts": 1, "published_at": None}
    assert relay_once(pool, lambda *_: None) == 1


def test_crash_after_publish_sends_again(client, pool):
    client.post("/payments", json=BODY, headers=HEADERS)
    sent = []

    def publish_then_die(*m):
        sent.append(m)
        raise KeyboardInterrupt  # not an Exception, so the transaction rolls back like a crash

    with pytest.raises(KeyboardInterrupt):
        relay_once(pool, publish_then_die)
    relay_once(pool, lambda *m: sent.append(m))
    assert len(sent) == 2 and sent[0][2]["event_id"] == sent[1][2]["event_id"]


def test_same_order_with_new_key_is_rejected(client, pool):
    client.post("/payments", json=BODY, headers=HEADERS)
    res = client.post("/payments", json=BODY, headers={**HEADERS, "Idempotency-Key": "key-00000002"})
    assert res.status_code == 409
    assert count(pool, "payments") == count(pool, "outbox") == 1
    assert count(pool, "idempotency_keys") == 1


def test_two_clients_can_use_the_same_order_id(client):
    first = client.post("/payments", json=BODY, headers=HEADERS)
    second = client.post("/payments", json=BODY, headers={**HEADERS, "X-API-Key": "test-shop2"})
    assert first.status_code == second.status_code == 201


def test_concurrent_keys_for_one_order_create_one_payment(client, pool):
    def attempt(i):
        try:
            payments.create_payment(pool, "shop-1", f"key-race-{i:03}", PaymentRequest(**BODY))
            return "created"
        except payments.DuplicateOrder:
            return "duplicate"

    with ThreadPoolExecutor(20) as ex:
        results = list(ex.map(attempt, range(50)))
    assert results.count("created") == 1
    assert count(pool, "payments") == count(pool, "outbox") == 1
