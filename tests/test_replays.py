from uuid import uuid4

BODY = {"order_id": "ORD-1", "payer_account": "alice", "payee_account": "bob",
        "amount_minor": 5000, "currency": "INR"}


def key(name):
    return {"X-API-Key": f"test-{name}"}


def failed_payment(client, pool) -> str:
    """A PENDING payment whose event was sent and then dead-lettered."""
    headers = {**key("shop1"), "Idempotency-Key": str(uuid4())}
    body = {**BODY, "order_id": str(uuid4())}
    pid = client.post("/payments", json=body, headers=headers).json()["id"]
    with pool.connection() as conn:
        conn.execute("UPDATE outbox SET published_at = now()")
        conn.execute(
            "INSERT INTO dead_letters (topic, payload, error, attempts) VALUES ('t', %s, 'boom', 5)",
            (f'{{"payment": {{"id": "{pid}"}}}}',),
        )
    return pid


def ask(client, pid, who="operator"):
    return client.post("/replays", json={"payment_id": pid, "reason": "table restored"},
                       headers=key(who))


def unpublished(pool):
    with pool.connection() as conn:
        return conn.execute(
            "SELECT count(*) AS n FROM outbox WHERE published_at IS NULL").fetchone()["n"]


def test_request_then_approval_replays_once(client, pool):
    pid = failed_payment(client, pool)
    rid = ask(client, pid).json()["id"]
    assert unpublished(pool) == 0  # asking changes nothing
    done = client.post(f"/replays/{rid}/approve", headers=key("approver"))
    assert done.status_code == 200 and done.json()["status"] == "APPROVED"
    assert unpublished(pool) == 1
    assert client.post(f"/replays/{rid}/approve", headers=key("approver2")).status_code == 409


def test_roles(client, pool):
    pid = failed_payment(client, pool)
    assert ask(client, pid, "shop1").status_code == 403
    assert client.post("/replays/1/approve", headers=key("operator")).status_code == 403
    assert client.get("/replays", headers={"X-API-Key": "wrong"}).status_code == 401


def test_cannot_approve_own_request(client, pool):
    rid = ask(client, failed_payment(client, pool), "approver").json()["id"]
    assert client.post(f"/replays/{rid}/approve", headers=key("approver")).status_code == 409
    assert unpublished(pool) == 0
    assert client.post(f"/replays/{rid}/approve", headers=key("approver2")).status_code == 200


def test_guardrails(client, pool):
    assert ask(client, str(uuid4())).status_code == 409  # unknown payment
    pid = failed_payment(client, pool)
    assert ask(client, pid).status_code == 201
    assert ask(client, pid).status_code == 409  # one waiting request at a time
    with pool.connection() as conn:
        conn.execute("DELETE FROM replay_requests")
        conn.execute("UPDATE payments SET status = 'SUCCEEDED'")
    assert ask(client, pid).status_code == 409


def test_state_is_checked_again_at_approval(client, pool):
    rid = ask(client, failed_payment(client, pool)).json()["id"]
    with pool.connection() as conn:
        conn.execute("UPDATE payments SET status = 'SUCCEEDED'")
    assert client.post(f"/replays/{rid}/approve", headers=key("approver")).status_code == 409
    assert unpublished(pool) == 0


def test_audit_chain_detects_tampering(client, pool):
    rid = ask(client, failed_payment(client, pool)).json()["id"]
    client.post(f"/replays/{rid}/approve", headers=key("approver"))
    assert client.get("/audit/verify", headers=key("approver")).json()["ok"] is True
    with pool.connection() as conn:
        conn.execute("UPDATE audit_log SET actor = 'mallory' WHERE action = 'replay_requested'")
    assert client.get("/audit/verify", headers=key("approver")).json()["ok"] is False
