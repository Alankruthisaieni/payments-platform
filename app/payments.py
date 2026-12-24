import hashlib
import json
from uuid import uuid4

from psycopg import errors
from psycopg.types.json import Jsonb
from psycopg_pool import ConnectionPool
 
from app.schemas import PaymentRequest

TOPIC = "payments.created"


class IdempotencyConflict(Exception):
    """The same key was reused with a different request body."""


class DuplicateOrder(Exception):
    """This client already has a payment for this order_id."""


def request_hash(req: PaymentRequest) -> str:
    canonical = json.dumps(req.model_dump(), sort_keys=True)
    return hashlib.sha256(canonical.encode()).hexdigest()


def create_payment(pool: ConnectionPool, client_id: str, key: str, req: PaymentRequest):
    """Returns (response_body, replayed). Everything below is ONE transaction."""
    digest = request_hash(req)
    with pool.connection() as conn, conn.transaction():
        # 1. Claim the key. If another transaction holds it uncommitted, this WAITS for it.
        claimed = conn.execute(
            "INSERT INTO idempotency_keys (client_id, key, request_hash) VALUES (%s, %s, %s) "
            "ON CONFLICT DO NOTHING RETURNING key",
            (client_id, key, digest),
        ).fetchone()

        if not claimed:
            row = conn.execute(
                "SELECT request_hash, response_body FROM idempotency_keys "
                "WHERE client_id = %s AND key = %s",
                (client_id, key),
            ).fetchone()
            if row["request_hash"] != digest:
                raise IdempotencyConflict
            return row["response_body"], True

        payment_id = uuid4()
        body = {"id": str(payment_id), "status": "PENDING", **req.model_dump()}

        # 2. Business row. The unique constraint allows one payment per (client, order).
        try:
            conn.execute(
                "INSERT INTO payments "
                "(id, client_id, order_id, payer_account, payee_account, amount_minor, currency) "
                "VALUES (%s, %s, %s, %s, %s, %s, %s)",
                (payment_id, client_id, req.order_id, req.payer_account, req.payee_account,
                 req.amount_minor, req.currency),
            )
        except errors.UniqueViolation as exc:
            if exc.diag.constraint_name != "payments_client_order_uq":
                raise
            # Leaving the transaction with an error also rolls back the key claimed in step 1.
            raise DuplicateOrder from None
        # 3. Event, stored in the same database so it commits or rolls back with the payment
        event_id = uuid4()
        conn.execute(
            "INSERT INTO outbox (event_id, topic, message_key, payload) VALUES (%s, %s, %s, %s)",
            (event_id, TOPIC, req.payer_account,
             Jsonb({"event_id": str(event_id), "type": "PaymentCreated", "payment": body})),
        )
        # 4. Remember the answer for retries
        conn.execute(
            "UPDATE idempotency_keys SET response_body = %s WHERE client_id = %s AND key = %s",
            (Jsonb(body), client_id, key),
        )
    return body, False
