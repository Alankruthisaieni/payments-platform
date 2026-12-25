"""Business rules: move money for one PaymentCreated event, exactly once in effect."""
from uuid import UUID

from psycopg_pool import ConnectionPool


class PermanentError(Exception):
    """Retrying can never fix this, so it goes straight to the dead letters."""


def process_payment(pool: ConnectionPool, event_id: UUID, payment_id: UUID) -> str:
    """Returns SUCCEEDED, REJECTED or DUPLICATE. Everything below is ONE transaction."""
    with pool.connection() as conn, conn.transaction():
        # 1. Claim the event. A second delivery finds it already there and does nothing.
        claimed = conn.execute(
            "INSERT INTO processed_events (event_id) VALUES (%s) "
            "ON CONFLICT DO NOTHING RETURNING event_id",
            (event_id,),
        ).fetchone()
        if not claimed:
            return "DUPLICATE"

        # 2. Read the amount from our own table, not from the message.
        payment = conn.execute(
            "SELECT * FROM payments WHERE id = %s FOR UPDATE", (payment_id,)
        ).fetchone()
        if not payment:
            raise PermanentError(f"unknown payment {payment_id}")
        if payment["status"] != "PENDING":
            return "DUPLICATE"

        payer, payee = payment["payer_account"], payment["payee_account"]
        amount, currency = payment["amount_minor"], payment["currency"]

        # 3. Lock both accounts, always in the same order, to avoid deadlocks.
        rows = conn.execute(
            "SELECT * FROM accounts WHERE id = ANY(%s) ORDER BY id FOR UPDATE", ([payer, payee],)
        ).fetchall()
        accounts = {row["id"]: row for row in rows}

        # 4. Business rejections are normal outcomes, not errors: never retried.
        reason = None
        if len(accounts) != 2:
            reason = "unknown account"
        elif any(a["currency"] != currency for a in accounts.values()):
            reason = "currency mismatch"
        elif accounts[payer]["balance_minor"] < amount:
            reason = "insufficient funds"
        if reason:
            conn.execute(
                "UPDATE payments SET status = 'REJECTED', failure_reason = %s WHERE id = %s",
                (reason, payment_id),
            )
            return "REJECTED"

        # 5. Double entry: the two entries always add up to zero.
        for account, delta in ((payer, -amount), (payee, amount)):
            conn.execute(
                "UPDATE accounts SET balance_minor = balance_minor + %s WHERE id = %s",
                (delta, account),
            )
            conn.execute(
                "INSERT INTO ledger_entries (payment_id, account_id, amount_minor) "
                "VALUES (%s, %s, %s)",
                (payment_id, account, delta),
            )
        conn.execute("UPDATE payments SET status = 'SUCCEEDED' WHERE id = %s", (payment_id,))
    return "SUCCEEDED"
