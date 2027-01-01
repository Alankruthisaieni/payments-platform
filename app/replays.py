"""Layer 5: replaying a dead-lettered payment needs a request and a second person's approval."""
from uuid import UUID

from psycopg import errors
from psycopg_pool import ConnectionPool

from app import audit


class Refused(Exception):
    """A guardrail said no."""


def check_replayable(conn, payment_id: UUID) -> None:
    """The guardrails. Checked when the replay is requested AND again when it is approved."""
    payment = conn.execute(
        "SELECT status FROM payments WHERE id = %s FOR UPDATE", (payment_id,)
    ).fetchone()
    if not payment:
        raise Refused("payment not found")
    if payment["status"] != "PENDING":
        raise Refused(f"payment is {payment['status']}; only PENDING payments can be replayed")
    failed = conn.execute(
        "SELECT 1 FROM dead_letters WHERE strpos(payload, %s) > 0 LIMIT 1", (str(payment_id),)
    ).fetchone()
    if not failed:
        raise Refused("payment has no dead letter, so processing did not fail")


def request_replay(pool: ConnectionPool, payment_id: UUID, reason: str, actor: str) -> dict:
    with pool.connection() as conn, conn.transaction():
        check_replayable(conn, payment_id)
        try:
            row = conn.execute(
                "INSERT INTO replay_requests (payment_id, reason, requested_by) "
                "VALUES (%s, %s, %s) RETURNING *",
                (payment_id, reason, actor),
            ).fetchone()
        except errors.UniqueViolation:
            raise Refused("a replay request for this payment is already waiting") from None
        audit.record(conn, actor, "replay_requested",
                     {"request_id": row["id"], "payment_id": str(payment_id), "reason": reason})
    return row


def decide(pool: ConnectionPool, request_id: int, actor: str, approve: bool) -> dict:
    with pool.connection() as conn, conn.transaction():
        # FOR UPDATE: two approvals at the same moment cannot both run.
        row = conn.execute(
            "SELECT * FROM replay_requests WHERE id = %s FOR UPDATE", (request_id,)
        ).fetchone()
        if not row:
            raise Refused("replay request not found")
        if row["status"] != "WAITING":
            raise Refused(f"request is already {row['status']}")
        if approve:
            if row["requested_by"] == actor:
                raise Refused("you cannot approve your own request")
            check_replayable(conn, row["payment_id"])  # things may have changed since
            sent_again = conn.execute(
                "UPDATE outbox SET published_at = NULL "
                "WHERE payload->'payment'->>'id' = %s AND published_at IS NOT NULL",
                (str(row["payment_id"]),),
            ).rowcount
            if sent_again != 1:
                raise Refused("the event is not in a state that can be replayed")
        status = "APPROVED" if approve else "REJECTED"
        row = conn.execute(
            "UPDATE replay_requests SET status = %s, decided_by = %s, decided_at = now() "
            "WHERE id = %s RETURNING *",
            (status, actor, request_id),
        ).fetchone()
        audit.record(conn, actor, f"replay_{status.lower()}",
                     {"request_id": request_id, "payment_id": str(row["payment_id"])})
    return row
