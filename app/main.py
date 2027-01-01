from contextlib import asynccontextmanager
from uuid import UUID

from fastapi import Depends, FastAPI, Header, HTTPException, Request, Response

from app import audit, payments, replays
from app.auth import User, current_user, require
from app.config import settings
from app.db import init_schema, make_pool
from app.schemas import PaymentRequest, PaymentResponse, ReplayRequest


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.pool = make_pool(settings.database_url)
    init_schema(app.state.pool)
    yield
    app.state.pool.close()


app = FastAPI(title="Payments API", lifespan=lifespan)


# Plain `def` on purpose: psycopg calls here are blocking, so FastAPI runs them in a thread pool.
# The client ID comes from the API key, so a caller cannot pretend to be another client.
@app.post("/payments", response_model=PaymentResponse, status_code=201)
def post_payment(
    body: PaymentRequest,
    request: Request,
    response: Response,
    idempotency_key: str = Header(min_length=8, max_length=128),
    user: User = Depends(current_user),
):
    require(user, "client")
    try:
        result, replayed = payments.create_payment(
            request.app.state.pool, user.name, idempotency_key, body
        )
    except payments.IdempotencyConflict:
        raise HTTPException(422, "Idempotency-Key reused with a different payload") from None
    except payments.DuplicateOrder:
        raise HTTPException(409, "A payment already exists for this order_id") from None
    response.headers["Idempotent-Replayed"] = str(replayed).lower()
    return result


@app.get("/payments/{payment_id}", response_model=PaymentResponse)
def get_payment(payment_id: UUID, request: Request, user: User = Depends(current_user)):
    require(user, "client")
    with request.app.state.pool.connection() as conn:
        row = conn.execute(
            "SELECT id, order_id, payer_account, payee_account, amount_minor, currency, status "
            "FROM payments WHERE id = %s AND client_id = %s",
            (payment_id, user.name),
        ).fetchone()
    if not row:
        raise HTTPException(404, "Payment not found")
    return row


def guarded(request: Request, user: User, action: str, details: dict, work):
    """Run a replay step. A refusal is written to the audit log too."""
    try:
        return work()
    except replays.Refused as exc:
        with request.app.state.pool.connection() as conn:
            audit.record(conn, user.name, "refused",
                         {**details, "tried": action, "why": str(exc)})
        raise HTTPException(409, str(exc)) from None


@app.post("/replays", status_code=201)
def post_replay(body: ReplayRequest, request: Request, user: User = Depends(current_user)):
    require(user, "operator", "approver")
    return guarded(request, user, "request", {"payment_id": str(body.payment_id)}, lambda: (
        replays.request_replay(request.app.state.pool, body.payment_id, body.reason, user.name)))


@app.post("/replays/{request_id}/approve")
def approve_replay(request_id: int, request: Request, user: User = Depends(current_user)):
    require(user, "approver")
    return guarded(request, user, "approve", {"request_id": request_id}, lambda: (
        replays.decide(request.app.state.pool, request_id, user.name, approve=True)))


@app.post("/replays/{request_id}/reject")
def reject_replay(request_id: int, request: Request, user: User = Depends(current_user)):
    require(user, "approver")
    return guarded(request, user, "reject", {"request_id": request_id}, lambda: (
        replays.decide(request.app.state.pool, request_id, user.name, approve=False)))


@app.get("/replays")
def list_replays(request: Request, user: User = Depends(current_user)):
    require(user, "operator", "approver")
    with request.app.state.pool.connection() as conn:
        return conn.execute("SELECT * FROM replay_requests ORDER BY id DESC LIMIT 50").fetchall()


@app.get("/audit")
def read_audit(request: Request, user: User = Depends(current_user)):
    require(user, "approver")
    with request.app.state.pool.connection() as conn:
        return conn.execute(
            "SELECT id, at, actor, action, details FROM audit_log ORDER BY id DESC LIMIT 50"
        ).fetchall()


@app.get("/audit/verify")
def verify_audit(request: Request, user: User = Depends(current_user)):
    require(user, "approver")
    with request.app.state.pool.connection() as conn:
        return audit.verify(conn)


@app.get("/healthz")
def liveness():
    return {"ok": True}


@app.get("/readyz")
def readiness(request: Request):
    with request.app.state.pool.connection(timeout=2) as conn:
        conn.execute("SELECT 1")
    return {"ok": True}
