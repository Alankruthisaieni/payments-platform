from contextlib import asynccontextmanager
from uuid import UUID

from fastapi import FastAPI, Header, HTTPException, Request, Response

from app import payments
from app.config import settings
from app.db import init_schema, make_pool
from app.schemas import PaymentRequest, PaymentResponse


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.pool = make_pool(settings.database_url)
    init_schema(app.state.pool)
    yield
    app.state.pool.close()


app = FastAPI(title="Payments API", lifespan=lifespan)


# Plain `def` on purpose: psycopg calls here are blocking, so FastAPI runs them in a thread pool.
# NOTE: X-Client-Id is a placeholder. It must come from a verified token before production.
@app.post("/payments", response_model=PaymentResponse, status_code=201)
def post_payment(
    body: PaymentRequest,
    request: Request,
    response: Response,
    idempotency_key: str = Header(min_length=8, max_length=128),
    x_client_id: str = Header(min_length=1, max_length=64),
):
    try:
        result, replayed = payments.create_payment(
            request.app.state.pool, x_client_id, idempotency_key, body
        )
    except payments.IdempotencyConflict:
        raise HTTPException(422, "Idempotency-Key reused with a different payload") from None
    except payments.DuplicateOrder:
        raise HTTPException(409, "A payment already exists for this order_id") from None
    response.headers["Idempotent-Replayed"] = str(replayed).lower()
    return result


@app.get("/payments/{payment_id}", response_model=PaymentResponse)
def get_payment(payment_id: UUID, request: Request, x_client_id: str = Header()):
    with request.app.state.pool.connection() as conn:
        row = conn.execute(
            "SELECT id, order_id, payer_account, payee_account, amount_minor, currency, status "
            "FROM payments WHERE id = %s AND client_id = %s",
            (payment_id, x_client_id),
        ).fetchone()
    if not row:
        raise HTTPException(404, "Payment not found")
    return row


@app.get("/healthz")
def liveness():
    return {"ok": True}


@app.get("/readyz")
def readiness(request: Request):
    with request.app.state.pool.connection(timeout=2) as conn:
        conn.execute("SELECT 1")
    return {"ok": True}
