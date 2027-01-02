CREATE TABLE IF NOT EXISTS payments (
    id            UUID PRIMARY KEY,
    client_id     TEXT        NOT NULL,
    order_id      TEXT        NOT NULL,
    payer_account TEXT        NOT NULL,
    payee_account TEXT        NOT NULL,
    amount_minor  BIGINT      NOT NULL CHECK (amount_minor > 0),   -- paise/cents, never float
    currency      CHAR(3)     NOT NULL,
    status        TEXT        NOT NULL DEFAULT 'PENDING',
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    CHECK (payer_account <> payee_account),
    CONSTRAINT payments_client_order_uq UNIQUE (client_id, order_id)
);

-- The PRIMARY KEY is what actually prevents duplicates.
CREATE TABLE IF NOT EXISTS idempotency_keys (
    client_id     TEXT        NOT NULL,
    key           TEXT        NOT NULL,
    request_hash  TEXT        NOT NULL,
    response_body JSONB,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (client_id, key)
);

CREATE TABLE IF NOT EXISTS outbox (
    id           BIGSERIAL   PRIMARY KEY,
    event_id     UUID        NOT NULL UNIQUE,   -- consumers deduplicate on this
    topic        TEXT        NOT NULL,
    message_key  TEXT        NOT NULL,
    payload      JSONB       NOT NULL,
    attempts     INT         NOT NULL DEFAULT 0,
    last_error   TEXT,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at TIMESTAMPTZ
);
CREATE INDEX IF NOT EXISTS outbox_unpublished ON outbox (id) WHERE published_at IS NULL;

-- Layer 2: ledger
ALTER TABLE payments ADD COLUMN IF NOT EXISTS failure_reason TEXT;

CREATE TABLE IF NOT EXISTS accounts (
    id            TEXT    PRIMARY KEY,
    balance_minor BIGINT  NOT NULL CHECK (balance_minor >= 0),   -- last line of defence
    currency      CHAR(3) NOT NULL
);

-- Two rows per successful payment: a debit (negative) and a credit (positive).
CREATE TABLE IF NOT EXISTS ledger_entries (
    id           BIGSERIAL   PRIMARY KEY,
    payment_id   UUID        NOT NULL REFERENCES payments (id),
    account_id   TEXT        NOT NULL REFERENCES accounts (id),
    amount_minor BIGINT      NOT NULL CHECK (amount_minor <> 0),
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (payment_id, account_id)
);

CREATE TABLE IF NOT EXISTS processed_events (
    event_id     UUID        PRIMARY KEY,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS dead_letters (
    id         BIGSERIAL   PRIMARY KEY,
    topic      TEXT        NOT NULL,
    payload    TEXT        NOT NULL,   -- raw text, because it may not be valid JSON
    error      TEXT        NOT NULL,
    attempts   INT         NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Demo balances for local development only (paise).
INSERT INTO accounts (id, balance_minor, currency) VALUES
    ('alice', 100000, 'INR'), ('bob', 0, 'INR'), ('aliya', 100000, 'INR'), ('barbie', 0, 'INR')
ON CONFLICT DO NOTHING;

-- Layer 5: approval and audit
CREATE TABLE IF NOT EXISTS replay_requests (
    id           BIGSERIAL   PRIMARY KEY,
    payment_id   UUID        NOT NULL REFERENCES payments (id),
    reason       TEXT        NOT NULL,
    status       TEXT        NOT NULL DEFAULT 'WAITING',  -- WAITING, APPROVED, REJECTED
    requested_by TEXT        NOT NULL,
    decided_by   TEXT,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    decided_at   TIMESTAMPTZ
);
-- At most one waiting request per payment.
CREATE UNIQUE INDEX IF NOT EXISTS replay_one_waiting ON replay_requests (payment_id)
    WHERE status = 'WAITING';

CREATE TABLE IF NOT EXISTS audit_log (
    id        BIGSERIAL PRIMARY KEY,
    at        TEXT      NOT NULL,  -- kept as text so the hash can be recomputed exactly
    actor     TEXT      NOT NULL,
    action    TEXT      NOT NULL,
    details   JSONB     NOT NULL,
    prev_hash TEXT      NOT NULL,
    hash      TEXT      NOT NULL
);

-- Layer 6: one row per model call. The daily limit counts these.
CREATE TABLE IF NOT EXISTS llm_calls (
    id      BIGSERIAL   PRIMARY KEY,
    at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    model   TEXT        NOT NULL,
    outcome TEXT        NOT NULL,  -- ok, or error <status>
    seconds REAL        NOT NULL
);
