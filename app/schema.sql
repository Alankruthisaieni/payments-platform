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
