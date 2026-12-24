"""Outbox relay: moves committed events from PostgreSQL to Kafka (at-least-once)."""
import json
import logging
import time
from collections.abc import Callable

from psycopg_pool import ConnectionPool

from app.config import settings
from app.db import init_schema, make_pool

log = logging.getLogger("relay")
Publish = Callable[[str, str, dict], None]  # must raise if the broker did not acknowledge


def relay_once(pool: ConnectionPool, publish: Publish, batch_size: int = 100) -> int:
    sent = 0
    with pool.connection() as conn, conn.transaction():
        # SKIP LOCKED: a second relay takes other rows instead of waiting on these.
        rows = conn.execute(
            "SELECT id, topic, message_key, payload FROM outbox WHERE published_at IS NULL "
            "ORDER BY id LIMIT %s FOR UPDATE SKIP LOCKED",
            (batch_size,),
        ).fetchall()
        for row in rows:
            try:
                publish(row["topic"], row["message_key"], row["payload"])
            except Exception as exc:
                log.exception("publish failed for outbox id=%s", row["id"])
                conn.execute(
                    "UPDATE outbox SET attempts = attempts + 1, last_error = %s WHERE id = %s",
                    (str(exc)[:500], row["id"]),
                )
                break  # don't jump ahead of a failed event
            conn.execute("UPDATE outbox SET published_at = now() WHERE id = %s", (row["id"],))
            sent += 1
    # A crash between publish and COMMIT means the event is sent again. Consumers must deduplicate.
    return sent


def kafka_publisher(bootstrap: str) -> Publish:
    from kafka import KafkaProducer

    producer = KafkaProducer(
        bootstrap_servers=bootstrap,
        acks="all",
        key_serializer=str.encode,
        value_serializer=lambda v: json.dumps(v).encode(),
    )

    def publish(topic: str, key: str, value: dict) -> None:
        producer.send(topic, key=key, value=value).get(timeout=10)

    return publish


def main() -> None:
    logging.basicConfig(level=logging.INFO)
    pool = make_pool(settings.database_url)
    init_schema(pool)
    publish = kafka_publisher(settings.kafka_bootstrap)
    while True:
        try:
            sent = relay_once(pool, publish, settings.relay_batch_size)
        except Exception:
            log.exception("relay loop error")
            sent = 0
        if not sent:
            time.sleep(settings.relay_poll_seconds)


if __name__ == "__main__":
    main()
