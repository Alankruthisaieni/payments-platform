"""Kafka consumer for the ledger: retries, dead letters, and commit only after success."""
import json
import logging
import time
from uuid import UUID

import psycopg
from psycopg_pool import ConnectionPool

from app.config import settings
from app.db import init_schema, make_pool
from app.ledger import PermanentError, process_payment
from app.payments import TOPIC

log = logging.getLogger("ledger")
MAX_ATTEMPTS = 5


def parse(raw: bytes) -> tuple[UUID, UUID]:
    try:
        event = json.loads(raw)
        return UUID(event["event_id"]), UUID(event["payment"]["id"])
    except (ValueError, KeyError, TypeError, AttributeError) as exc:
        raise PermanentError(f"bad message: {exc!r}") from None


def dead_letter(pool: ConnectionPool, raw: bytes, error: Exception, attempts: int) -> None:
    with pool.connection() as conn:
        conn.execute(
            "INSERT INTO dead_letters (topic, payload, error, attempts) VALUES (%s, %s, %s, %s)",
            (TOPIC, raw.decode(errors="replace").replace("\x00", ""), str(error)[:500], attempts),
        )


def handle(pool: ConnectionPool, raw: bytes, sleep=time.sleep) -> str:
    """Returns an outcome if the message is finished with. Raises if it must be read again."""
    for attempt in range(1, MAX_ATTEMPTS + 1):
        try:
            return process_payment(pool, *parse(raw))
        except PermanentError as exc:
            error = exc
            break
        except psycopg.OperationalError:
            # Database down or busy: the message is fine, so never dead-letter it.
            if attempt == MAX_ATTEMPTS:
                raise
        except Exception as exc:  # noqa: BLE001 - unknown errors are retried, then parked
            error = exc
            if attempt == MAX_ATTEMPTS:
                break
        log.warning("attempt %s failed, retrying", attempt)
        sleep(2 ** (attempt - 1))  # exponential backoff: 1, 2, 4, 8 seconds
    log.error("dead-lettering after %s attempt(s): %s", attempt, error)
    dead_letter(pool, raw, error, attempt)
    return "DEAD_LETTERED"


def consume_one(consumer, pool: ConnectionPool, message, sleep=time.sleep) -> None:
    try:
        outcome = handle(pool, message.value, sleep)
    except Exception:
        log.exception("could not finish offset %s, will read it again", message.offset)
        from kafka import TopicPartition

        consumer.seek(TopicPartition(message.topic, message.partition), message.offset)
        sleep(5)
        return
    log.info("offset %s: %s", message.offset, outcome)
    consumer.commit()  # only now: a crash before this line means the message is delivered again


def main() -> None:
    from kafka import KafkaConsumer

    logging.basicConfig(level=logging.INFO)
    logging.getLogger("kafka").setLevel(logging.WARNING)
    pool = make_pool(settings.database_url)
    init_schema(pool)
    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=settings.kafka_bootstrap,
        group_id="ledger",
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        max_poll_records=1,
    )
    for message in consumer:
        consume_one(consumer, pool, message)


if __name__ == "__main__":
    main()
