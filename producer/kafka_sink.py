from __future__ import annotations

import logging
from itertools import islice
from typing import Iterable

from kafka import KafkaProducer
from kafka.errors import KafkaTimeoutError

from producer.event_generator import event_to_json_bytes

logger = logging.getLogger(__name__)


CHUNK_SIZE = 500
FLUSH_TIMEOUT_SECONDS = 30


class DeliveryError(RuntimeError):
    """Counts cover attempted records only, including unknown delivery outcomes."""

    def __init__(self, attempted: int, delivered: int, failed: int, unconfirmed: int):
        self.attempted = attempted
        self.delivered = delivered
        self.failed = failed
        self.unconfirmed = unconfirmed
        super().__init__(
            f"Kafka delivery incomplete: attempted={attempted} delivered={delivered} "
            f"failed={failed} unconfirmed={unconfirmed}"
        )


def make_producer(bootstrap_servers: str) -> KafkaProducer:
    hosts = [h.strip() for h in bootstrap_servers.split(",")]
    return KafkaProducer(
        bootstrap_servers=hosts,
        acks="all",
        linger_ms=5,
        retries=3,
        max_block_ms=10_000,
    )


def send_events(
    producer: KafkaProducer,
    topic: str,
    events: Iterable[dict],
) -> int:
    """Return acknowledged records, or fail after checking the entire current chunk."""
    attempted = delivered = failed = unconfirmed = 0
    stream = iter(events)
    while batch := list(islice(stream, CHUNK_SIZE)):
        pending = []
        first_error = None
        for event in batch:
            attempted += 1
            try:
                pending.append(producer.send(topic, value=event_to_json_bytes(event)))
            except Exception as exc:
                # A synchronous failure did not return a delivery future.
                failed += 1
                first_error = first_error or exc
        if pending:
            try:
                producer.flush(timeout=FLUSH_TIMEOUT_SECONDS)
            except Exception as exc:
                first_error = first_error or exc

        # Flush completion alone says nothing about individual record success.
        for future in pending:
            try:
                future.get(timeout=0)
            except (KafkaTimeoutError, TimeoutError) as exc:
                unconfirmed += 1
                first_error = first_error or exc
            except Exception as exc:
                failed += 1
                first_error = first_error or exc
            else:
                delivered += 1

        if first_error is not None:
            error = DeliveryError(attempted, delivered, failed, unconfirmed)
            logger.error("kafka_send_incomplete topic=%s %s", topic, error)
            raise error from first_error

    logger.info("kafka_send_complete topic=%s attempted=%s delivered=%s failed=0 unconfirmed=0",
                topic, attempted, delivered)
    return delivered
