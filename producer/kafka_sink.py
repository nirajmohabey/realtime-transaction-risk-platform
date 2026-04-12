from __future__ import annotations

import logging
from typing import Iterable

from kafka import KafkaProducer

from producer.event_generator import event_to_json_bytes

logger = logging.getLogger(__name__)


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
    n = 0
    for ev in events:
        producer.send(topic, value=event_to_json_bytes(ev))
        n += 1
    producer.flush()
    if n:
        logger.info("kafka_send_complete topic=%s events=%s", topic, n)
    return n
