"""
Single bounded emit for schedulers (e.g. Airflow). No long-running loops in the worker process.
"""

from __future__ import annotations

import argparse
import logging
import sys
from pathlib import Path

_REPO_ROOT = Path(__file__).resolve().parents[1]
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

from configs import load_producer

from producer.event_generator import GeneratorConfig, event_stream
from producer.kafka_sink import make_producer, send_events

logging.basicConfig(
    level=logging.INFO,
    format="%(levelname)s %(name)s %(message)s",
)
logger = logging.getLogger(__name__)


def _generator_from_yaml(gen: dict, seed: int, users: int) -> GeneratorConfig:
    return GeneratorConfig(
        seed=seed,
        base_users=users,
        anomaly_user_fraction=float(gen["anomaly_user_fraction"]),
        burst_probability=float(gen["burst_probability"]),
        mega_amount_probability=float(gen["mega_amount_probability"]),
        geo_skew_normal=list(gen["geo_skew_normal"]),
    )


def emit_batch(
    bootstrap_server: str,
    topic: str,
    count: int,
    seed: int,
    users: int,
) -> int:
    if count < 0 or users <= 0:
        raise ValueError("count must be nonnegative and users must be positive")
    gen_yaml = load_producer()["generator"]
    cfg = _generator_from_yaml(gen_yaml, seed=seed, users=users)
    producer = make_producer(bootstrap_server)
    try:
        return send_events(producer, topic, event_stream(cfg, max_events=count))
    finally:
        producer.close(timeout=10)


def main() -> None:
    y = load_producer()
    k = y["kafka"]
    af = y["airflow"]
    p = argparse.ArgumentParser()
    p.add_argument("--bootstrap-server", default=k["bootstrap_server_docker"])
    p.add_argument("--topic", default=k["topic"])
    p.add_argument("--count", type=int, default=int(af["batch_event_count"]))
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--users", type=int, default=int(af["batch_users"]))
    args = p.parse_args()
    n = emit_batch(
        args.bootstrap_server,
        args.topic,
        args.count,
        args.seed,
        args.users,
    )
    logger.info("batch_emit_complete delivered=%s topic=%s", n, args.topic)


if __name__ == "__main__":
    main()
