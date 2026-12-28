"""
CLI: continuous or fixed-count synthetic events to Kafka.
Defaults come from configs/producer.yaml (override with flags).
"""

from __future__ import annotations

import argparse
import logging
import sys
import time
from itertools import islice
from pathlib import Path

# Repo root on PYTHONPATH (Docker: /app; local: project root)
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


def _generator_from_producer_yaml(gen: dict) -> GeneratorConfig:
    return GeneratorConfig(
        seed=int(gen["seed"]),
        base_users=int(gen["base_users"]),
        anomaly_user_fraction=float(gen["anomaly_user_fraction"]),
        burst_probability=float(gen["burst_probability"]),
        mega_amount_probability=float(gen["mega_amount_probability"]),
        geo_skew_normal=list(gen["geo_skew_normal"]),
    )


def main() -> None:
    y = load_producer()
    k = y["kafka"]
    g = y["generator"]
    cont = y["continuous"]
    cli_def = y["cli"]

    base_gen = _generator_from_producer_yaml(g)

    p = argparse.ArgumentParser(description="Synthetic risk events to Kafka")
    p.add_argument(
        "--bootstrap-server",
        default=k["bootstrap_server_local"],
        help="Kafka bootstrap servers (comma-separated for multi-broker)",
    )
    p.add_argument("--topic", default=k["topic"])
    p.add_argument("--seed", type=int, default=base_gen.seed)
    p.add_argument("--users", type=int, default=base_gen.base_users)
    p.add_argument(
        "--mode",
        choices=("continuous", "count"),
        default=cli_def["mode"],
        help="continuous: paced batches; count: emit N and exit",
    )
    p.add_argument("--count", type=int, default=int(cli_def["count_mode_events"]))
    p.add_argument("--events-per-sec", type=float, default=float(cont["events_per_sec"]))
    p.add_argument("--batch-size", type=int, default=int(cont["batch_size"]))
    args = p.parse_args()

    if args.count < 0 or args.batch_size <= 0 or args.events_per_sec <= 0 or args.users <= 0:
        p.error("count must be nonnegative and batch size, rate and users must be positive")

    cfg = GeneratorConfig(
        seed=args.seed,
        base_users=args.users,
        anomaly_user_fraction=base_gen.anomaly_user_fraction,
        burst_probability=base_gen.burst_probability,
        mega_amount_probability=base_gen.mega_amount_probability,
        geo_skew_normal=list(base_gen.geo_skew_normal),
    )
    producer = make_producer(args.bootstrap_server)
    try:
        interval = max(0.001, args.batch_size / max(0.001, args.events_per_sec))

        if args.mode == "count":
            gen = event_stream(cfg, max_events=args.count)
            sent = send_events(producer, args.topic, gen)
            logger.info("emit_finished mode=count delivered=%s topic=%s", sent, args.topic)
            return

        logger.info(
            "emit_start mode=continuous target_eps=%s batch_size=%s topic=%s",
            args.events_per_sec,
            args.batch_size,
            args.topic,
        )
        it = event_stream(cfg, max_events=None)
        while True:
            batch = list(islice(it, args.batch_size))
            if not batch:
                break
            send_events(producer, args.topic, batch)
            time.sleep(interval)
    finally:
        producer.close(timeout=10)


if __name__ == "__main__":
    main()
