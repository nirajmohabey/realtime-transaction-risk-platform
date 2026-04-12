"""
Reproducible synthetic event stream: normal baseline + injected risk patterns.

Kafka value (JSON object, UTF-8):
    user_id, event_ts (Unix seconds, float), event_type, device_id, geo, amount
"""

from __future__ import annotations

import json
import random
import time
from dataclasses import dataclass, field
from typing import Any, Dict, Iterator, List, Optional

EVENT_TYPES = ("payment", "login", "transfer", "card_present", "password_reset")


@dataclass
class GeneratorConfig:
    seed: int = 42
    base_users: int = 500
    anomaly_user_fraction: float = 0.08
    burst_probability: float = 0.12
    mega_amount_probability: float = 0.06
    geo_skew_normal: List[str] = field(
        default_factory=lambda: ["US", "US", "US", "CA", "GB", "DE", "IN"]
    )


def _device_pool(rng: random.Random, n: int = 80) -> List[str]:
    return [f"dev-{i}" for i in range(n)]


def _amount_payment(rng: random.Random, risky_user: bool) -> float:
    mu = 4.2 if not risky_user else 5.0
    sigma = 0.55 if not risky_user else 0.95
    raw = rng.lognormvariate(mu, sigma)
    return round(min(raw, 50_000.0), 2)


def _maybe_anomaly_payload(
    rng: random.Random,
    user_id: str,
    device_id: str,
    geo: str,
    risky_user: bool,
    cfg: GeneratorConfig,
) -> Optional[Dict[str, Any]]:
    p_fire = 0.65 if not risky_user else 0.82
    if rng.random() > p_fire:
        return None

    event_type = rng.choices(
        population=list(EVENT_TYPES),
        weights=[0.45, 0.2, 0.15, 0.12, 0.08],
        k=1,
    )[0]

    amount = 0.0
    if event_type in ("payment", "transfer", "card_present"):
        amount = _amount_payment(rng, risky_user)

    if risky_user and rng.random() < cfg.mega_amount_probability and amount > 0:
        amount = round(rng.uniform(12_000.0, 45_000.0), 2)

    if risky_user and rng.random() < cfg.burst_probability:
        event_type = "payment"

    ts = time.time()
    return {
        "user_id": user_id,
        "event_ts": ts,
        "event_type": event_type,
        "device_id": device_id,
        "geo": geo,
        "amount": amount,
    }


def burst_events(
    rng: random.Random,
    user_id: str,
    base_geo: str,
    n: int,
    start_ts: float,
) -> List[Dict[str, Any]]:
    """Rapid-fire events (velocity anomaly) for risky personas."""
    dev = f"dev-{rng.randint(0, 79)}"
    out: List[Dict[str, Any]] = []
    for i in range(n):
        out.append(
            {
                "user_id": user_id,
                "event_ts": start_ts + i * 0.04,
                "event_type": rng.choice(("login", "password_reset", "payment")),
                "device_id": dev,
                "geo": base_geo if rng.random() < 0.7 else rng.choice(["RU", "NG", "BR"]),
                "amount": round(rng.lognormvariate(3.0, 0.4), 2) if rng.random() < 0.3 else 0.0,
            }
        )
    return out


def event_stream(
    cfg: GeneratorConfig,
    max_events: Optional[int] = None,
) -> Iterator[Dict[str, Any]]:
    rng = random.Random(cfg.seed)
    devices = _device_pool(rng)
    users = [f"u-{i:05d}" for i in range(cfg.base_users)]
    risky = set(rng.sample(users, k=max(1, int(len(users) * cfg.anomaly_user_fraction))))

    emitted = 0
    idx = 0
    while max_events is None or emitted < max_events:
        user_id = users[idx % len(users)]
        idx += 1
        risky_user = user_id in risky
        geo = rng.choice(cfg.geo_skew_normal)
        device_id = rng.choice(devices)

        if risky_user and rng.random() < cfg.burst_probability * 0.5:
            start = time.time()
            chunk = burst_events(rng, user_id, geo, n=rng.randint(18, 35), start_ts=start)
            for ev in chunk:
                if max_events is not None and emitted >= max_events:
                    return
                yield ev
                emitted += 1
            continue

        ev = _maybe_anomaly_payload(rng, user_id, device_id, geo, risky_user, cfg)
        if ev is None:
            continue
        if max_events is not None and emitted >= max_events:
            return
        yield ev
        emitted += 1


def event_to_json_bytes(ev: Dict[str, Any]) -> bytes:
    payload = {
        "user_id": ev["user_id"],
        "event_ts": float(ev["event_ts"]),
        "event_type": ev["event_type"],
        "device_id": ev["device_id"],
        "geo": ev["geo"],
        "amount": float(ev["amount"]),
    }
    return json.dumps(payload, separators=(",", ":")).encode("utf-8")
