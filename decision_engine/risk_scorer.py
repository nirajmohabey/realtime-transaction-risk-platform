"""
Rule-based risk scoring for windowed user activity (per user_id, per event-time window).

Executors receive this module via ``addPyFile``; they use the broadcast ``cfg`` dict only
(no filesystem reads). The driver loads YAML once and broadcasts the parsed mapping.

Scoring model (additive, capped):
    score = 0
    if event_count > max_events_per_window:  score += burst_score_weight
    if max_amount > amount_high:            score += amount_score_weight
    if sum_amount > sum_amount_high:        score += sum_score_weight
    return min(score, score_max)

Action mapping (mutually exclusive, highest severity wins):
    score >= alert_min_score        -> ALERT
    score >= investigate_min_score  -> INVESTIGATE
    else                            -> NORMAL

``investigate_min_score`` MUST be <= ``alert_min_score`` for a sensible ladder.
"""

from __future__ import annotations

import os
from typing import Any, Dict, Tuple


def load_thresholds(path: str | None = None) -> Dict[str, Any]:
    """Load thresholds from YAML (driver only). Path may be overridden via RISK_THRESHOLDS_PATH."""
    import yaml  # Spark workers import this module but do not have PyYAML.

    cfg_path = path or os.environ.get(
        "RISK_THRESHOLDS_PATH",
        os.path.join(os.path.dirname(__file__), "..", "configs", "thresholds.yaml"),
    )
    cfg_path = os.path.abspath(cfg_path)
    with open(cfg_path, "r", encoding="utf-8") as f:
        return yaml.safe_load(f)


def score_window(
    event_count: int,
    sum_amount: float,
    max_amount: float,
    cfg: Dict[str, Any],
) -> int:
    rules = cfg["rules"]
    score = 0
    if event_count > rules["max_events_per_window"]:
        score += int(rules["burst_score_weight"])
    if max_amount > rules["amount_high"]:
        score += int(rules["amount_score_weight"])
    if max_amount > rules.get("amount_extreme", float("inf")):
        score += int(rules["amount_extreme_score_weight"])
    if sum_amount > rules["sum_amount_high"]:
        score += int(rules["sum_score_weight"])
    cap = int(rules.get("score_max", 100))
    return min(cap, score)


def decide_action(risk_score: int, cfg: Dict[str, Any]) -> str:
    actions = cfg["actions"]
    alert_min = int(actions["alert_min_score"])
    inv_min = int(actions["investigate_min_score"])
    if risk_score >= alert_min:
        return "ALERT"
    if risk_score >= inv_min:
        return "INVESTIGATE"
    return "NORMAL"


def score_and_decide(
    event_count: int,
    sum_amount: float,
    max_amount: float,
    cfg: Dict[str, Any],
) -> Tuple[int, str]:
    s = score_window(event_count, sum_amount, max_amount, cfg)
    return s, decide_action(s, cfg)
