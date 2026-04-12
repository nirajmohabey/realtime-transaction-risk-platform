"""
Repository configuration loaders (driver / CLI processes only).

Executors in Spark receive rule logic via ``risk_scorer.py`` and a broadcast ``thresholds``
dict; they must not import this package.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any, Dict, Optional

import yaml

REPO_ROOT = Path(__file__).resolve().parent.parent


def _read_yaml(relative: str) -> Dict[str, Any]:
    path = REPO_ROOT / "configs" / relative
    with path.open("r", encoding="utf-8") as f:
        data = yaml.safe_load(f)
    if not isinstance(data, dict):
        raise ValueError(f"Config {relative} must parse to a mapping")
    return data


def load_platform() -> Dict[str, Any]:
    """Kafka topic names, Cassandra identifiers, Spark package coordinates, output filenames."""
    return _read_yaml("platform.yaml")


def load_producer() -> Dict[str, Any]:
    """Synthetic generator, Kafka bootstrap defaults, Airflow batch sizing."""
    return _read_yaml("producer.yaml")


def load_thresholds(path: Optional[Path] = None) -> Dict[str, Any]:
    """Windowing, watermark, scoring rules, and action thresholds."""
    p = path or (REPO_ROOT / "configs" / "thresholds.yaml")
    with p.open("r", encoding="utf-8") as f:
        data = yaml.safe_load(f)
    if not isinstance(data, dict):
        raise ValueError("thresholds.yaml must parse to a mapping")
    return data
