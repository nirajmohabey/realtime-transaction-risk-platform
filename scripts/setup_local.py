"""Create random, URL-safe credentials for one local Compose deployment."""

import os
import secrets
from pathlib import Path


def create_env(path: Path) -> None:
    keys = ("POSTGRES_SUPERUSER_PASSWORD", "AIRFLOW_DB_PASSWORD", "AIRFLOW_SECRET_KEY",
            "AIRFLOW_JWT_SECRET")
    with open(path, "x", opener=lambda name, flags: os.open(name, flags, 0o600)) as env:
        for key in keys:
            env.write(f"{key}={secrets.token_hex(32)}\n")


if __name__ == "__main__":
    try:
        create_env(Path(__file__).resolve().parents[1] / ".env")
    except FileExistsError:
        raise SystemExit("Existing .env preserved. Check README.md before rotating credentials.")
