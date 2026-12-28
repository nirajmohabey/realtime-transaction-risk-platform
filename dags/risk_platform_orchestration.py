"""
Orchestration only: bounded Kafka batches. Continuous load is handled by the risk-producer service.
"""

from __future__ import annotations

import sys
from datetime import datetime
from pathlib import Path

from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG

PLATFORM = Path("/opt/airflow/platform")
if str(PLATFORM) not in sys.path:
    sys.path.insert(0, str(PLATFORM))

from configs import load_producer

_PRODUCER = load_producer()
_SCHEDULE_CRON = str(_PRODUCER["airflow"]["schedule_cron"])


def emit_ingest_batch(**context) -> None:
    from producer.batch_emit import emit_batch

    k = _PRODUCER["kafka"]
    af = _PRODUCER["airflow"]

    logical = context.get("data_interval_start") or context["logical_date"]
    seed = 42 + (logical.hour * 37 + logical.minute * 13 + logical.day) % 50_000

    emit_batch(
        bootstrap_server=k["bootstrap_server_docker"],
        topic=k["topic"],
        count=int(af["batch_event_count"]),
        seed=seed,
        users=int(af["batch_users"]),
    )


default_args = {
    "owner": "risk-platform",
    "start_date": datetime(2026, 1, 1),
}

with DAG(
    dag_id="risk_platform_scheduled_ingest",
    default_args=default_args,
    schedule=_SCHEDULE_CRON,
    # Belongs to the DAG. In default_args it is ignored and every past run is queued.
    catchup=False,
    tags=["risk", "kafka", "ingest"],
    description="Bounded synthetic event batches to Kafka (orchestration-only)",
) as dag:
    PythonOperator(
        task_id="emit_synthetic_batch",
        python_callable=emit_ingest_batch,
    )
