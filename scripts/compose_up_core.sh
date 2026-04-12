#!/usr/bin/env bash
# Core path: Kafka + Cassandra + Spark + schema init + producer + streaming job.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "${ROOT}"
docker compose up -d \
  zookeeper broker schema-registry \
  cassandra spark-master spark-worker \
  cassandra-init \
  risk-producer risk-streaming
printf "\nCore stack is up. Optional Airflow: docker compose up -d postgres webserver scheduler\n"
