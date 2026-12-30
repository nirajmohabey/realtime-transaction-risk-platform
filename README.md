# Real-Time Transaction Risk Platform

## 1. Executive summary

A Kafka producer sends payment and session events to Spark. Spark groups them by event time, applies risk rules, and writes results to Cassandra and local JSON files. Airflow runs bounded batches.

The goal is to show how **streaming semantics**, **orchestration boundaries**, and **explicit decision logic** fit together—the sort of system you can defend in a senior data / platform interview. It is **not** a hardened production deployment.

## 2. Problem definition

Operations and trust-and-safety teams need **timely, explainable** signals when short-horizon behavior diverges from baseline: **velocity spikes**, **large single transactions**, or **concentrated spend** in a window. For each **user** and each **completed event-time window**, the pipeline answers: **alert**, **investigate**, or **normal**.

Data is **synthetic** but **structured** so windows, watermarks, and rules behave like a real stream—without claiming calibrated fraud detection on live traffic.

## 3. Architecture overview

Logical flow (Docker Compose provides the runtime):

```text
┌──────────────────────┐     ┌────────────────┐     ┌─────────────────────────────┐
│ Producer (continuous)│     │ Kafka          │     │ Spark Structured Streaming   │
│ Airflow (batch only) │────▶│ topic (config) │────▶│ windows + rule scoring       │
└──────────────────────┘     └────────────────┘     └──────────────┬──────────────┘
                                                                 │
                                                                 ▼
                    ┌────────────────────────────────────────────────────────────┐
                    │ Sinks                                                       │
                    │ • Cassandra: window_decisions, alert_records (see platform) │
                    │ • outputs/alerts_stream.json (NDJSON, one record per line)    │
                    │ • outputs/aggregated_metrics.json (single JSON document)    │
                    └────────────────────────────────────────────────────────────┘
```

**Compose services** (subset): Zookeeper, Kafka broker, Schema Registry, Confluent Control Center (Kafka UI), Spark master/worker, Cassandra, optional Postgres + Airflow. **Service name for Cassandra is `cassandra`** (matches `CASSANDRA_HOST` in the streaming container).

**Configuration of names** (topic, keyspace, table names, Spark coordinates) lives in **`configs/platform.yaml`**. **Windowing, watermark, and scoring** live in **`configs/thresholds.yaml`**. **Producer behavior and Airflow batch sizes** live in **`configs/producer.yaml`**.

## 4. Data flow (end-to-end)

1. **Ingestion** (`producer/`): builds JSON events: `user_id`, `event_ts` (Unix seconds, float), `event_type`, `device_id`, `geo`, `amount`. **Seeded RNG** and YAML-tuned mixture of normal traffic and **injected** burst / tail-amount patterns (`configs/producer.yaml`).
2. **Kafka**: append-only log; topic default `risk_events` (overridable via env / platform config).
3. **Spark**: parse JSON → **event-time** column → **watermark** + **tumbling windows** → per `(user_id, window)` metrics: `event_count`, `sum_amount`, `max_amount`.
4. **Decision engine** (`decision_engine/risk_scorer.py`): **additive score**, capped; **threshold → action** mapping (same file, broadcast config on the cluster).
5. **Sinks**: every completed window row to **`window_decisions`**; **ALERT** / **INVESTIGATE** rows also to **`alert_records`** and to the **NDJSON** alerts file; **aggregated_metrics.json** updated each micro-batch on the Spark driver.

Malformed JSON **silently drops** rows at parse time (no dead-letter path in this repo).

## 5. Streaming logic

- **Event-time** is taken from the payload (`event_ts`), not from processing time.
- **Watermark** and **window duration / slide** are defined in **`configs/thresholds.yaml`** (defaults: 90s lateness, 5-minute tumbling windows).
- **Stateful aggregation**: Spark maintains window state; **late** events within the watermark update aggregates; when the engine **closes** a window per policy, the stream emits rows in **`append`** output mode (see Spark docs for windowed aggregation + watermark).
- **Starting offsets** default to **`latest`** in code; the Compose stack sets **`earliest`** for `risk-streaming` so a cold start can replay from the log tail policy you choose—tune via `KAFKA_STARTING_OFFSETS`.

## 6. Decision system

**Score** (additive, upper cap `score_max`):

| Signal | Condition | Adds (weight key in YAML) |
|--------|-----------|----------------------------|
| Burst | `event_count > max_events_per_window` | `burst_score_weight` |
| Single txn | `max_amount > amount_high` | `amount_score_weight` |
| Very large txn | `max_amount > amount_extreme` | `amount_extreme_score_weight`, added to the row above |
| Window spend | `sum_amount > sum_amount_high` | `sum_score_weight` |

**Actions** (mutually exclusive):

| Condition | Action |
|-----------|--------|
| `score >= alert_min_score` | `ALERT` |
| `score >= investigate_min_score` | `INVESTIGATE` |
| else | `NORMAL` |

**Invariant** (enforced at stream driver startup): `investigate_min_score <= alert_min_score`.

Full numbers are in **`configs/thresholds.yaml`**; do not hardcode them in application logic.

## 7. Outputs and metrics

**`outputs/alerts_stream.json`** — **newline-delimited JSON**. Each line is one object, for example:

```json
{"schema_version":"1.0","kind":"risk_platform.alert","streaming_batch_id":3,"user_id":"u-00012","window_start":"...","window_end":"...","event_count":31,"sum_amount":1200.0,"max_amount":9200.0,"risk_score":75,"action":"ALERT"}
```

**`outputs/aggregated_metrics.json`** — single JSON document, rewritten each micro-batch:

```json
{
  "schema_version": "1.0",
  "kind": "risk_platform.aggregated_metrics",
  "streaming": { "watermark": "...", "window_duration": "...", "window_slide": "...", "output_mode": "append" },
  "counters": {
    "batches_total": 0,
    "window_rows_total": 0,
    "action_alerts": 0,
    "action_investigate": 0,
    "action_normal": 0,
    "events_in_windows": 0,
    "last_batch_processing_ms": null,
    "updated_at_unix": null,
    "action_distribution_cumulative": {},
    "alert_rate": 0.0
  }
}
```

**Interpretation**

- **`last_batch_processing_ms`**: driver-side **foreachBatch** wall time (Cassandra + file I/O + small Spark actions)—**not** end-to-end latency from event occurrence to decision.
- **`alert_rate`**: cumulative \((\text{ALERT}+\text{INVESTIGATE}) / \text{window_rows_total}\) over the job lifetime for this driver process.

Structured **application logs** use the `risk_platform.streaming` logger (e.g. `foreach_batch_done ...`).

## 8. Airflow

DAG **`risk_platform_scheduled_ingest`** calls **`emit_batch`** once per schedule tick—**no** long-running loops inside the task. Schedule cron is read from **`configs/producer.yaml`** at DAG import time. Continuous volume is still expected from **`risk-producer`**.

## 9. Runbook

Use Python 3 and Docker Compose v2+ on a trusted development host. Only local
clients can reach the published ports. ZooKeeper, Cassandra, Spark RPC and
PostgreSQL have no host ports. Internal clients and local producers are trusted.
Use authenticated, encrypted services before sharing this stack across hosts.

**Upgrading an older checkout**: Airflow moved from 2.6 to 3.4 and PostgreSQL from
14 to 17. The metadata database holds only local run history, so start it fresh.
`docker compose down -v --remove-orphans` deletes that history and the local Kafka
and Cassandra data. Then move the old `.env` aside and run `scripts/setup_local.py`
again. It now also creates `AIRFLOW_JWT_SECRET`.

**One command (Bash)** — from the repository root:

```bash
bash scripts/compose_up_core.sh
```

**Equivalent Compose** (explicit service list):

```bash
python3 scripts/setup_local.py  # once per fresh deployment
docker compose up -d zookeeper broker schema-registry cassandra spark-master spark-worker cassandra-init risk-producer risk-streaming
```

**Optional Airflow**:

```bash
docker compose up -d --wait api-server dag-processor scheduler
# Enter a unique password at the prompt.
docker compose exec api-server airflow users create --username operator --firstname Local --lastname Operator --role Admin --email operator@example.com
```

The helper creates a private, ignored `.env` with distinct random hex values.
The Bash launcher runs it on first use. Keep this file and rendered Compose
configuration private. PostgreSQL initialization runs only on new volumes.
For existing deployments, back up data, rotate the database and signing secrets,
move Airflow to a non-superuser login as in `script/init-airflow.sql`, and
disable or reset any old administrator account before restarting.

The stream discards missing or non-finite values and amounts outside 0–50,000
before aggregation. It checks event time against broker append time (or the
micro-batch clock for older producer-timestamped records). The default range
is 90 seconds behind through 5 seconds ahead. See `configs/thresholds.yaml`.
If an old watermark is already invalid, stop the query and preserve the checkpoint.
Replay verified broker-timestamped data into separate outputs with a new checkpoint,
then reconcile results before resuming. Older producer-timestamped records outside
the current time bounds need a separate trusted backfill.

**UIs (defaults)**  

- Control Center: `http://localhost:9021`  
- Airflow: `http://localhost:8080` (create your own account as shown above).
- Spark master UI: `http://localhost:9090`

**Host-only producer** (Kafka on `localhost:9092`):

```bash
pip install kafka-python pyyaml
export PYTHONPATH=$(pwd)   # or set PYTHONPATH on Windows to the repo root
python -m producer.main --bootstrap-server localhost:9092 --mode count --count 5000
```

The **reference** streaming path is the **`risk-streaming`** service (Spark + driver config aligned to Compose networking).

## 10. Repository layout

| Path | Role |
|------|------|
| `configs/` | YAML: platform IDs, thresholds, producer + Airflow defaults (`configs/__init__.py` loaders) |
| `producer/` | Synthetic events + Kafka I/O |
| `streaming/` | Spark Structured Streaming job |
| `decision_engine/` | Pure scoring (also shipped to executors via `addPyFile`) |
| `storage/` | Cassandra DDL (**must** match `configs/platform.yaml`) |
| `scripts/` | `run_streaming.sh` (PyYAML bootstrap + `spark-submit`), `compose_up_core.sh` |
| `dags/` | Airflow DAG |
| `outputs/` | Generated files (JSON bodies gitignored; directory retained) |

## 11. Limitations (explicit)

- **Synthetic data**; rules are **not** tuned to real fraud base rates or cost-sensitive thresholds.
- **Rule-based** only (no online ML); transparency trades off optimality.
- **Single broker**, **Cassandra RF=1**, **no TLS/auth** between components—appropriate for **local** demonstration, not a security posture.
- **Driver-local** metrics/alerts files are **not** HA; replacing them with durable object storage and exactly-once delivery would be a separate design.
- **No** Schema Registry enforcement in the Spark path; invalid JSON is dropped.
- **Metrics and log timings** are **diagnostic**, not contractual SLOs.

---

Infrastructure behavior (Kafka, Spark, Cassandra, Airflow) follows vendor documentation. Application logic and structure are maintained as part of this repository.

### Kafka delivery and retries

The producer requests all in-sync replica acknowledgments and checks each future after flushing up to 500 records at a time. Logs count attempted records, acknowledged deliveries, known failures and unconfirmed outcomes. A timeout can leave delivery unknown. A successful count reflects broker acknowledgments only. It does not confirm downstream processing by Spark or Cassandra.

The first incomplete chunk stops the run after all its futures have been checked. The CLI exits unsuccessfully and Airflow receives a task failure. Earlier chunks may have reached Kafka. Replaying an entire batch can therefore duplicate events. The producer does not automatically replay a partially delivered chunk.

Run the offline checks with Python 3.11 and `python -m pip install kafka-python==2.0.2 PyYAML==6.0.1 pytest`, then `python -m pytest -q`. No broker is needed.
