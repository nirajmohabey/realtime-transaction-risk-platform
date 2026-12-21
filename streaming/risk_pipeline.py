"""
Spark Structured Streaming: Kafka -> event-time windows -> risk score -> decisions.

Sinks: Cassandra (window_decisions, alert_records), NDJSON alerts file, metrics JSON.
"""

from __future__ import annotations

import json
import logging
import os
import sys
import time
from collections import defaultdict
from typing import Any, Dict

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, count, current_timestamp, from_json, from_unixtime, max as spark_max,
    sum as spark_sum, udf, when, window,
)
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

PLATFORM_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if PLATFORM_ROOT not in sys.path:
    sys.path.insert(0, PLATFORM_ROOT)

from configs import load_platform
from streaming.event_limits import valid_event

from decision_engine.risk_scorer import load_thresholds  # noqa: E402

logging.basicConfig(
    level=logging.INFO,
    format="%(levelname)s %(name)s %(message)s",
)
logger = logging.getLogger("risk_platform.streaming")


def _env(name: str, default: str) -> str:
    return os.environ.get(name, default)


def build_spark(platform: Dict[str, Any], cassandra_host: str) -> SparkSession:
    sp = platform["spark"]
    pkgs = sp["packages"]
    jar_list = f"{pkgs['kafka']},{pkgs['cassandra']}"
    return (
        SparkSession.builder.appName(sp["app_name"])
        .config("spark.jars.packages", jar_list)
        .config("spark.cassandra.connection.host", cassandra_host)
        .config("spark.sql.shuffle.partitions", str(int(sp["shuffle_partitions"])))
        .getOrCreate()
    )


def main() -> None:
    platform = load_platform()
    cfg_path = _env("RISK_THRESHOLDS_PATH", os.path.join(PLATFORM_ROOT, "configs", "thresholds.yaml"))
    thresholds = load_thresholds(cfg_path)

    inv = int(thresholds["actions"]["investigate_min_score"])
    al = int(thresholds["actions"]["alert_min_score"])
    if inv > al:
        raise ValueError(
            f"Invalid thresholds: investigate_min_score ({inv}) must be <= alert_min_score ({al})"
        )

    wm = thresholds["watermark"]
    wd = thresholds["window"]["duration"]
    slide = thresholds["window"]["slide"]

    out_names = platform["outputs"]
    cass = platform["cassandra"]
    kafka = platform["kafka"]

    output_dir = _env("OUTPUT_DIR", os.path.join(PLATFORM_ROOT, "outputs"))
    os.makedirs(output_dir, exist_ok=True)
    alerts_path = os.path.join(output_dir, out_names["alerts_ndjson"])
    metrics_path = os.path.join(output_dir, out_names["metrics_json"])

    cassandra_host = _env("CASSANDRA_HOST", "cassandra")
    spark = build_spark(platform, cassandra_host)
    spark.sparkContext.setLogLevel("WARN")

    scorer_path = os.path.join(PLATFORM_ROOT, "decision_engine", "risk_scorer.py")
    spark.sparkContext.addPyFile(scorer_path)
    bc = spark.sparkContext.broadcast(thresholds)

    @udf(IntegerType())
    def score_udf(c, sa, ma):
        import risk_scorer as rs

        return rs.score_window(int(c), float(sa or 0), float(ma or 0), bc.value)

    @udf(StringType())
    def action_udf(s):
        import risk_scorer as rs

        return rs.decide_action(int(s), bc.value)

    topic = _env("KAFKA_TOPIC", kafka["topic"])
    bootstrap = _env("KAFKA_BOOTSTRAP_SERVERS", "broker:29092")
    checkpoint = _env("CHECKPOINT_DIR", os.path.join(PLATFORM_ROOT, "streaming", "checkpoint"))

    ks = cass["keyspace"]
    tbl_win = cass["tables"]["windows"]
    tbl_alt = cass["tables"]["alerts"]

    event_schema = StructType(
        [
            StructField("user_id", StringType(), False),
            StructField("event_ts", DoubleType(), False),
            StructField("event_type", StringType(), False),
            StructField("device_id", StringType(), False),
            StructField("geo", StringType(), False),
            StructField("amount", DoubleType(), False),
        ]
    )

    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap)
        .option("subscribe", topic)
        .option("startingOffsets", _env("KAFKA_STARTING_OFFSETS", "latest"))
        .option("failOnDataLoss", "false")
        .load()
    )

    # Kafka timestampType 1 is broker LogAppendTime. Never trust producer
    # CreateTime on older topics. Use the micro-batch clock for those records.
    received = when(col("timestampType") == 1, col("timestamp")).otherwise(current_timestamp())
    parsed = (
        raw.select(
            from_json(col("value").cast("string"), event_schema).alias("d"),
            received.cast("double").alias("received_seconds"),
        )
        .select("d.*", "received_seconds")
        .filter(col("user_id").isNotNull() & valid_event(
            col("amount"), col("event_ts"), col("received_seconds"), thresholds["input_limits"]
        ))
        .withColumn("event_ts", from_unixtime(col("event_ts")).cast("timestamp"))
    )

    windowed = (
        parsed.withWatermark("event_ts", wm)
        .groupBy(window(col("event_ts"), wd, slide), col("user_id"))
        .agg(
            count("*").alias("event_count"),
            spark_sum("amount").alias("sum_amount"),
            spark_max("amount").alias("max_amount"),
        )
        .withColumn("risk_score", score_udf(col("event_count"), col("sum_amount"), col("max_amount")))
        .withColumn("action", action_udf(col("risk_score")))
        .withColumn("window_start", col("window.start"))
        .withColumn("window_end", col("window.end"))
        .drop("window")
    )

    counters: Dict[str, Any] = {
        "batches_total": 0,
        "window_rows_total": 0,
        "action_alerts": 0,
        "action_investigate": 0,
        "action_normal": 0,
        "events_in_windows": 0,
        "last_batch_processing_ms": None,
        "updated_at_unix": None,
    }
    action_hist: Dict[str, int] = defaultdict(int)

    def foreach_batch(df, batch_id: int) -> None:
        if not df.take(1):
            return
        t0 = time.time()

        counters["batches_total"] += 1
        n_windows = df.count()
        counters["window_rows_total"] += n_windows
        ev_sum_row = df.agg(spark_sum("event_count").alias("s")).collect()[0]
        counters["events_in_windows"] += int(ev_sum_row["s"] or 0)

        df.write.format("org.apache.spark.sql.cassandra").mode("append").options(
            keyspace=ks, table=tbl_win
        ).save()

        alerts_df = df.filter(col("action").isin("ALERT", "INVESTIGATE"))
        has_alerts = bool(alerts_df.take(1))
        if has_alerts:
            alerts_df.write.format("org.apache.spark.sql.cassandra").mode("append").options(
                keyspace=ks, table=tbl_alt
            ).save()

        alert_lines = 0
        with open(alerts_path, "a", encoding="utf-8") as af:
            for row in alerts_df.toLocalIterator():
                alert_lines += 1
                rec = {
                    "schema_version": "1.0",
                    "kind": "risk_platform.alert",
                    "streaming_batch_id": batch_id,
                    "user_id": row["user_id"],
                    "window_start": row["window_start"].isoformat(),
                    "window_end": row["window_end"].isoformat(),
                    "event_count": int(row["event_count"]),
                    "sum_amount": float(row["sum_amount"] or 0),
                    "max_amount": float(row["max_amount"] or 0),
                    "risk_score": int(row["risk_score"]),
                    "action": row["action"],
                }
                af.write(json.dumps(rec, separators=(",", ":")) + "\n")

        for row in df.groupBy("action").count().collect():
            action_hist[row["action"]] += int(row["count"])
            if row["action"] == "ALERT":
                counters["action_alerts"] += int(row["count"])
            elif row["action"] == "INVESTIGATE":
                counters["action_investigate"] += int(row["count"])
            else:
                counters["action_normal"] += int(row["count"])

        elapsed_ms = round((time.time() - t0) * 1000, 2)
        counters["last_batch_processing_ms"] = elapsed_ms
        counters["updated_at_unix"] = time.time()
        counters["action_distribution_cumulative"] = dict(action_hist)
        denom = counters["window_rows_total"]
        counters["alert_rate"] = round(
            (counters["action_alerts"] + counters["action_investigate"]) / denom if denom else 0.0,
            6,
        )

        metrics_doc = {
            "schema_version": "1.0",
            "kind": "risk_platform.aggregated_metrics",
            "streaming": {
                "watermark": wm,
                "window_duration": wd,
                "window_slide": slide,
                "output_mode": "append",
            },
            "counters": counters,
        }
        with open(metrics_path, "w", encoding="utf-8") as mf:
            json.dump(metrics_doc, mf, indent=2)

        logger.info(
            "foreach_batch_done streaming_batch_id=%s windows=%s alert_ndjson_lines=%s processing_ms=%s",
            batch_id,
            n_windows,
            alert_lines,
            elapsed_ms,
        )

    logger.info(
        "stream_start topic=%s bootstrap=%s keyspace=%s checkpoint=%s",
        topic,
        bootstrap,
        ks,
        checkpoint,
    )

    q = (
        windowed.writeStream.outputMode("append")
        .foreachBatch(foreach_batch)
        .option("checkpointLocation", checkpoint)
        .start()
    )
    q.awaitTermination()


if __name__ == "__main__":
    main()
