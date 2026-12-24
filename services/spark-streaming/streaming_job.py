import json
import os
import time
from datetime import datetime, timezone

import clickhouse_connect
from kafka import KafkaProducer
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

# All config comes from .env (zero hardcoded topics/credentials/window knobs)
KAFKA_BOOTSTRAP = os.getenv("KAFKA_INTERNAL_BOOTSTRAP", "kafka:29092")
TOPIC_RAW = os.getenv("TOPIC_RAW", "traffic.raw")
TOPIC_METRICS = os.getenv("TOPIC_METRICS", "traffic.metrics.windowed")

CH_HOST = os.getenv("CLICKHOUSE_HOST", "clickhouse")
CH_PORT = int(os.getenv("CLICKHOUSE_HTTP_PORT", "8123"))
CH_DB = os.getenv("CLICKHOUSE_DB", "traffic_db")
CH_USER = os.getenv("CLICKHOUSE_USER", "traffic_user")
CH_PASS = os.getenv("CLICKHOUSE_PASSWORD", "traffic_pass")

WINDOW_SEC = int(os.getenv("SPARK_WINDOW_SEC", "10"))
WATERMARK_SEC = int(os.getenv("SPARK_WATERMARK_SEC", "1"))
TRIGGER_SEC = int(os.getenv("SPARK_TRIGGER_SEC", "2"))
SHUFFLE_PARTITIONS = os.getenv("SPARK_SHUFFLE_PARTITIONS", "4")

# Strict schema matching Part 2's traffic.raw JSON contract
RAW_SCHEMA = StructType([
    StructField("run_id", StringType(), False),
    StructField("scenario_id", StringType(), False),
    StructField("control_mode", StringType(), False),
    StructField("seed", IntegerType(), False),
    StructField("run_start_epoch", LongType(), False),
    StructField("sim_time_sec", DoubleType(), False),
    StructField("emitted_ts_ms", LongType(), False),
    StructField("intersection_id", StringType(), False),
    StructField("active_plan", StringType(), False),
    StructField("queue_length", IntegerType(), False),
    StructField("main_queue_length", IntegerType(), True),
    StructField("side_queue_length", IntegerType(), True),
    StructField("avg_waiting_time_sec", DoubleType(), False),
    StructField("avg_speed_mps", DoubleType(), False),
    StructField("occupancy_pct", DoubleType(), False),
    StructField("vehicle_count", IntegerType(), False),
    StructField("co2_mg_per_s", DoubleType(), True),
])


def connect_clients():
    """Retry until both ClickHouse and Kafka are reachable inside traffic-net."""
    while True:
        try:
            ch = clickhouse_connect.get_client(
                host=CH_HOST, port=CH_PORT, username=CH_USER, password=CH_PASS, database=CH_DB
            )
            ch.command("SELECT 1")
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                key_serializer=lambda k: k.encode("utf-8"),
                acks=1,
                linger_ms=5,
            )
            return ch, producer
        except Exception as exc:
            print(f"[spark-streaming] Waiting for ClickHouse/Kafka: {exc}")
            time.sleep(2)


def main():
    spark = (
        SparkSession.builder
        .appName("AdaptiveTrafficStructuredStreaming")
        .config("spark.sql.shuffle.partitions", SHUFFLE_PARTITIONS)
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    ch_client, kafka_producer = connect_clients()
    print(
        f"[spark-streaming] Ready. Reading {TOPIC_RAW} -> "
        f"{TOPIC_METRICS} + ClickHouse (window={WINDOW_SEC}s, watermark={WATERMARK_SEC}s)"
    )

    # 1. Read raw infinite event stream from Kafka
    raw_stream = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", TOPIC_RAW)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
    )

    # 2. Parse JSON bytes into typed columns + build event-time timestamp from sim clock
    parsed = (
        raw_stream
        .select(F.from_json(F.col("value").cast("string"), RAW_SCHEMA).alias("d"))
        .select("d.*")
        .filter(F.col("run_id").isNotNull() & F.col("intersection_id").isNotNull())
        .withColumn("main_queue_length", F.coalesce(F.col("main_queue_length"), F.col("queue_length")))
        .withColumn("side_queue_length", F.coalesce(F.col("side_queue_length"), F.lit(0)))
        .withColumn("co2_mg_per_s", F.coalesce(F.col("co2_mg_per_s"), F.lit(0.0)))
        .withColumn(
            "sim_event_ts",
            F.to_timestamp(F.col("run_start_epoch").cast("double") + F.col("sim_time_sec")),
        )
    )

    # 3. Group into tumbling event-time windows with watermark (NO control decisions here!)
    windowed = (
        parsed
        .withWatermark("sim_event_ts", f"{WATERMARK_SEC} seconds")
        .groupBy(
            F.col("run_id"),
            F.col("scenario_id"),
            F.col("control_mode"),
            F.col("seed"),
            F.col("run_start_epoch"),
            F.col("intersection_id"),
            F.window(F.col("sim_event_ts"), f"{WINDOW_SEC} seconds"),
        )
        .agg(
            # Deterministic latest plan by sim_time_sec (avoids non-deterministic F.last)
            F.max_by("active_plan", "sim_time_sec").alias("active_plan"),
            F.avg("queue_length").alias("avg_queue_length"),
            F.max("queue_length").alias("max_queue_length"),
            F.avg("main_queue_length").alias("avg_main_queue"),
            F.avg("side_queue_length").alias("avg_side_queue"),
            F.avg("avg_waiting_time_sec").alias("avg_waiting_time_sec"),
            F.avg("avg_speed_mps").alias("avg_speed_mps"),
            F.avg("occupancy_pct").alias("avg_occupancy_pct"),
            F.avg("vehicle_count").alias("avg_vehicle_count"),
            F.avg("co2_mg_per_s").alias("avg_co2_mg_per_s"),
            F.count(F.lit(1)).alias("record_count"),
            F.max("emitted_ts_ms").alias("max_emitted_ts_ms"),
        )
        .select(
            "run_id",
            "scenario_id",
            "control_mode",
            "seed",
            "intersection_id",
            (F.unix_timestamp(F.col("window.start")) - F.col("run_start_epoch")).cast("double").alias("window_start_sim_sec"),
            (F.unix_timestamp(F.col("window.end")) - F.col("run_start_epoch")).cast("double").alias("window_end_sim_sec"),
            "active_plan",
            "avg_queue_length",
            "max_queue_length",
            "avg_main_queue",
            "avg_side_queue",
            "avg_waiting_time_sec",
            "avg_speed_mps",
            "avg_occupancy_pct",
            "avg_vehicle_count",
            "avg_co2_mg_per_s",
            "record_count",
            "max_emitted_ts_ms",
        )
    )

    # 4. Dual sink per micro-batch: publish to Kafka (for Decision Service) + persist to ClickHouse
    def write_batch(batch_df, batch_id: int):
        t0 = time.perf_counter()
        rows = batch_df.collect()
        if not rows:
            return

        now_dt = datetime.now(timezone.utc)
        now_ms = int(now_dt.timestamp() * 1000)

        ch_rows = []
        total_records = 0

        for r in rows:
            spark_latency_ms = max(0, now_ms - int(r["max_emitted_ts_ms"]))
            total_records += int(r["record_count"])

            payload = {
                "run_id": r["run_id"],
                "scenario_id": r["scenario_id"],
                "control_mode": r["control_mode"],
                "seed": int(r["seed"]),
                "intersection_id": r["intersection_id"],
                "window_start_sim_sec": float(r["window_start_sim_sec"]),
                "window_end_sim_sec": float(r["window_end_sim_sec"]),
                "active_plan": r["active_plan"],
                "avg_queue_length": round(float(r["avg_queue_length"]), 3),
                "max_queue_length": int(r["max_queue_length"]),
                "avg_main_queue": round(float(r["avg_main_queue"]), 3),
                "avg_side_queue": round(float(r["avg_side_queue"]), 3),
                "avg_waiting_time_sec": round(float(r["avg_waiting_time_sec"]), 3),
                "avg_speed_mps": round(float(r["avg_speed_mps"]), 3),
                "avg_occupancy_pct": round(float(r["avg_occupancy_pct"]), 3),
                "avg_vehicle_count": round(float(r["avg_vehicle_count"]), 3),
                "avg_co2_mg_per_s": round(float(r["avg_co2_mg_per_s"]), 3),
                "record_count": int(r["record_count"]),
                "max_emitted_ts_ms": int(r["max_emitted_ts_ms"]),
                "spark_processed_ts_ms": now_ms,
                "spark_latency_ms": spark_latency_ms,
            }

            kafka_producer.send(TOPIC_METRICS, key=payload["intersection_id"], value=payload)

            ch_rows.append([
                now_dt, payload["run_id"], payload["scenario_id"], payload["control_mode"],
                payload["seed"], payload["intersection_id"], payload["window_start_sim_sec"],
                payload["window_end_sim_sec"], payload["active_plan"], payload["avg_queue_length"],
                payload["max_queue_length"], payload["avg_main_queue"], payload["avg_side_queue"],
                payload["avg_waiting_time_sec"], payload["avg_speed_mps"], payload["avg_occupancy_pct"],
                payload["avg_vehicle_count"], payload["avg_co2_mg_per_s"], payload["record_count"],
                payload["max_emitted_ts_ms"], payload["spark_processed_ts_ms"], payload["spark_latency_ms"],
            ])

        kafka_producer.flush()

        ch_client.insert(
            "window_metrics",
            ch_rows,
            column_names=[
                "recorded_at", "run_id", "scenario_id", "control_mode", "seed",
                "intersection_id", "window_start_sim_sec", "window_end_sim_sec",
                "active_plan", "avg_queue_length", "max_queue_length",
                "avg_main_queue", "avg_side_queue", "avg_waiting_time_sec",
                "avg_speed_mps", "avg_occupancy_pct", "avg_vehicle_count",
                "avg_co2_mg_per_s", "record_count", "max_emitted_ts_ms",
                "spark_processed_ts_ms", "spark_latency_ms",
            ],
        )

        duration_ms = max(1.0, (time.perf_counter() - t0) * 1000.0)
        rps = total_records / (duration_ms / 1000.0)
        ch_client.insert(
            "system_throughput",
            [[now_dt, int(batch_id), int(total_records), round(duration_ms, 2), round(rps, 2), 1]],
            column_names=["recorded_at", "batch_id", "records_processed", "batch_duration_ms", "records_per_sec", "stream_active"],
        )
        print(f"[Spark Batch {batch_id}] windows={len(rows)} raw_records={total_records} dur={duration_ms:.1f}ms rps={rps:.1f}")

    query = (
        windowed.writeStream
        .outputMode("append")
        .trigger(processingTime=f"{TRIGGER_SEC} seconds")
        .option("checkpointLocation", "/tmp/spark-checkpoint")
        .foreachBatch(write_batch)
        .start()
    )
    query.awaitTermination()


if __name__ == "__main__":
    main()
