"""Small stand-in for Spark: traffic.raw -> 10-second averages -> traffic.metrics.windowed."""
import json
import os
import time
from collections import defaultdict

from kafka import KafkaConsumer, KafkaProducer

KAFKA = os.getenv("KAFKA_INTERNAL_BOOTSTRAP", "localhost:9092")
TOPIC_RAW = os.getenv("TOPIC_RAW", "traffic.raw")
TOPIC_METRICS = os.getenv("TOPIC_METRICS", "traffic.metrics.windowed")
WINDOW = int(os.getenv("SPARK_WINDOW_SEC", "10"))

# name in the result -> name in traffic.raw
AVERAGES = {
    "avg_queue_length": "queue_length",
    "avg_main_queue": "main_queue_length",
    "avg_side_queue": "side_queue_length",
    "avg_waiting_time_sec": "avg_waiting_time_sec",
    "avg_speed_mps": "avg_speed_mps",
    "avg_occupancy_pct": "occupancy_pct",
    "avg_vehicle_count": "vehicle_count",
    "avg_co2_mg_per_s": "co2_mg_per_s",
}


def summarize(rows, window):
    last = rows[-1]
    emitted = max(r["emitted_ts_ms"] for r in rows)
    now_ms = int(time.time() * 1000)
    result = {k: last[k] for k in ("run_id", "scenario_id", "control_mode", "seed",
                                   "intersection_id", "active_plan")}
    for new_name, raw_name in AVERAGES.items():
        result[new_name] = round(sum(r[raw_name] for r in rows) / len(rows), 3)
    result.update(
        window_start_sim_sec=float(window * WINDOW),
        window_end_sim_sec=float((window + 1) * WINDOW),
        max_queue_length=max(r["queue_length"] for r in rows),
        record_count=len(rows),
        max_emitted_ts_ms=emitted,
        spark_processed_ts_ms=now_ms,
        spark_latency_ms=now_ms - emitted,
    )
    return result


def main():
    consumer = KafkaConsumer(TOPIC_RAW, bootstrap_servers=KAFKA, auto_offset_reset="latest",
                             value_deserializer=lambda b: json.loads(b.decode("utf-8")))
    producer = KafkaProducer(bootstrap_servers=KAFKA, key_serializer=str.encode,
                             value_serializer=lambda v: json.dumps(v).encode("utf-8"))
    windows = defaultdict(list)  # (run, intersection) -> rows of the open window
    print(f"[mock-spark] {TOPIC_RAW} -> {TOPIC_METRICS}, window={WINDOW}s")

    for message in consumer:
        row = message.value
        key = (row["run_id"], row["intersection_id"])
        window = int(row["sim_time_sec"] // WINDOW)
        rows = windows[key]
        if rows and window > rows[0]["sim_time_sec"] // WINDOW:
            result = summarize(rows, int(rows[0]["sim_time_sec"] // WINDOW))
            producer.send(TOPIC_METRICS, key=key[1], value=result)
            producer.flush()
            rows.clear()
        rows.append(row)


if __name__ == "__main__":
    main()
