import json
import os
import signal
import sys
import time
from datetime import datetime, timezone

import clickhouse_connect
from kafka import KafkaConsumer

KAFKA_BOOTSTRAP = os.getenv("KAFKA_INTERNAL_BOOTSTRAP", "kafka:29092")
TOPIC_COMMANDS = os.getenv("TOPIC_COMMANDS", "traffic.control.commands")
TOPIC_ACKS = os.getenv("TOPIC_ACKS", "traffic.control.acks")
TOPIC_SUMMARY = os.getenv("TOPIC_SUMMARY", "traffic.experiment.summary")

CH_HOST = os.getenv("CLICKHOUSE_HOST", "clickhouse")
CH_PORT = int(os.getenv("CLICKHOUSE_HTTP_PORT", "8123"))
CH_DB = os.getenv("CLICKHOUSE_DB", "traffic_db")
CH_USER = os.getenv("CLICKHOUSE_USER", "traffic_user")
CH_PASS = os.getenv("CLICKHOUSE_PASSWORD", "traffic_pass")

running = True


def _stop(_sig, _frame):
    global running
    running = False


signal.signal(signal.SIGTERM, _stop)
signal.signal(signal.SIGINT, _stop)


def connect_ch():
    """Retry until ClickHouse responds inside traffic-net."""
    while True:
        try:
            client = clickhouse_connect.get_client(
                host=CH_HOST, port=CH_PORT, username=CH_USER, password=CH_PASS, database=CH_DB
            )
            client.command("SELECT 1")
            return client
        except Exception as exc:
            print(f"[clickhouse-sink] Waiting for ClickHouse: {exc}")
            time.sleep(2)


def main():
    ch = connect_ch()
    consumer = KafkaConsumer(
        TOPIC_COMMANDS,
        TOPIC_ACKS,
        TOPIC_SUMMARY,
        bootstrap_servers=KAFKA_BOOTSTRAP,
        group_id="ch-sink-group",
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        value_deserializer=lambda b: json.loads(b.decode("utf-8")),
        consumer_timeout_ms=1000,
    )
    print(f"[clickhouse-sink] Listening to {TOPIC_COMMANDS}, {TOPIC_ACKS}, {TOPIC_SUMMARY}")

    while running:
        for msg in consumer:
            if not running:
                break
            now_dt = datetime.now(timezone.utc)
            d = msg.value
            try:
                if msg.topic == TOPIC_COMMANDS:
                    ch.insert(
                        "control_decisions",
                        [[
                            now_dt, d["command_id"], d["run_id"], d["scenario_id"],
                            d["control_mode"], int(d["seed"]), d["intersection_id"],
                            float(d["sim_time_sec"]), d["prev_plan"], d["target_plan"],
                            d["congestion_level"], int(d["consecutive_windows"]),
                            d.get("reason", ""), int(d["source_emitted_ts_ms"]), int(d["decision_ts_ms"]),
                        ]],
                        column_names=[
                            "recorded_at", "command_id", "run_id", "scenario_id", "control_mode",
                            "seed", "intersection_id", "sim_time_sec", "prev_plan", "target_plan",
                            "congestion_level", "consecutive_windows", "reason",
                            "source_emitted_ts_ms", "decision_ts_ms",
                        ],
                    )
                    print(f"[clickhouse-sink] Saved decision {d['intersection_id']}: {d['prev_plan']} -> {d['target_plan']}")
                elif msg.topic == TOPIC_ACKS:
                    ch.insert(
                        "control_acks",
                        [[
                            now_dt, d["command_id"], d["run_id"], d["scenario_id"],
                            d["control_mode"], int(d["seed"]), d["intersection_id"],
                            float(d["sim_time_sec"]), d["applied_plan"], 1 if d.get("success", True) else 0,
                            int(d["source_emitted_ts_ms"]), int(d["decision_ts_ms"]),
                            int(d["applied_ts_ms"]), int(d["end_to_end_latency_ms"]),
                        ]],
                        column_names=[
                            "recorded_at", "command_id", "run_id", "scenario_id", "control_mode",
                            "seed", "intersection_id", "sim_time_sec", "applied_plan", "success",
                            "source_emitted_ts_ms", "decision_ts_ms", "applied_ts_ms", "end_to_end_latency_ms",
                        ],
                    )
                    print(f"[clickhouse-sink] Saved ack {d['intersection_id']} (E2E={d['end_to_end_latency_ms']}ms)")
                elif msg.topic == TOPIC_SUMMARY:
                    ch.insert(
                        "experiment_summaries",
                        [[
                            now_dt, d["run_id"], d["scenario_id"], d["control_mode"],
                            int(d["seed"]), float(d["sim_duration_sec"]), int(d["total_vehicles"]),
                            float(d["throughput_veh_per_hour"]), float(d["avg_waiting_time_sec"]),
                            float(d["avg_queue_length"]), float(d["avg_travel_time_sec"]),
                            float(d["avg_speed_mps"]), float(d["avg_stops_per_veh"]),
                            float(d["total_co2_kg"]), int(d["total_plan_switches"]),
                            float(d["avg_e2e_latency_ms"]),
                        ]],
                        column_names=[
                            "recorded_at", "run_id", "scenario_id", "control_mode", "seed",
                            "sim_duration_sec", "total_vehicles", "throughput_veh_per_hour",
                            "avg_waiting_time_sec", "avg_queue_length", "avg_travel_time_sec",
                            "avg_speed_mps", "avg_stops_per_veh", "total_co2_kg",
                            "total_plan_switches", "avg_e2e_latency_ms",
                        ],
                    )
                    print(f"[clickhouse-sink] Saved summary for {d['run_id']}")
            except Exception as exc:
                print(f"[clickhouse-sink] Error inserting topic={msg.topic}: {exc}", file=sys.stderr)

    consumer.close()


if __name__ == "__main__":
    main()
