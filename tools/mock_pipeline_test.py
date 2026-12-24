"""
Standalone Part 1 Pipeline Verifier (runs on Windows host via localhost:9092).
1. Streams realistic K1/K2/K3 telemetry with a synthetic rush-hour surge into `traffic.raw`.
2. Concurrently listens to `traffic.metrics.windowed` to verify Spark produces real 10s windows.
3. Emits mock control decisions + acks (with measured real latency) to verify `clickhouse-sink`.
4. Emits 2 sample experiment summaries (fixed vs adaptive) to verify `experiment_summaries`.
"""
import json
import math
import random
import threading
import time

from kafka import KafkaConsumer, KafkaProducer

BOOTSTRAP = "localhost:9092"
RUN_ID = f"MOCK_S2_adaptive_seed42_{int(time.time())}"
INTERSECTIONS = ["K1", "K2", "K3"]


def mock_downstream_loop(producer: KafkaProducer, stop_event: threading.Event, active_plans: dict):
    consumer = KafkaConsumer(
        "traffic.metrics.windowed",
        bootstrap_servers=BOOTSTRAP,
        group_id=f"mock-verifier-{int(time.time())}",
        auto_offset_reset="latest",
        value_deserializer=lambda b: json.loads(b.decode("utf-8")),
        consumer_timeout_ms=500,
    )
    windows_seen = 0
    while not stop_event.is_set():
        for msg in consumer:
            if stop_event.is_set():
                break
            m = msg.value
            if m.get("run_id") != RUN_ID:
                continue
            windows_seen += 1
            iid = m["intersection_id"]
            q = m["avg_queue_length"]
            target = "plan_high_main" if q >= 12 else ("plan_medium" if q >= 6 else "plan_low")
            if target != active_plans[iid]:
                dec_ms = int(time.time() * 1000)
                cmd_id = f"mock-cmd-{iid}-{int(m['window_end_sim_sec'])}-{dec_ms}"
                cmd = {
                    "command_id": cmd_id,
                    "run_id": RUN_ID,
                    "scenario_id": "S2_surge",
                    "control_mode": "adaptive",
                    "seed": 42,
                    "intersection_id": iid,
                    "sim_time_sec": m["window_end_sim_sec"],
                    "prev_plan": active_plans[iid],
                    "target_plan": target,
                    "congestion_level": "HIGH" if q >= 12 else ("MEDIUM" if q >= 6 else "LOW"),
                    "consecutive_windows": 2,
                    "reason": f"Mock threshold trigger (avg_queue={q:.1f})",
                    "source_emitted_ts_ms": m["max_emitted_ts_ms"],
                    "decision_ts_ms": dec_ms,
                }
                producer.send("traffic.control.commands", key=iid, value=cmd)
                active_plans[iid] = target
                time.sleep(0.05)
                app_ms = int(time.time() * 1000)
                ack = {
                    "command_id": cmd_id,
                    "run_id": RUN_ID,
                    "scenario_id": "S2_surge",
                    "control_mode": "adaptive",
                    "seed": 42,
                    "intersection_id": iid,
                    "sim_time_sec": m["window_end_sim_sec"] + 1.0,
                    "applied_plan": target,
                    "success": True,
                    "source_emitted_ts_ms": m["max_emitted_ts_ms"],
                    "decision_ts_ms": dec_ms,
                    "applied_ts_ms": app_ms,
                    "end_to_end_latency_ms": max(0, app_ms - m["max_emitted_ts_ms"]),
                }
                producer.send("traffic.control.acks", key=iid, value=ack)
                producer.flush()
                print(
                    f"[MockConsumer] Spark window verified! {iid} -> {target} "
                    f"(queue={q:.1f}, E2E={ack['end_to_end_latency_ms']}ms)"
                )
    consumer.close()
    print(f"[MockConsumer] Total Spark windows received on traffic.metrics.windowed: {windows_seen}")


def main():
    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8"),
        acks=1,
    )
    active_plans = {iid: "plan_low" for iid in INTERSECTIONS}
    stop_event = threading.Event()
    t = threading.Thread(target=mock_downstream_loop, args=(producer, stop_event, active_plans), daemon=True)
    t.start()

    # Align epoch to 10s boundary so Spark tumbling windows align cleanly to 0, 10, 20, ...
    run_start_epoch = (int(time.time()) // 10) * 10
    rng = random.Random(42)
    print(f"[MockProducer] Streaming 123 sim-seconds for {RUN_ID} (~25s wall time)...")

    for step in range(1, 124):
        now_ms = int(time.time() * 1000)
        # Synthetic rush-hour surge peaking between sim steps 45..80
        surge = max(0.0, math.sin((step - 20) / 25.0)) * 14.0 if 20 <= step <= 95 else 0.0
        for idx, iid in enumerate(INTERSECTIONS):
            base_q = 3 + idx * 1.5 + surge * (1.0 - idx * 0.1) + rng.uniform(-1.0, 1.5)
            q = max(0, int(round(base_q)))
            wait = round(q * 2.3 + rng.uniform(1.0, 4.0), 2)
            speed = round(max(1.5, 12.0 - q * 0.45), 2)
            occ = round(min(95.0, q * 3.8 + rng.uniform(2.0, 6.0)), 2)
            msg = {
                "run_id": RUN_ID,
                "scenario_id": "S2_surge",
                "control_mode": "adaptive",
                "seed": 42,
                "run_start_epoch": run_start_epoch,
                "sim_time_sec": float(step),
                "emitted_ts_ms": now_ms,
                "intersection_id": iid,
                "active_plan": active_plans[iid],
                "queue_length": q,
                "main_queue_length": int(q * 0.75),
                "side_queue_length": q - int(q * 0.75),
                "avg_waiting_time_sec": wait,
                "avg_speed_mps": speed,
                "occupancy_pct": occ,
                "vehicle_count": q + rng.randint(4, 10),
                "co2_mg_per_s": round(18000.0 + q * 2400.0, 2),
            }
            producer.send("traffic.raw", key=iid, value=msg)
        producer.flush()
        time.sleep(0.2)

    time.sleep(5)
    stop_event.set()
    t.join(timeout=3)

    # Emit 2 mock experiment summaries (fixed vs adaptive) to verify Panel 8 & report script
    for mode, wait, q, travel, tput, spd, stops, co2, lat in [
        ("fixed", 42.8, 12.4, 152.0, 2890.0, 6.1, 2.35, 226.4, 0.0),
        ("adaptive", 27.1, 7.8, 121.5, 3310.0, 7.8, 1.48, 189.2, 540.5),
    ]:
        summary = {
            "run_id": f"MOCK_S2_{mode}_seed42_{int(time.time())}",
            "scenario_id": "S2_surge",
            "control_mode": mode,
            "seed": 42,
            "sim_duration_sec": 900.0,
            "total_vehicles": int(tput / 4),
            "throughput_veh_per_hour": tput,
            "avg_waiting_time_sec": wait,
            "avg_queue_length": q,
            "avg_travel_time_sec": travel,
            "avg_speed_mps": spd,
            "avg_stops_per_veh": stops,
            "total_co2_kg": co2,
            "total_plan_switches": 12 if mode == "adaptive" else 0,
            "avg_e2e_latency_ms": lat,
        }
        producer.send("traffic.experiment.summary", key=summary["run_id"], value=summary)
    producer.flush()
    producer.close()
    print("[MockProducer] Done! Now check all 5 ClickHouse tables.")


if __name__ == "__main__":
    main()
