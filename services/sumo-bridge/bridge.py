"""SUMO <-> Kafka: sends traffic data, applies signal plans, reports the result."""
import json
import os
import queue
import threading
import time
import xml.etree.ElementTree as ET
from pathlib import Path

import traci
import yaml
from kafka import KafkaConsumer, KafkaProducer

ROOT = Path(os.getenv("PROJECT_ROOT") or Path(__file__).resolve().parents[2])
KAFKA = os.getenv("KAFKA_INTERNAL_BOOTSTRAP", "localhost:9092")
TOPIC_RAW = os.getenv("TOPIC_RAW", "traffic.raw")
TOPIC_COMMANDS = os.getenv("TOPIC_COMMANDS", "traffic.control.commands")
TOPIC_ACKS = os.getenv("TOPIC_ACKS", "traffic.control.acks")
TOPIC_SUMMARY = os.getenv("TOPIC_SUMMARY", "traffic.experiment.summary")

SCENARIO = os.getenv("SCENARIO_ID", "S2_surge")
MODE = os.getenv("CONTROL_MODE", "adaptive")
SEED = int(os.getenv("SEED", "42"))
DURATION = int(os.getenv("SIM_DURATION_SEC", "900"))
STEP_DELAY = float(os.getenv("STEP_DELAY_SEC", "0.25"))
RUN_ID = os.getenv("RUN_ID") or f"{SCENARIO}_{MODE}_seed{SEED}_{int(time.time())}"
START_PLAN = os.getenv("START_PLAN", "plan_fixed")
FREE_SPEED = float(os.getenv("FREE_SPEED_MPS", "13.9"))  # reported when a road is empty
EXTRA_STEPS = 3  # lets Spark close the last window

RUN_INFO = {"run_id": RUN_ID, "scenario_id": SCENARIO, "control_mode": MODE, "seed": SEED}


def now_ms():
    return int(time.time() * 1000)


# ---------- commands from the decision service ----------

def listen_commands(commands, ready, stop):
    """Runs in its own thread, so waiting for Kafka never stops the simulation."""
    consumer = KafkaConsumer(
        TOPIC_COMMANDS,
        bootstrap_servers=KAFKA,
        group_id=f"sumo-bridge-{RUN_ID}",
        auto_offset_reset="latest",
        value_deserializer=lambda b: json.loads(b.decode("utf-8")),
    )
    while not stop.is_set():
        batches = consumer.poll(timeout_ms=200)
        if consumer.assignment():
            ready.set()
        for messages in batches.values():
            for message in messages:
                if message.value.get("run_id") == RUN_ID:
                    commands.put(message.value)
    consumer.close()


def switch_plan(tls_id, plan):
    """Change the plan but stay in the same phase, so yellow is never skipped."""
    phase = traci.trafficlight.getPhase(tls_id)
    spent = traci.trafficlight.getSpentDuration(tls_id)
    logics = traci.trafficlight.getAllProgramLogics(tls_id)
    new_logic = next(logic for logic in logics if logic.programID == plan)
    traci.trafficlight.setProgram(tls_id, plan)
    traci.trafficlight.setPhase(tls_id, phase)
    traci.trafficlight.setPhaseDuration(tls_id, max(1, new_logic.phases[phase].duration - spent))


def apply_command(cmd, intersections, active_plans, sim_time):
    name, plan = cmd["intersection_id"], cmd["target_plan"]
    try:
        switch_plan(intersections[name]["osm_tls_id"], plan)
        active_plans[name] = plan
        success = True
    except (KeyError, StopIteration, traci.TraCIException) as error:
        print(f"[bridge] cannot apply {plan} on {name}: {error}")
        success = False
    applied = now_ms()
    return {
        **RUN_INFO,
        "command_id": cmd["command_id"],
        "intersection_id": name,
        "sim_time_sec": sim_time,
        "applied_plan": active_plans.get(name, ""),
        "success": success,
        "source_emitted_ts_ms": cmd["source_emitted_ts_ms"],
        "decision_ts_ms": cmd["decision_ts_ms"],
        "applied_ts_ms": applied,
        "end_to_end_latency_ms": max(0, applied - cmd["source_emitted_ts_ms"]),
    }


# ---------- data from SUMO ----------

def read_intersection(meta, road_space):
    edge = traci.edge
    main_queue = sum(edge.getLastStepHaltingNumber(e) for e in meta["main_edges"])
    side_queue = sum(edge.getLastStepHaltingNumber(e) for e in meta["side_edges"])
    edges = meta["main_edges"] + meta["side_edges"]
    cars = [c for e in edges for c in edge.getLastStepVehicleIDs(e)]
    speeds = [traci.vehicle.getSpeed(c) for c in cars]
    car_space = sum(traci.vehicle.getLength(c) for c in cars)
    count = len(cars)
    return {
        "queue_length": main_queue + side_queue,
        "main_queue_length": main_queue,
        "side_queue_length": side_queue,
        "avg_waiting_time_sec": round(sum(edge.getWaitingTime(e) for e in edges) / max(1, count), 3),
        "avg_speed_mps": round(sum(speeds) / count, 3) if count else FREE_SPEED,
        "occupancy_pct": round(100 * car_space / road_space, 3),
        "vehicle_count": count,
        "co2_mg_per_s": round(sum(edge.getCO2Emission(e) for e in edges), 3),
    }


def lane_metres(meta):
    edges = meta["main_edges"] + meta["side_edges"]
    return sum(
        traci.lane.getLength(f"{e}_{i}") for e in edges for i in range(traci.edge.getLaneNumber(e))
    )


def read_tripinfo(path):
    """Averages over every car that entered the road, finished or not."""
    trips = [t for t in ET.parse(path).getroot().findall("tripinfo") if t.get("id") != "incident"]
    finished = sum(float(t.get("arrival")) >= 0 for t in trips)

    def total(name):
        return sum(float(t.get(name)) for t in trips)

    n = max(1, len(trips))
    co2_mg = sum(float(t.find("emissions").get("CO2_abs")) for t in trips)
    return {
        "total_vehicles": finished,
        "throughput_veh_per_hour": round(finished * 3600 / DURATION, 2),
        "avg_waiting_time_sec": round(total("waitingTime") / n, 3),
        "avg_travel_time_sec": round(total("duration") / n, 3),
        "avg_speed_mps": round(total("routeLength") / max(1, total("duration")), 3),
        "avg_stops_per_veh": round(total("waitingCount") / n, 3),
        "total_co2_kg": round(co2_mg / 1_000_000, 3),
    }


# ---------- main loop ----------

def start_sumo(tripinfo):
    config = ROOT / "sumo/scenarios" / SCENARIO.lower() / f"sim_seed{SEED}.sumocfg"
    traci.start([
        "sumo", "-c", str(config), "--seed", str(SEED),
        "--tripinfo-output", str(tripinfo), "--tripinfo-output.write-unfinished",
        "--device.emissions.probability", "1", "--no-step-log", "--no-warnings",
    ])


def main():
    config = yaml.safe_load((ROOT / "config/intersections.yaml").read_text(encoding="utf-8"))
    intersections = config["intersections"]
    producer = KafkaProducer(
        bootstrap_servers=KAFKA,
        key_serializer=str.encode,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )

    commands, ready, stop = queue.Queue(), threading.Event(), threading.Event()
    if MODE == "adaptive":
        threading.Thread(target=listen_commands, args=(commands, ready, stop), daemon=True).start()
        if not ready.wait(timeout=60):
            raise RuntimeError("Kafka did not give the command topic to the bridge")

    tripinfo = ROOT / "sumo/outputs" / f"tripinfo_{RUN_ID}.xml"
    tripinfo.parent.mkdir(parents=True, exist_ok=True)
    start_sumo(tripinfo)
    print(f"[bridge] started {RUN_ID}")

    active_plans, space = {}, {}
    for name, meta in intersections.items():
        traci.trafficlight.setProgram(meta["osm_tls_id"], START_PLAN)
        active_plans[name] = START_PLAN
        space[name] = lane_metres(meta)

    start_epoch = int(time.time()) // 10 * 10  # Spark windows start at 0, 10, 20...
    queues, latencies, switches = [], [], 0

    for step in range(1, DURATION + EXTRA_STEPS + 1):
        traci.simulationStep()
        sim_time = traci.simulation.getTime()

        while not commands.empty():
            ack = apply_command(commands.get(), intersections, active_plans, sim_time)
            producer.send(TOPIC_ACKS, key=ack["intersection_id"], value=ack)
            if ack["success"]:
                switches += 1
                latencies.append(ack["end_to_end_latency_ms"])

        for name, meta in intersections.items():
            metrics = read_intersection(meta, space[name])
            if step <= DURATION:
                queues.append(metrics["queue_length"])
            producer.send(TOPIC_RAW, key=name, value={
                **RUN_INFO,
                "run_start_epoch": start_epoch,
                "sim_time_sec": sim_time,
                "emitted_ts_ms": now_ms(),
                "intersection_id": name,
                "active_plan": active_plans[name],
                **metrics,
            })
        producer.flush()
        if step % 60 == 0:
            print(f"[bridge] t={step}s plans={active_plans}")
        time.sleep(STEP_DELAY)

    traci.close()
    stop.set()
    summary = {
        **RUN_INFO,
        "sim_duration_sec": float(DURATION),
        **read_tripinfo(tripinfo),
        "avg_queue_length": round(sum(queues) / len(queues), 3),
        "total_plan_switches": switches,
        "avg_e2e_latency_ms": round(sum(latencies) / max(1, len(latencies)), 2),
    }
    producer.send(TOPIC_SUMMARY, key=RUN_ID, value=summary)
    producer.flush()
    producer.close()
    print(f"[bridge] finished\n{json.dumps(summary, indent=2)}")


if __name__ == "__main__":
    main()
