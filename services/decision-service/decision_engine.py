"""Threshold rules: reads 10-second metrics, sends signal plan commands."""
import json
import os
import time
from collections import deque
from dataclasses import dataclass, field
from pathlib import Path

import yaml
from kafka import KafkaConsumer, KafkaProducer

ROOT = Path(os.getenv("PROJECT_ROOT") or Path(__file__).resolve().parents[2])
KAFKA = os.getenv("KAFKA_INTERNAL_BOOTSTRAP", "localhost:9092")
TOPIC_METRICS = os.getenv("TOPIC_METRICS", "traffic.metrics.windowed")
TOPIC_COMMANDS = os.getenv("TOPIC_COMMANDS", "traffic.control.commands")

RANK = {"LOW": 0, "MEDIUM": 1, "HIGH": 2}
AVERAGED = ("avg_queue_length", "avg_main_queue", "avg_side_queue", "avg_occupancy_pct")


@dataclass
class State:
    """What we remember about one intersection."""
    plan: str
    level: str = "LOW"
    candidate: str = "LOW"
    count: int = 0
    last_switch: float = -1_000_000.0
    last_window: float = -1.0
    queue: float = 0.0
    history: deque = field(default_factory=deque)


class Controller:
    def __init__(self, rules, intersections):
        self.rules = rules
        self.intersections = intersections
        self.run_id = None
        self.states = {}

    def handle(self, m):
        """One window in -> one command out, or None if nothing changes."""
        if m["control_mode"] != "adaptive" or m["intersection_id"] not in self.intersections:
            return None
        if m["run_id"] != self.run_id:  # new experiment: forget the old one
            self.run_id = m["run_id"]
            self.states = {}

        name, now = m["intersection_id"], m["window_end_sim_sec"]
        state = self.states.setdefault(name, State(plan=m["active_plan"]))
        if now <= state.last_window:  # repeated or late message
            return None
        state.last_window = now
        m = self.smooth(state, m)
        state.queue = m["avg_queue_length"]

        self.update_level(state, m)
        plan, reason = self.choose_plan(name, state, m)
        if plan == state.plan:
            return None
        if now - state.last_switch < self.rules["min_control_interval_sec"]:
            return None

        command = self.make_command(m, state, plan, reason)
        state.plan = plan
        state.last_switch = now
        return command

    def smooth(self, state, m):
        """Average the last windows (about one signal cycle): a red light is not a jam."""
        state.history.append(m)
        if len(state.history) > self.rules["average_windows"]:
            state.history.popleft()
        n = len(state.history)
        return {**m, **{key: sum(w[key] for w in state.history) / n for key in AVERAGED}}

    def measure_level(self, current, m):
        """Hysteresis: a level we are already in uses the lower 'exit' limits."""
        for level in ("HIGH", "MEDIUM"):
            inside = RANK[current] >= RANK[level]
            limits = self.rules["levels"][level]["exit" if inside else "enter"]
            if any(m[key] >= limit for key, limit in limits.items()):
                return level
        return "LOW"

    def update_level(self, state, m):
        """Accept a new level only after several windows in a row."""
        measured = self.measure_level(state.level, m)
        state.count = state.count + 1 if measured == state.candidate else 1
        state.candidate = measured
        going_up = RANK[measured] > RANK[state.level]
        needed = self.rules["windows_to_go_up" if going_up else "windows_to_go_down"]
        if state.count >= needed:
            state.level = measured

    def choose_plan(self, name, state, m):
        plans, gating = self.rules["plans"], self.rules["gating"]
        main, side = m["avg_main_queue"], m["avg_side_queue"]
        queues = f"main={main:.1f}, side={side:.1f}"

        neighbour = self.states.get(self.intersections[name]["downstream_neighbor"])
        if gating["enabled"] and neighbour and neighbour.queue >= gating["downstream_queue"]:
            return gating["plan"], f"next junction is full, queue={neighbour.queue:.1f}"

        ratio = self.rules["dominance_ratio"]
        if state.level == "HIGH":
            if main >= side * ratio:
                return plans["high_main"], f"HIGH, main road dominant ({queues})"
            if side >= main * ratio:
                return plans["high_side"], f"HIGH, side road dominant ({queues})"
            return plans["balanced"], f"HIGH on both roads ({queues})"
        if state.level == "MEDIUM":
            if main >= side:
                return plans["medium_main"], f"MEDIUM, main road longer ({queues})"
            return plans["balanced"], f"MEDIUM, side road longer ({queues})"
        return plans["low"], f"LOW ({queues})"

    @staticmethod
    def make_command(m, state, plan, reason):
        now_ms = int(time.time() * 1000)
        name = m["intersection_id"]
        return {
            "command_id": f"cmd-{name}-{int(m['window_end_sim_sec'])}-{now_ms}",
            "run_id": m["run_id"],
            "scenario_id": m["scenario_id"],
            "control_mode": m["control_mode"],
            "seed": m["seed"],
            "intersection_id": name,
            "sim_time_sec": m["window_end_sim_sec"],
            "prev_plan": state.plan,
            "target_plan": plan,
            "congestion_level": state.level,
            "consecutive_windows": state.count,
            "reason": reason,
            "source_emitted_ts_ms": m["max_emitted_ts_ms"],
            "decision_ts_ms": now_ms,
        }


def load_yaml(name):
    return yaml.safe_load((ROOT / "config" / name).read_text(encoding="utf-8"))


def main():
    controller = Controller(load_yaml("thresholds.yaml"),
                            load_yaml("intersections.yaml")["intersections"])
    consumer = KafkaConsumer(
        TOPIC_METRICS,
        bootstrap_servers=KAFKA,
        group_id="decision-group",
        auto_offset_reset="latest",
        value_deserializer=lambda b: json.loads(b.decode("utf-8")),
    )
    producer = KafkaProducer(
        bootstrap_servers=KAFKA,
        key_serializer=str.encode,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )
    print(f"[decision] listening to {TOPIC_METRICS}")

    for message in consumer:
        command = controller.handle(message.value)
        if command:
            producer.send(TOPIC_COMMANDS, key=command["intersection_id"], value=command)
            producer.flush()
            print(f"[decision] t={command['sim_time_sec']:.0f}s {command['intersection_id']}: "
                  f"{command['prev_plan']} -> {command['target_plan']} | {command['reason']}")


if __name__ == "__main__":
    main()
