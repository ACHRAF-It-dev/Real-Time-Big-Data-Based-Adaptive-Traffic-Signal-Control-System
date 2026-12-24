"""Runs every experiment: scenarios x seeds x (fixed, adaptive), one after another.

A finished run is stored in ClickHouse, so after a stop just start the script again:
it skips what is already done. Use --list to see the progress.
"""
import argparse
import os
import subprocess
import sys
import time
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]
MODES = ("fixed", "adaptive")
SPARK, CLICKHOUSE = "traffic-spark-streaming", "traffic-clickhouse"


def load_env():
    """Read .env, the same settings the containers use."""
    env = {}
    for line in (ROOT / ".env").read_text(encoding="utf-8").splitlines():
        if "=" in line and not line.lstrip().startswith("#"):
            key, value = line.split("=", 1)
            env[key.strip()] = value.strip()
    return env


def clickhouse(env, query):
    result = subprocess.run(
        ["docker", "exec", CLICKHOUSE, "clickhouse-client",
         "--user", env["CLICKHOUSE_USER"], "--password", env["CLICKHOUSE_PASSWORD"],
         "--database", env["CLICKHOUSE_DB"], "--query", query],
        capture_output=True, text=True, encoding="utf-8", errors="replace")
    if result.returncode != 0:
        raise RuntimeError(f"ClickHouse: {result.stderr.strip()}")
    return result.stdout


def finished_runs(env, duration):
    rows = clickhouse(env, "SELECT DISTINCT scenario_id, control_mode, seed FROM experiment_summaries "
                           f"WHERE sim_duration_sec = {duration}")
    return {tuple(row.split("\t")) for row in rows.splitlines()}


def reset_spark(timeout=180):
    """A new container forgets the event time of the previous run."""
    subprocess.run(["docker", "compose", "up", "-d", "--force-recreate", "--no-deps", "spark-streaming"],
                   cwd=ROOT, check=True, capture_output=True)
    deadline = time.time() + timeout
    while time.time() < deadline:
        # this file appears when Spark has fixed its start position in Kafka
        check = subprocess.run(["docker", "exec", SPARK, "test", "-e", "/tmp/spark-checkpoint/sources/0/0"],
                               capture_output=True)
        if check.returncode == 0:
            time.sleep(5)
            return
        time.sleep(2)
    raise RuntimeError("Spark did not start, look at: docker compose logs spark-streaming")


def wait_for_summary(env, run_id, timeout=30):
    deadline = time.time() + timeout
    while time.time() < deadline:
        row = clickhouse(env, "SELECT avg_waiting_time_sec, total_plan_switches FROM experiment_summaries "
                              f"WHERE run_id = '{run_id}'").strip()
        if row:
            return row.split("\t")
        time.sleep(1)
    raise RuntimeError("the result did not reach ClickHouse")


def wait_for_windows(env, run_id, duration, timeout=20):
    """Let Spark write its last windows before the next reset. Returns 'saved/expected'."""
    junctions = yaml.safe_load((ROOT / "config/intersections.yaml").read_text(encoding="utf-8"))["intersections"]
    expected = duration // int(env["SPARK_WINDOW_SEC"]) * len(junctions)
    deadline = time.time() + timeout
    while True:
        saved = int(clickhouse(env, f"SELECT count() FROM window_metrics WHERE run_id = '{run_id}'"))
        if saved >= expected or time.time() > deadline:
            return f"{saved}/{expected}"
        time.sleep(1)


def run_one(env, scenario, seed, mode, args, log):
    reset_spark()
    run_id = f"{scenario}_{mode}_seed{seed}_{int(time.time())}"
    settings = {
        **os.environ,
        "KAFKA_INTERNAL_BOOTSTRAP": env["KAFKA_EXTERNAL_BOOTSTRAP"],
        "SCENARIO_ID": scenario, "SEED": str(seed), "CONTROL_MODE": mode, "RUN_ID": run_id,
        "SIM_DURATION_SEC": str(args.duration), "STEP_DELAY_SEC": str(args.step_delay),
    }
    subprocess.run([sys.executable, "-u", str(ROOT / "services/sumo-bridge/bridge.py")],
                   cwd=ROOT, env=settings, stdout=log, stderr=log, check=True,
                   timeout=300 + args.duration * (args.step_delay + 1))
    wait, switches = wait_for_summary(env, run_id)
    if mode == "adaptive" and switches == "0":
        clickhouse(env, f"ALTER TABLE experiment_summaries DELETE WHERE run_id = '{run_id}' "
                        "SETTINGS mutations_sync = 1")
        raise RuntimeError("no plan changes in an adaptive run, the result was removed")
    return wait, switches, wait_for_windows(env, run_id, args.duration)


def main():
    env = load_env()
    scenarios = yaml.safe_load((ROOT / "config/scenarios.yaml").read_text(encoding="utf-8"))
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--duration", type=int, default=int(env["SIM_DURATION_SEC"]))
    parser.add_argument("--step-delay", type=float, default=float(env["STEP_DELAY_SEC"]))
    parser.add_argument("--list", action="store_true", help="only show the progress")
    args = parser.parse_args()

    plan = [(s, seed, mode) for s in scenarios["scenarios"] for seed in scenarios["seeds"] for mode in MODES]
    done = finished_runs(env, args.duration)
    print(f"[runner] {len(plan)} experiments, already finished: {len(done)}")
    if args.list:
        for s, seed, mode in plan:
            print(f"  {'done' if (s, mode, str(seed)) in done else '-':<5} {s} seed={seed} {mode}")
        return

    # the runner starts its own copies, two decision services would share the messages
    subprocess.run(["docker", "compose", "stop", "decision-service", "sumo-bridge"],
                   cwd=ROOT, check=True, capture_output=True)

    logs = ROOT / "sumo/outputs"
    logs.mkdir(parents=True, exist_ok=True)
    failed = 0
    with open(logs / "runner.log", "a", encoding="utf-8") as log:
        decision = subprocess.Popen(
            [sys.executable, "-u", str(ROOT / "services/decision-service/decision_engine.py")],
            cwd=ROOT, env={**os.environ, "KAFKA_INTERNAL_BOOTSTRAP": env["KAFKA_EXTERNAL_BOOTSTRAP"]},
            stdout=log, stderr=log)
        try:
            for number, (scenario, seed, mode) in enumerate(plan, 1):
                name = f"[{number}/{len(plan)}] {scenario} seed={seed} {mode}"
                if (scenario, mode, str(seed)) in done:
                    print(f"{name}: already done")
                    continue
                if decision.poll() is not None:
                    raise SystemExit("decision_engine.py stopped, look at sumo/outputs/runner.log")
                print(f"{name}: running...", flush=True)
                started = time.time()
                try:
                    wait, switches, windows = run_one(env, scenario, seed, mode, args, log)
                    print(f"{name}: wait={float(wait):.1f}s switches={switches} windows={windows} "
                          f"({(time.time() - started) / 60:.1f} min)", flush=True)
                except (RuntimeError, subprocess.SubprocessError) as error:
                    failed += 1
                    print(f"{name}: FAILED: {error}", flush=True)
        finally:
            decision.terminate()
    print("[runner] all experiments are finished" if not failed
          else f"[runner] {failed} failed, start the script again to repeat only them")


if __name__ == "__main__":
    main()
