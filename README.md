# Real-Time Big Data-Based Adaptive Traffic Signal Control System

*(Gerçek Zamanlı Büyük Veri Tabanlı Adaptif Trafik Sinyal Kontrol Sistemi)*

A modular, service-based, closed-loop traffic signal control prototype operating on a real urban corridor extracted from OpenStreetMap (İzmit, Kocaeli — 3 interconnected signalized intersections). The system streams live microscopic traffic telemetry through **Apache Kafka (KRaft)** and **Apache Spark Structured Streaming**, applies **threshold-based adaptive signal control** (strictly **without** machine learning or reinforcement learning) in a decoupled decision service, persists metrics in **ClickHouse**, and visualizes real-time state, switches, latency, and experiment benchmarks in **Grafana**—all orchestrated via **Docker Compose**.

---

## 1. Architecture & Data Flow

```text
OpenStreetMap (.osm)
        │  netconvert
        ▼
   SUMO (sumo-bridge) ─────── 1s telemetry ───────► Kafka: traffic.raw
        ▲                                                   │
        │ TraCI setProgram                                  ▼
        │                                    Spark Structured Streaming
        │                                    (10s window, 1s watermark)
        │                                      │                  │
        │                                      ▼                  ▼
        │                        ClickHouse (window_metrics   Kafka: traffic.metrics.windowed
        │                         & system_throughput)            │
        │                                                         ▼
        │                                              Decision Service (YAML rules)
        │                                              (8-window avg, hysteresis, cooldown, gating)
        │                                                         │
        │                                                         ▼
        │◄────────────────────────────── Kafka: traffic.control.commands ──► clickhouse-sink ──► ClickHouse
        │                                                                                          │
        └──► Kafka: traffic.control.acks (E2E latency) & traffic.experiment.summary ──► clickhouse-sink
                                                                                                   │
                                                                                                   ▼
                                                                                          Grafana Dashboard
                                                                                          (localhost:3000)
```

### Services (`docker-compose.yml`)

| Service | Container | Role | Port(s) / Limit |
|---|---|---|---|
| `kafka` | `traffic-kafka` | Apache Kafka `3.8.1` in KRaft mode (no ZooKeeper), dual listeners (`kafka:29092` internal, `localhost:9092` host) | `9092` / `1024m` |
| `kafka-init` | `traffic-kafka-init` | One-shot init script creating all 5 topics (3 partitions, RF=1) | — |
| `clickhouse` | `traffic-clickhouse` | ClickHouse `24.8` OLAP/time-series store (`traffic_db`, 5 `MergeTree` tables) | `8123` (HTTP), `9000` (Native) / `1536m` |
| `spark-streaming` | `traffic-spark-streaming` | PySpark `3.5.5` (`local[2]`, `shuffle.partitions=4`) windowed aggregation only — **no control logic** | `2048m` |
| `clickhouse-sink` | `traffic-clickhouse-sink` | Persists decisions, acks (with E2E latency), and experiment summaries into ClickHouse | `384m` |
| `decision-service` | `traffic-decision-service` | Decoupled threshold engine consuming `traffic.metrics.windowed` and emitting plan commands | `128m` |
| `sumo-bridge` | `traffic-sumo-bridge` | Single TraCI loop running headless SUMO `1.29.0`, emitting telemetry, applying commands, logging `tripinfo` summary | `512m` |
| `grafana` | `traffic-grafana` | Auto-provisioned Grafana `11.3.0` with ClickHouse plugin and 8-panel home dashboard | `3000` / `512m` |

### Kafka Topics (3 Partitions Each)

| Topic | Producer | Consumer(s) | Payload |
|---|---|---|---|
| `traffic.raw` | `sumo-bridge` | `spark-streaming` | Per-second, per-intersection queue, wait time, speed, occupancy, vehicle count, CO₂ |
| `traffic.metrics.windowed` | `spark-streaming` | `decision-service` | 10s tumbling-window aggregates + `spark_latency_ms` |
| `traffic.control.commands` | `decision-service` | `sumo-bridge`, `clickhouse-sink` | Requested plan change, congestion level, streak, and human-readable reason |
| `traffic.control.acks` | `sumo-bridge` | `clickhouse-sink` | Confirmation that TraCI applied the plan + `end_to_end_latency_ms` |
| `traffic.experiment.summary` | `sumo-bridge` | `clickhouse-sink` | End-of-run SUMO `tripinfo` summary metrics |

### ClickHouse Tables (`traffic_db`)

- `window_metrics` — 10s windowed traffic indicators per `(run_id, intersection_id)`
- `control_decisions` — requested signal plan switches and rule explanations
- `control_acks` — applied plan confirmations and end-to-end control latency
- `system_throughput` — Spark micro-batch duration and batch processing rate (`records/sec`)
- `experiment_summaries` — full-run metrics per `(scenario_id, control_mode, seed)`

---

## 2. Road Network, Scenarios & Control Rules

### Real Urban Corridor (İzmit, Kocaeli)

Extracted from OpenStreetMap (excluding D-100) and converted to SUMO using `netconvert` (see `sumo/network/build_network.sh`).

| ID | Location | Main Road | Side Road | Approx. Distance to Next |
|---|---|---|---|---:|
| `K1` | Doğu Kışla | Şehit Rafet Karacan Blv. | Köse Sokak | ~520 m |
| `K2` | Eski Kandıra | Şehit Rafet Karacan Blv. / Demokrasi Blv. | Bağdat Caddesi | ~185 m |
| `K3` | Adnan Menderes | Demokrasi Blv. | Adnan Menderes Blv. | — |

*Map data: © OpenStreetMap contributors (ODbL 1.0).*

### Synthetic Traffic Scenarios (`config/scenarios.yaml`)

Each scenario uses 3 fixed random seeds (`42`, `101`, `2026`) and runs for `900` simulated seconds. Fixed-time and adaptive runs use the **exact same** network, `.rou.xml` route file, duration, and seed.

| Scenario | Description | Active Window | Peak Demand |
|---|---|---|---:|
| `S1_normal` | Balanced baseline traffic | `0–900 s` | 1580 veh/h |
| `S2_surge` | Directional rush-hour surge from `K1` toward `K3` | `180–720 s` | 2066 veh/h |
| `S3_disruption` | Heavy side-street inflow from Bağdat Cd. + single blocked lane | `200–750 s` | 2284 veh/h |

### Threshold Control Logic (`config/thresholds.yaml`, No ML/RL)

Decisions use the rolling average of the last **8 windows (80 s)** per intersection:

| Level | Enter Condition (any one) | Exit Condition (both — hysteresis) |
|---|---|---|
| `MEDIUM` | queue ≥ `5.0` veh OR occupancy ≥ `12%` | queue < `3.5` veh AND occupancy < `9%` |
| `HIGH` | queue ≥ `7.0` veh OR occupancy ≥ `20%` | queue < `5.0` veh AND occupancy < `15%` |

- **Consecutive confirmation:** `2` windows to escalate, `3` windows to de-escalate.
- **Minimum control interval (cooldown):** `45` simulation seconds between switches at the same intersection.
- **Directional dominance:** `1.3×` queue ratio (`main` vs. `side`).

### Predefined Signal Plans (`config/signal_plans.yaml`)

| Plan | Cycle | Main Green Share | When Selected |
|---|---:|---:|---|
| `plan_fixed` | 90 s | 50% | Static baseline; also balanced/side-heavy `MEDIUM` fallback in adaptive mode |
| `plan_low` | 75 s | 52% | `LOW` congestion |
| `plan_medium` | 75 s | 58% | `MEDIUM` congestion (main ≥ side) |
| `plan_high_main` | 95 s | 68% | `HIGH` congestion, main road dominant |
| `plan_high_side` | 90 s | 35% | `HIGH` congestion, side road dominant |
| `plan_gating` | 70 s | 30% | Spillback protection when downstream neighbor queue ≥ `25` veh |

---

## 3. Prerequisites

- **Docker Desktop** (Windows/macOS with WSL 2 backend) or **Docker Engine + Compose v2** (Linux)
- Recommended RAM: **≥ 16 GB** host (Docker stack uses ~2–3 GB idle/running with limits capped)
- **Optional (only for running the 18-experiment batch runner or report chart exporter on host):** Python `3.11+`

---

## 4. Quick Start (Single Command)

### Step 1 — Clone & Create `.env`

**Windows (PowerShell):**
```powershell
git clone https://github.com/ACHRAF-It-dev/Real-Time-Big-Data-Based-Adaptive-Traffic-Signal-Control-System.git
cd Real-Time-Big-Data-Based-Adaptive-Traffic-Signal-Control-System
Copy-Item .env.example .env
```

**Linux / macOS (Bash):**
```bash
git clone https://github.com/ACHRAF-It-dev/Real-Time-Big-Data-Based-Adaptive-Traffic-Signal-Control-System.git
cd Real-Time-Big-Data-Based-Adaptive-Traffic-Signal-Control-System
cp .env.example .env
```

### Step 2 — Build & Launch the Full Stack

```bash
docker compose up -d --build
```

> **Note:** On the first run, Docker downloads base images (`kafka`, `clickhouse`, `spark`, `grafana`, `python`) plus pre-baked Maven Kafka connector JARs, the Grafana ClickHouse plugin, and `eclipse-sumo==1.29.0`. Subsequent starts are cached and take seconds. `sumo-bridge` automatically waits until `spark-streaming` reports `healthy`.

### Step 3 — Monitor Execution & Open Grafana

- Watch live simulation and threshold decisions (~4 minutes per 900 s run at `STEP_DELAY_SEC=0.25`):
  ```bash
  docker compose logs -f sumo-bridge decision-service
  ```
- Open **Grafana** at `http://localhost:3000`
  - **Username:** `admin` | **Password:** `admin` (set via `GRAFANA_USER` / `GRAFANA_PASSWORD` in `.env`)
  - Home dashboard **Real-Time Adaptive Traffic Signal Control** loads automatically with 8 panels: live `K1`/`K2`/`K3` status, active signal plans & telemetry, queue length & wait-time curves, control-change timeline, end-to-end latency, Spark batch processing rate (`records/sec`), and benchmark comparison table.
  - Set the Grafana time range picker to **`Last 15 minutes`** while a run is active.

---

## 5. Configuration & Switching Scenarios

All runtime settings live in `.env` and `config/*.yaml` (zero hardcoded parameters):

| File | Contents |
|---|---|
| `.env` | Brokers, topic names, ClickHouse/Grafana credentials, Spark window/watermark/trigger/shuffle partitions, `SCENARIO_ID`, `CONTROL_MODE`, `SEED`, `SIM_DURATION_SEC`, `STEP_DELAY_SEC` |
| `config/intersections.yaml` | OSM TLS ID ↔ logical ID (`K1`/`K2`/`K3`), main/side edges, downstream neighbor |
| `config/scenarios.yaml` | Synthetic traffic flows, seeds (`42`, `101`, `2026`), surge/disruption parameters |
| `config/signal_plans.yaml` | Cycle lengths, green splits, minimum green duration |
| `config/thresholds.yaml` | Rolling average length, hysteresis enter/exit thresholds, consecutive counts, cooldown, gating threshold |

### Running a Different Scenario / Mode

Edit `.env` (for example `SCENARIO_ID=S3_disruption`, `CONTROL_MODE=fixed`, `SEED=101`), then run:

```bash
docker compose up -d --force-recreate
docker compose logs -f sumo-bridge decision-service
```

> **Important:** `config/` and `sumo/` are copied into the `sumo-bridge` and `decision-service` Docker images at build time. After editing any file under `config/` or `sumo/`, rebuild with:
> ```bash
> docker compose up -d --build --force-recreate
> ```

---

## 6. Verification & Troubleshooting Commands

**Check container status:**
```bash
docker compose ps
```

**List Kafka topics:**
```bash
docker exec traffic-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --list
```

**Verify row counts across all 5 ClickHouse tables:**
```bash
docker exec traffic-clickhouse clickhouse-client --user=traffic_user --password=traffic_pass --query "SELECT 'window_metrics', count() FROM traffic_db.window_metrics UNION ALL SELECT 'control_decisions', count() FROM traffic_db.control_decisions UNION ALL SELECT 'control_acks', count() FROM traffic_db.control_acks UNION ALL SELECT 'system_throughput', count() FROM traffic_db.system_throughput UNION ALL SELECT 'experiment_summaries', count() FROM traffic_db.experiment_summaries"
```

**Clean reset (wipe ClickHouse volume & restart fresh):**
```bash
docker compose down -v
docker compose up -d --build
```

---

## 7. Running All 18 Experiments & Exporting Report Artifacts

There are `3 scenarios × 3 seeds × 2 control modes = 18` runs (~80 minutes total). The runner is **resumable**—if interrupted, re-running skips completed experiments stored in ClickHouse.

```bash
pip install -r services/sumo-bridge/requirements.txt
pip install -r tools/requirements-tools.txt
docker compose up -d --build kafka kafka-init clickhouse grafana clickhouse-sink spark-streaming
python tools/run_experiments.py
```

Check progress without running:
```bash
python tools/run_experiments.py --list
```

Export comparison CSV/Markdown tables and high-DPI PNG charts from ClickHouse to `report_outputs/`:
```bash
python tools/generate_report_artifacts.py
```

*(Standalone Part 1 mock verification without SUMO is also available via `python tools/mock_pipeline_test.py`.)*

---

## 8. Experimental Results Summary (18 Runs, 3-Seed Mean)

Raw per-run output is saved in [`docs/results/experiment_runs.csv`](docs/results/experiment_runs.csv). Detailed methodology, seed-level analysis, and limitations are documented in [`docs/simulation_and_control.md`](docs/simulation_and_control.md).

| Scenario | Wait Time: Fixed (s) | Wait Time: Adaptive (s) | Change | Queue: Fixed (veh) | Queue: Adaptive (veh) | Change |
|---|---:|---:|---:|---:|---:|---:|
| `S1_normal` | 29.99 | 29.88 | −0.4% | 4.32 | 4.31 | −0.2% |
| `S2_surge` | 50.72 | 36.80 | **−27.4%** | 8.60 | 6.24 | **−27.5%** |
| `S3_disruption` | 57.55 | 55.56 | −3.5% | 5.50 | 5.24 | −4.7% |

- **Total adaptive plan switches:** `168` across 9 adaptive runs (`18.7` avg/run).
- **Mean end-to-end control latency:** `4.1 s` (from window's last emission in SUMO to TraCI plan application; p95: `5.2 s`).
- **Stream continuity:** `270 / 270` expected windows (`90 × 3` intersections) recorded per run with zero dropped windows.

---

## 9. Reproducing Network & Scenario Files

```bash
bash sumo/network/build_network.sh
python sumo/network/generate_tls_plans.py
python sumo/scenarios/generate_routes.py
```

---

## 10. Third-Party Tools, Libraries & Data Attribution

| Component | Purpose | License |
|---|---|---|
| OpenStreetMap | Urban road geometry (© OpenStreetMap contributors) | ODbL 1.0 |
| Eclipse SUMO `1.29.0`, TraCI, sumolib | Microscopic traffic simulation & control | EPL-2.0 |
| Apache Kafka `3.8.1` (KRaft) | Event streaming broker | Apache-2.0 |
| Apache Spark `3.5.5` + `spark-sql-kafka-0-10_2.12:3.5.5` | Windowed stream processing | Apache-2.0 |
| ClickHouse `24.8` | Columnar time-series / OLAP storage | Apache-2.0 |
| Grafana `11.3.0` + `grafana-clickhouse-datasource` | Real-time observability dashboard | AGPL-3.0 / Apache-2.0 |
| `kafka-python` `2.3.3` / `kafka-python-ng` | Python Kafka client libraries | Apache-2.0 |
| `clickhouse-connect` | Python ClickHouse HTTP client | Apache-2.0 |
| `PyYAML` | YAML configuration parsing | MIT |
| `pandas`, `matplotlib`, `numpy` | Experiment aggregation & chart generation | BSD-3 / PSF |
| Docker / Docker Compose | Container orchestration & networking | Apache-2.0 |
