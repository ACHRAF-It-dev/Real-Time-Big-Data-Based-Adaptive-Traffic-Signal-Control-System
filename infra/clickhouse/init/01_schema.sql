CREATE DATABASE IF NOT EXISTS traffic_db;

CREATE TABLE IF NOT EXISTS traffic_db.window_metrics (
    recorded_at           DateTime64(3, 'UTC') DEFAULT now64(3),
    run_id                String,
    scenario_id           LowCardinality(String),
    control_mode          LowCardinality(String),
    seed                  UInt32,
    intersection_id       LowCardinality(String),
    window_start_sim_sec  Float64,
    window_end_sim_sec    Float64,
    active_plan           LowCardinality(String),
    avg_queue_length      Float64,
    max_queue_length      UInt32,
    avg_main_queue        Float64,
    avg_side_queue        Float64,
    avg_waiting_time_sec  Float64,
    avg_speed_mps         Float64,
    avg_occupancy_pct     Float64,
    avg_vehicle_count     Float64,
    avg_co2_mg_per_s      Float64,
    record_count          UInt32,
    max_emitted_ts_ms     Int64,
    spark_processed_ts_ms Int64,
    spark_latency_ms      Int64
) ENGINE = MergeTree()
ORDER BY (run_id, intersection_id, window_end_sim_sec, recorded_at);

CREATE TABLE IF NOT EXISTS traffic_db.control_decisions (
    recorded_at          DateTime64(3, 'UTC') DEFAULT now64(3),
    command_id           String,
    run_id               String,
    scenario_id          LowCardinality(String),
    control_mode         LowCardinality(String),
    seed                 UInt32,
    intersection_id      LowCardinality(String),
    sim_time_sec         Float64,
    prev_plan            LowCardinality(String),
    target_plan          LowCardinality(String),
    congestion_level     LowCardinality(String),
    consecutive_windows  UInt16,
    reason               String,
    source_emitted_ts_ms Int64,
    decision_ts_ms       Int64
) ENGINE = MergeTree()
ORDER BY (run_id, intersection_id, sim_time_sec, recorded_at);

CREATE TABLE IF NOT EXISTS traffic_db.control_acks (
    recorded_at           DateTime64(3, 'UTC') DEFAULT now64(3),
    command_id            String,
    run_id                String,
    scenario_id           LowCardinality(String),
    control_mode          LowCardinality(String),
    seed                  UInt32,
    intersection_id       LowCardinality(String),
    sim_time_sec          Float64,
    applied_plan          LowCardinality(String),
    success               UInt8,
    source_emitted_ts_ms  Int64,
    decision_ts_ms        Int64,
    applied_ts_ms         Int64,
    end_to_end_latency_ms Int64
) ENGINE = MergeTree()
ORDER BY (run_id, intersection_id, sim_time_sec, recorded_at);

CREATE TABLE IF NOT EXISTS traffic_db.system_throughput (
    recorded_at       DateTime64(3, 'UTC') DEFAULT now64(3),
    batch_id          UInt64,
    records_processed UInt64,
    batch_duration_ms Float64,
    records_per_sec   Float64,
    stream_active     UInt8 DEFAULT 1
) ENGINE = MergeTree()
ORDER BY (recorded_at, batch_id);

CREATE TABLE IF NOT EXISTS traffic_db.experiment_summaries (
    recorded_at             DateTime64(3, 'UTC') DEFAULT now64(3),
    run_id                  String,
    scenario_id             LowCardinality(String),
    control_mode            LowCardinality(String),
    seed                    UInt32,
    sim_duration_sec        Float64,
    total_vehicles          UInt32,
    throughput_veh_per_hour Float64,
    avg_waiting_time_sec    Float64,
    avg_queue_length        Float64,
    avg_travel_time_sec     Float64,
    avg_speed_mps           Float64,
    avg_stops_per_veh       Float64,
    total_co2_kg            Float64,
    total_plan_switches     UInt32,
    avg_e2e_latency_ms      Float64
) ENGINE = MergeTree()
ORDER BY (scenario_id, control_mode, seed, recorded_at);
