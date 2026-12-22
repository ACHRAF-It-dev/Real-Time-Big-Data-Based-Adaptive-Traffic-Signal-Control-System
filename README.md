# Real-Time Big Data-Based Adaptive Traffic Signal Control System

*(Gerçek Zamanlı Büyük Veri Tabanlı Adaptif Trafik Sinyal Kontrol Sistemi)*

## Overview

A modular, service-based, real-time streaming traffic signal control prototype built on a real urban road network (≥ 3 interconnected signalized intersections). The system compares **fixed-time control** against **threshold-based adaptive signal control** (without machine learning or reinforcement learning) across normal and congestion/disruption scenarios.

## Planned Architecture

```text
OpenStreetMap -> SUMO (TraCI) -> Apache Kafka -> Spark Structured Streaming -> ClickHouse -> Grafana
                                                         |
                                                         v
                                          Threshold Decision Service
                                          (hysteresis + min cooldown)
                                                         |
                                                         +--> TraCI signal plan update
```

## Planned Tech Stack

- **Simulation & Geometry:** SUMO, OpenStreetMap, Python + TraCI
- **Stream Ingestion & Processing:** Apache Kafka, Spark Structured Streaming
- **Storage & Visualization:** ClickHouse, Grafana
- **Orchestration & Versioning:** Docker Compose, Git

## Status

- Repository initialized.
- Setup, configuration, and single-command `docker compose up` instructions will be added as services are implemented.
