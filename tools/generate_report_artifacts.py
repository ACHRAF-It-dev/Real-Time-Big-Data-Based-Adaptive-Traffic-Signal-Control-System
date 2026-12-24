"""
Queries ClickHouse `experiment_summaries`, `control_acks`, and `system_throughput`
to export publication-ready CSV/Markdown tables (3-seed mean ± std + % improvement)
and high-DPI Matplotlib PNG charts for the Academic Report.
"""
import os
from pathlib import Path

import clickhouse_connect
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

CH_HOST = os.getenv("CLICKHOUSE_HOST", "localhost")
CH_PORT = int(os.getenv("CLICKHOUSE_HTTP_PORT", "8123"))
CH_DB = os.getenv("CLICKHOUSE_DB", "traffic_db")
CH_USER = os.getenv("CLICKHOUSE_USER", "traffic_user")
CH_PASS = os.getenv("CLICKHOUSE_PASSWORD", "traffic_pass")

OUT_DIR = Path("report_outputs")
OUT_DIR.mkdir(exist_ok=True)

METRICS = [
    ("avg_waiting_time_sec", "Avg Waiting Time (s)", True),
    ("avg_queue_length", "Avg Queue Length (veh)", True),
    ("avg_travel_time_sec", "Avg Travel Time (s)", True),
    ("throughput_veh_per_hour", "Throughput (veh/h)", False),
    ("avg_speed_mps", "Avg Speed (m/s)", False),
    ("avg_stops_per_veh", "Avg Stops / Vehicle", True),
    ("total_co2_kg", "Total CO2 (kg)", True),
]


def main():
    ch = clickhouse_connect.get_client(
        host=CH_HOST, port=CH_PORT, username=CH_USER, password=CH_PASS, database=CH_DB
    )

    df = ch.query_df("SELECT * FROM traffic_db.experiment_summaries ORDER BY scenario_id, control_mode, seed")
    if df.empty:
        print("No rows found in traffic_db.experiment_summaries!")
        return

    # Deduplicate to latest run per (scenario_id, control_mode, seed)
    df = df.sort_values("recorded_at").drop_duplicates(subset=["scenario_id", "control_mode", "seed"], keep="last")

    rows = []
    for sc, sc_df in df.groupby("scenario_id"):
        fix = sc_df[sc_df["control_mode"] == "fixed"]
        adp = sc_df[sc_df["control_mode"] == "adaptive"]
        if fix.empty or adp.empty:
            continue
        for col, label, lower_is_better in METRICS:
            f_mean, f_std = fix[col].mean(), fix[col].std(ddof=0)
            a_mean, a_std = adp[col].mean(), adp[col].std(ddof=0)
            pct_change = ((a_mean - f_mean) / f_mean * 100.0) if f_mean != 0 else 0.0
            improvement = -pct_change if lower_is_better else pct_change
            rows.append({
                "Scenario": sc,
                "Metric": label,
                "Fixed_Mean": round(f_mean, 2),
                "Fixed_Std": round(f_std, 2),
                "Adaptive_Mean": round(a_mean, 2),
                "Adaptive_Std": round(a_std, 2),
                "Improvement_Pct": round(improvement, 2),
            })

    summary_df = pd.DataFrame(rows)
    if summary_df.empty:
        print("Need at least one scenario with both 'fixed' and 'adaptive' runs to compute comparisons.")
        return
    summary_df.to_csv(OUT_DIR / "summary_table.csv", index=False)

    md_lines = [
        "# Experimental Comparison: Fixed-Time vs. Threshold Adaptive Control",
        "",
        "| Scenario | Metric | Fixed (Mean ± Std) | Adaptive (Mean ± Std) | Improvement (%) |",
        "|---|---|---:|---:|---:|",
    ]
    for r in rows:
        sign = "+" if r["Improvement_Pct"] >= 0 else ""
        md_lines.append(
            f"| {r['Scenario']} | {r['Metric']} | {r['Fixed_Mean']} ± {r['Fixed_Std']} | "
            f"{r['Adaptive_Mean']} ± {r['Adaptive_Std']} | **{sign}{r['Improvement_Pct']}%** |"
        )
    (OUT_DIR / "summary_table.md").write_text("\n".join(md_lines), encoding="utf-8")

    # System metrics report (E2E latency & Spark batch processing rate)
    acks_df = ch.query_df("SELECT end_to_end_latency_ms FROM traffic_db.control_acks WHERE success = 1")
    tput_df = ch.query_df("SELECT records_processed, batch_duration_ms, records_per_sec FROM traffic_db.system_throughput")

    sys_lines = ["# System Performance Metrics", ""]
    if not acks_df.empty:
        lat = acks_df["end_to_end_latency_ms"]
        sys_lines += [
            f"- **Total Control Switches Applied:** {len(lat)}",
            f"- **End-to-End Latency Mean:** {lat.mean():.1f} ms",
            f"- **End-to-End Latency p50 (Median):** {lat.quantile(0.50):.1f} ms",
            f"- **End-to-End Latency p95:** {lat.quantile(0.95):.1f} ms",
            f"- **End-to-End Latency Max:** {lat.max():.1f} ms",
        ]
    if not tput_df.empty:
        sys_lines += [
            f"- **Spark Micro-Batches Recorded:** {len(tput_df)}",
            f"- **Total Raw Records Processed:** {int(tput_df['records_processed'].sum())}",
            f"- **Avg Batch Processing Rate:** {tput_df['records_per_sec'].mean():.1f} records/sec",
            f"- **Avg Micro-Batch Duration:** {tput_df['batch_duration_ms'].mean():.1f} ms",
        ]
    (OUT_DIR / "system_metrics.md").write_text("\n".join(sys_lines), encoding="utf-8")

    # Comparison charts
    scenarios = sorted(summary_df["Scenario"].unique())
    x = np.arange(len(scenarios))
    width = 0.35

    for col, title, fname in [
        ("Avg Waiting Time (s)", "Average Waiting Time: Fixed vs. Adaptive", "waiting_time_comparison.png"),
        ("Avg Queue Length (veh)", "Average Queue Length: Fixed vs. Adaptive", "queue_length_comparison.png"),
        ("Throughput (veh/h)", "Network Throughput: Fixed vs. Adaptive", "throughput_comparison.png"),
        ("Total CO2 (kg)", "Total CO2 Emissions: Fixed vs. Adaptive", "co2_comparison.png"),
    ]:
        sub = summary_df[summary_df["Metric"] == col].set_index("Scenario").reindex(scenarios)
        fig, ax = plt.subplots(figsize=(8, 4.8), dpi=180)
        ax.bar(x - width / 2, sub["Fixed_Mean"], width, yerr=sub["Fixed_Std"], capsize=4, label="Fixed-Time", color="#64748b")
        ax.bar(x + width / 2, sub["Adaptive_Mean"], width, yerr=sub["Adaptive_Std"], capsize=4, label="Adaptive (Threshold)", color="#2563eb")
        ax.set_title(title, fontsize=12, fontweight="bold")
        ax.set_xticks(x)
        ax.set_xticklabels(scenarios)
        ax.set_ylabel(col)
        ax.grid(axis="y", linestyle="--", alpha=0.4)
        ax.legend()
        fig.tight_layout()
        fig.savefig(OUT_DIR / fname)
        plt.close(fig)

    if not acks_df.empty:
        fig, ax = plt.subplots(figsize=(7.5, 4.5), dpi=180)
        ax.hist(acks_df["end_to_end_latency_ms"], bins=20, color="#0ea5e9", edgecolor="white")
        ax.axvline(acks_df["end_to_end_latency_ms"].quantile(0.95), color="#ef4444", linestyle="--", label="p95")
        ax.set_title("End-to-End Control Latency Distribution (ms)", fontsize=12, fontweight="bold")
        ax.set_xlabel("Latency (ms)")
        ax.set_ylabel("Count")
        ax.legend()
        fig.tight_layout()
        fig.savefig(OUT_DIR / "e2e_latency_distribution.png")
        plt.close(fig)

    print(f"Exported tables and charts to {OUT_DIR.resolve()}")


if __name__ == "__main__":
    main()
