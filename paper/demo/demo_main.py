"""
Live Demo & Experimental Evaluation for ACR (Snineh et al., IEEE ICMCS 2018)
============================================================================
Scenario: Smart Highway IoT Traffic Event Stream (Ref [19], Daaif et al. 2017)
Implements the future work explicitly proposed in Section IV of the paper:
  - Generates 5,000 Smart Highway traffic sensor events with ground truth
  - Injects 5 error types (4 frequent >= 5%, 1 rare < 5%)
  - Populates ACR Tables I-IV (SQLite + CSV export)
  - Benchmarks Missing Value strategies (including Section III.E pseudo-code)
  - Benchmarks Real-Time Anomaly Detection strategies (MAD, RunMAD, Boxplot, MA)
  - Simulates 20 streaming micro-batches: Stage 1 (Advisor) -> Stage 2 (Autonomous)
  - Executes Step 2 Batch Data Warehouse deduplication
  - Saves 4 high-resolution charts (300 DPI) in demo/outputs/
"""

from __future__ import annotations

import json
import os
import time
from datetime import datetime, timedelta
from pathlib import Path
from typing import Dict, List, Tuple

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

from acr_engine import (
    ACRRepository,
    BoxplotIQRStrategy,
    CleaningContext,
    CleaningStrategy,
    MADAnomalyStrategy,
    MeanImputationStrategy,
    MovingAverageAnomalyStrategy,
    MultiFormatDateStrategy,
    RandomRangeImputationStrategy,
    RollingMedianImputationStrategy,
    RunMADAnomalyStrategy,
    StrictISODateStrategy,
    TokenDeduplicationStrategy,
)

BASE_DIR = Path(__file__).resolve().parent
DATA_DIR = BASE_DIR / "data"
OUT_DIR = BASE_DIR / "outputs"
DATA_DIR.mkdir(parents=True, exist_ok=True)
OUT_DIR.mkdir(parents=True, exist_ok=True)

# Clean academic styling for all charts
plt.rcParams.update({
    "font.family": "DejaVu Sans",
    "font.size": 10.5,
    "axes.titlesize": 12.2,
    "axes.titleweight": "bold",
    "axes.labelsize": 10.5,
    "axes.edgecolor": "#CBD5E1",
    "axes.linewidth": 0.9,
    "xtick.labelsize": 9.5,
    "ytick.labelsize": 9.5,
    "legend.fontsize": 9.2,
    "figure.facecolor": "white",
    "axes.facecolor": "#F8FAFC",
    "grid.color": "#E2E8F0",
    "grid.linestyle": "--",
    "grid.linewidth": 0.7,
})

PALETTE = {
    "navy": "#1E3A8A",
    "blue": "#2563EB",
    "teal": "#0D9488",
    "amber": "#D97706",
    "red": "#DC2626",
    "purple": "#7C3AED",
    "slate": "#475569",
    "light_gray": "#94A3B8",
}


def generate_smart_highway_data(n_events: int = 5000, seed: int = 2026):
    """
    Generates deterministic Smart Highway IoT traffic stream:
      - Diurnal speed wave (rush hour slowdowns + night free-flow, 45-115 km/h)
      - 5 highway sensors (HWY-S01 .. HWY-S05), 3 lanes
      - Ground truth + corrupted stream with exact error masks for evaluation
    """
    rng = np.random.default_rng(seed)
    start_ts = datetime(2026, 12, 20, 0, 0, 0)
    timestamps = [start_ts + timedelta(seconds=15 * i) for i in range(n_events)]
    t_hours = np.array([(ts - start_ts).total_seconds() / 3600.0 for ts in timestamps])

    base_speed = (
        85.0
        - 22.0 * np.exp(-((t_hours % 24 - 8.0) ** 2) / 4.5)
        - 25.0 * np.exp(-((t_hours % 24 - 17.5) ** 2) / 5.5)
        + 10.0 * np.sin(2 * np.pi * t_hours / 24.0)
    )
    true_speed = np.clip(base_speed + rng.normal(0, 4.2, size=n_events), 25.0, 125.0)
    true_speed = np.round(true_speed, 2)

    sensors = [f"HWY-S0{(i % 5) + 1}" for i in range(n_events)]
    lanes = [(i % 3) + 1 for i in range(n_events)]
    iso_ts = [ts.strftime("%Y-%m-%d %H:%M:%S") for ts in timestamps]

    gt_df = pd.DataFrame({
        "event_id": [f"EVT-{i+1:05d}" for i in range(n_events)],
        "timestamp": iso_ts,
        "sensor_id": sensors,
        "lane_id": lanes,
        "speed_kmh": true_speed,
        "sensor_note": ["OK"] * n_events,
    })

    raw_df = gt_df.copy()

    # ID-ER1: Missing values in speed_kmh (~14%)
    missing_mask = rng.random(n_events) < 0.14
    raw_df.loc[missing_mask, "speed_kmh"] = np.nan

    # ID-ER3: Sensor noise / extreme spikes in speed_kmh (~8%)
    noise_mask = (~missing_mask) & (rng.random(n_events) < 0.093)
    n_noise = int(noise_mask.sum())
    spike_dirs = rng.choice([-1, 1], size=n_noise, p=[0.35, 0.65])
    spike_vals = np.where(
        spike_dirs > 0,
        rng.uniform(195.0, 380.0, size=n_noise),
        rng.uniform(-45.0, -5.0, size=n_noise),
    )
    raw_df.loc[noise_mask, "speed_kmh"] = np.round(spike_vals, 2)

    # ID-ER2: Unknown date formats (~18%)
    bad_date_mask = rng.random(n_events) < 0.18
    alt_formats = ["%d/%m/%Y %H:%M:%S", "%Y.%m.%d %H:%M", "%b-%d-%Y %H:%M:%S"]
    for idx in np.where(bad_date_mask)[0]:
        if rng.random() < 0.08:
            raw_df.at[idx, "timestamp"] = "INVALID_TS"
        else:
            fmt = alt_formats[int(rng.integers(0, len(alt_formats)))]
            raw_df.at[idx, "timestamp"] = timestamps[idx].strftime(fmt)

    # ID-ER5: Rare error (< 5% threshold)
    rare_mask = rng.random(n_events) < 0.012
    raw_df.loc[rare_mask, "sensor_note"] = "ERR_UNIT_MISMATCH"

    # ID-ER4: Batch Duplicate records (~6%)
    n_dups = int(n_events * 0.06)
    dup_indices = rng.choice(n_events, size=n_dups, replace=False)
    dup_rows = raw_df.iloc[dup_indices].copy()
    raw_with_dups = pd.concat([raw_df, dup_rows], ignore_index=True)

    gt_df.to_csv(DATA_DIR / "smart_highway_ground_truth.csv", index=False)
    raw_with_dups.to_csv(DATA_DIR / "smart_highway_events.csv", index=False)

    masks = {
        "missing": missing_mask,
        "noise": noise_mask,
        "bad_date": bad_date_mask,
        "rare": rare_mask,
        "n_dups": np.array([n_dups]),
    }
    return gt_df, raw_df, raw_with_dups, masks


def classification_metrics(y_true: np.ndarray, y_pred: np.ndarray) -> Dict[str, float]:
    tp = int(np.sum(y_true & y_pred))
    fp = int(np.sum((~y_true) & y_pred))
    fn = int(np.sum(y_true & (~y_pred)))
    precision = tp / (tp + fp) if (tp + fp) > 0 else 0.0
    recall = tp / (tp + fn) if (tp + fn) > 0 else 0.0
    f1 = 2 * precision * recall / (precision + recall) if (precision + recall) > 0 else 0.0
    return {"tp": tp, "fp": fp, "fn": fn, "precision": precision, "recall": recall, "f1": f1}


def imputation_metrics(y_true: np.ndarray, y_pred: np.ndarray, mask: np.ndarray) -> Dict[str, float]:
    diff = y_pred[mask] - y_true[mask]
    rmse = float(np.sqrt(np.mean(diff ** 2)))
    mae = float(np.mean(np.abs(diff)))
    score = max(0.0, 1.0 - rmse / 50.0)
    return {"rmse": rmse, "mae": mae, "score": score}


def run_demo() -> Dict[str, object]:
    print("=" * 72)
    print("  ACR DEMO: Automatic Clean Repository for Big Data (Snineh et al. 2018)")
    print("  Scenario: Smart Highway IoT Traffic Event Stream (Ref [19])")
    print("=" * 72)

    gt_df, raw_df, raw_with_dups, masks = generate_smart_highway_data(n_events=5000, seed=2026)
    n_base = len(raw_df)
    n_total_with_dups = len(raw_with_dups)

    db_file = str(OUT_DIR / "acr_repository.db")
    if os.path.exists(db_file):
        os.remove(db_file)
    repo = ACRRepository(db_path=db_file, freq_threshold=0.05)

    # Table I
    repo.register_data_type("ID-TD1", "Highway Speed Telemetry (Float)", "8 bytes", "Structured")
    repo.register_data_type("ID-TD2", "Event Timestamp (Date)", "19 bytes", "Structured")
    repo.register_data_type("ID-TD3", "Sensor Diagnostic Log (Text)", "64 bytes", "Semi-Structured")
    repo.register_data_type("ID-TD4", "Traffic Event Record (Row)", "128 bytes", "Structured")

    # Table II
    error_rates = {
        "ID-ER1": ("Missing value", float(masks["missing"].mean()), "ID-TD1", "Real-Time"),
        "ID-ER2": ("Unknown date format", float(masks["bad_date"].mean()), "ID-TD2", "Real-Time"),
        "ID-ER3": ("Noise / sensor spike", float(masks["noise"].mean()), "ID-TD1", "Real-Time"),
        "ID-ER4": ("Duplicate records", float(masks["n_dups"][0] / n_total_with_dups), "ID-TD4", "Batch"),
        "ID-ER5": ("Rare unit note typo", float(masks["rare"].mean()), "ID-TD3", "Batch"),
    }
    for eid, (ename, freq, td, scope) in error_rates.items():
        repo.record_error_profile(eid, ename, freq, td, scope)

    # Table III
    repo.record_decision_impact("ID-ER1", "S", "ID-TD1", "+")
    repo.record_decision_impact("ID-ER2", "S", "ID-TD2", "+")
    repo.record_decision_impact("ID-ER3", "S", "ID-TD1", "+")
    repo.record_decision_impact("ID-ER4", "S", "ID-TD4", "+")
    repo.record_decision_impact("ID-ER5", "SS", "ID-TD3", "-")

    print("\n[1] Generated Smart Highway Stream:")
    print(f"    Base events: {n_base:,} | With batch duplicates: {n_total_with_dups:,}")
    for eid, (ename, freq, td, scope) in error_rates.items():
        tag = "FREQUENT (>=5%)" if freq >= 0.05 else "RARE (<5%, deprioritized)"
        print(f"    - {eid} ({ename:22s}): {freq*100:5.2f}% | Scope={scope:9s} | {tag}")

    # Benchmark A: Missing Values (ID-ER1)
    mv_df = gt_df.copy()
    mv_df.loc[masks["missing"], "speed_kmh"] = np.nan

    mv_strategies: List[CleaningStrategy] = [
        RandomRangeImputationStrategy(seed=42),
        MeanImputationStrategy(),
        RollingMedianImputationStrategy(window=9),
    ]
    ctx = CleaningContext()
    mv_results = []
    mv_reconstructed = {}

    print("\n[2] Benchmark A — Missing Value Strategies (ID-ER1, Strategy Pattern):")
    for strat in mv_strategies:
        ctx.set_strategy(strat)
        res = ctx.execute(mv_df, "speed_kmh")
        m = imputation_metrics(gt_df["speed_kmh"].to_numpy(), res.cleaned_df["speed_kmh"].to_numpy(), masks["missing"])
        mv_reconstructed[strat.name_algo] = res.cleaned_df["speed_kmh"].to_numpy()
        mv_results.append({
            "id_algo": strat.id_algo,
            "name": strat.name_algo,
            "rmse": round(m["rmse"], 3),
            "mae": round(m["mae"], 3),
            "score": round(m["score"], 4),
            "latency_ms": round(res.latency_ms, 3),
        })
        print(f"    - {strat.name_algo:34s} | RMSE={m['rmse']:6.2f} km/h | MAE={m['mae']:5.2f} | Latency={res.latency_ms:5.2f} ms")

    # Benchmark B: Anomaly Detection (ID-ER3, Ref [16])
    noise_df = gt_df.copy()
    noise_df.loc[masks["noise"], "speed_kmh"] = raw_df.loc[masks["noise"], "speed_kmh"]

    anom_strategies: List[CleaningStrategy] = [
        MADAnomalyStrategy(threshold=3.5),
        RunMADAnomalyStrategy(window=31, threshold=3.5),
        BoxplotIQRStrategy(factor=1.5),
        MovingAverageAnomalyStrategy(window=25, k=3.0),
    ]
    anom_results = []
    print("\n[3] Benchmark B — Real-Time Anomaly Detection Strategies (ID-ER3, Ref [16]):")
    for strat in anom_strategies:
        ctx.set_strategy(strat)
        res = ctx.execute(noise_df, "speed_kmh")
        cm = classification_metrics(masks["noise"], res.detected_mask)
        anom_results.append({
            "id_algo": strat.id_algo,
            "name": strat.name_algo,
            "precision": round(cm["precision"], 4),
            "recall": round(cm["recall"], 4),
            "f1": round(cm["f1"], 4),
            "latency_ms": round(res.latency_ms, 3),
        })
        print(
            f"    - {strat.name_algo:16s} | P={cm['precision']:.4f} | R={cm['recall']:.4f} "
            f"| F1={cm['f1']:.4f} | Latency={res.latency_ms:5.2f} ms"
        )

    # Simulation C: 20 Streaming Micro-Batches
    n_batches = 20
    batch_size = n_base // n_batches
    strategy_registry: Dict[str, CleaningStrategy] = {
        s.id_algo: s
        for s in [
            RandomRangeImputationStrategy(seed=42),
            MeanImputationStrategy(),
            RollingMedianImputationStrategy(window=9),
            MADAnomalyStrategy(threshold=3.5),
            RunMADAnomalyStrategy(window=31, threshold=3.5),
            BoxplotIQRStrategy(factor=1.5),
            MovingAverageAnomalyStrategy(window=25, k=3.0),
            StrictISODateStrategy(),
            MultiFormatDateStrategy(),
        ]
    }

    advisor_plan = [
        ("Id-Alg-MV1", "Id-Alg4", "Id-Alg-DT1"),
        ("Id-Alg-MV2", "Id-Alg3", "Id-Alg-DT2"),
        ("Id-Alg-MV3", "Id-Alg1", "Id-Alg-DT2"),
        ("Id-Alg-MV3", "Id-Alg2", "Id-Alg-DT2"),
        ("Id-Alg-MV1", "Id-Alg2", "Id-Alg-DT1"),
    ]

    stream_history = []
    cleaned_batches = []
    total_rt_latency_ms = 0.0

    for b in range(n_batches):
        s_idx, e_idx = b * batch_size, (b + 1) * batch_size
        b_raw = raw_df.iloc[s_idx:e_idx].copy().reset_index(drop=True)
        b_gt = gt_df.iloc[s_idx:e_idx].copy().reset_index(drop=True)
        b_miss = masks["missing"][s_idx:e_idx]
        b_noise = masks["noise"][s_idx:e_idx]
        b_baddate = masks["bad_date"][s_idx:e_idx]

        raw_valid = (~b_miss) & (~b_noise) & (~b_baddate)
        raw_quality = float(raw_valid.mean()) * 100.0

        stage = "Advisor" if b < 5 else "Autonomous"
        if stage == "Advisor":
            mv_id, an_id, dt_id = advisor_plan[b]
        else:
            mv_id = repo.recommend_best_algorithm("ID-ER1") or "Id-Alg-MV3"
            an_id = repo.recommend_best_algorithm("ID-ER3") or "Id-Alg2"
            dt_id = repo.recommend_best_algorithm("ID-ER2") or "Id-Alg-DT2"

        t_batch_start = time.perf_counter()

        ctx.set_strategy(strategy_registry[dt_id])
        r_dt = ctx.execute(b_raw, "timestamp")
        df_step = r_dt.cleaned_df
        valid_dates = float(df_step["timestamp"].notna().mean())
        dt_impact = "+" if valid_dates >= 0.98 else "-"
        repo.log_execution(dt_id, strategy_registry[dt_id].name_algo, dt_impact, "ID-ER2", valid_dates, r_dt.latency_ms, stage)

        ctx.set_strategy(strategy_registry[an_id])
        r_an = ctx.execute(df_step, "speed_kmh")
        df_step = r_an.cleaned_df
        an_f1 = classification_metrics(b_noise, r_an.detected_mask)["f1"]
        an_impact = "+" if an_f1 >= 0.90 else "-"
        repo.log_execution(an_id, strategy_registry[an_id].name_algo, an_impact, "ID-ER3", an_f1, r_an.latency_ms, stage)

        ctx.set_strategy(strategy_registry[mv_id])
        r_mv = ctx.execute(df_step, "speed_kmh")
        df_step = r_mv.cleaned_df
        mv_m = imputation_metrics(b_gt["speed_kmh"].to_numpy(), df_step["speed_kmh"].to_numpy(), b_miss)
        mv_impact = "+" if mv_m["rmse"] <= 5.5 else "-"
        repo.log_execution(mv_id, strategy_registry[mv_id].name_algo, mv_impact, "ID-ER1", mv_m["score"], r_mv.latency_ms, stage)

        batch_ms = (time.perf_counter() - t_batch_start) * 1000.0
        total_rt_latency_ms += batch_ms

        speed_ok = np.abs(df_step["speed_kmh"].to_numpy() - b_gt["speed_kmh"].to_numpy()) <= 15.0
        ts_ok = df_step["timestamp"].notna().to_numpy()
        cleaned_quality = float((speed_ok & ts_ok).mean()) * 100.0

        optimal_chosen = int(dt_impact == "+" and an_impact == "+" and mv_impact == "+")
        stream_history.append({
            "batch": b + 1,
            "stage": stage,
            "mv_algo": strategy_registry[mv_id].name_algo,
            "an_algo": strategy_registry[an_id].name_algo,
            "dt_algo": strategy_registry[dt_id].name_algo,
            "raw_quality_pct": round(raw_quality, 2),
            "cleaned_quality_pct": round(cleaned_quality, 2),
            "batch_latency_ms": round(batch_ms, 2),
            "optimal_chosen": optimal_chosen,
        })
        cleaned_batches.append(df_step)

    # Step 2: Batch DW Deduplication
    cleaned_stream_df = pd.concat(cleaned_batches, ignore_index=True)
    n_dups = int(masks["n_dups"][0])
    dw_landing = pd.concat([cleaned_stream_df, cleaned_stream_df.iloc[:n_dups]], ignore_index=True)
    dedup_strat = TokenDeduplicationStrategy()
    ctx.set_strategy(dedup_strat)
    r_dup = ctx.execute(dw_landing, "event_id")
    repo.log_execution(dedup_strat.id_algo, dedup_strat.name_algo, "+", "ID-ER4", 1.0, r_dup.latency_ms, "Autonomous")

    throughput_eps = n_base / (total_rt_latency_ms / 1000.0)
    avg_ms_per_event = total_rt_latency_ms / n_base

    print("\n[4] Simulation C — 2-Stage Real-Time Stream (20 Micro-Batches) + Step 2 Batch DW:")
    s1 = [h for h in stream_history if h["stage"] == "Advisor"]
    s2 = [h for h in stream_history if h["stage"] == "Autonomous"]
    print(f"    Raw Stream Avg Quality:           {np.mean([h['raw_quality_pct'] for h in stream_history]):.2f}%")
    print(f"    Stage 1 (Advisor) Avg Quality:    {np.mean([h['cleaned_quality_pct'] for h in s1]):.2f}%")
    print(f"    Stage 2 (Autonomous) Avg Quality: {np.mean([h['cleaned_quality_pct'] for h in s2]):.2f}%")
    print(f"    Autonomous Positive-Impact (+):     {np.mean([h['optimal_chosen'] for h in s2])*100:.1f}%")
    print(f"    Real-Time Throughput:             {throughput_eps:,.0f} events/sec ({avg_ms_per_event:.3f} ms/event)")
    print(f"    Step 2 Batch DW Deduplication:    Removed {r_dup.affected_count:,} / {n_dups:,} duplicates in {r_dup.latency_ms:.2f} ms")

    for tname in ["types_of_data", "flow_errors", "decision_impact_errors", "execution_history"]:
        repo.get_table_df(tname).to_csv(OUT_DIR / f"table_{tname}.csv", index=False)

    summary = {
        "dataset": {"n_base_events": n_base, "n_with_dups": n_total_with_dups, "n_dups": n_dups},
        "error_rates_pct": {k: round(v[1] * 100, 2) for k, v in error_rates.items()},
        "missing_value_benchmark": mv_results,
        "anomaly_detection_benchmark": anom_results,
        "stream_simulation": {
            "raw_avg_quality_pct": round(float(np.mean([h["raw_quality_pct"] for h in stream_history])), 2),
            "stage1_advisor_avg_quality_pct": round(float(np.mean([h["cleaned_quality_pct"] for h in s1])), 2),
            "stage2_autonomous_avg_quality_pct": round(float(np.mean([h["cleaned_quality_pct"] for h in s2])), 2),
            "autonomous_optimal_rate_pct": round(float(np.mean([h["optimal_chosen"] for h in s2]) * 100), 1),
            "total_rt_latency_ms": round(total_rt_latency_ms, 2),
            "throughput_events_per_sec": round(throughput_eps, 1),
            "avg_ms_per_event": round(avg_ms_per_event, 4),
            "batch_dups_removed": r_dup.affected_count,
            "batch_dedup_latency_ms": round(r_dup.latency_ms, 3),
        },
        "batches": stream_history,
    }
    with open(OUT_DIR / "experiment_summary.json", "w", encoding="utf-8") as f:
        json.dump(summary, f, indent=2)

    _plot_fig1_error_profile(error_rates)
    _plot_fig2_missing_value_comparison(mv_results, gt_df, mv_reconstructed, masks["missing"])
    _plot_fig3_anomaly_benchmark(anom_results)
    _plot_fig4_autonomous_learning(stream_history, throughput_eps, avg_ms_per_event)

    print("\n[5] Saved all 4 charts & repository tables to:", OUT_DIR)
    print("=" * 72)
    return summary


def _plot_fig1_error_profile(error_rates: Dict[str, Tuple[str, float, str, str]]) -> None:
    fig, ax = plt.subplots(figsize=(9.5, 4.9), dpi=300)
    labels = [f"{eid}\n{v[0]}\n({v[3]})" for eid, v in error_rates.items()]
    freqs = [v[1] * 100.0 for v in error_rates.values()]
    colors = [
        PALETTE["blue"] if (v[1] >= 0.05 and v[3] == "Real-Time")
        else (PALETTE["teal"] if (v[1] >= 0.05 and v[3] == "Batch") else PALETTE["light_gray"])
        for v in error_rates.values()
    ]

    bars = ax.bar(labels, freqs, color=colors, width=0.56, edgecolor="white", linewidth=1.2, zorder=3)
    ax.axhline(5.0, color=PALETTE["red"], linestyle="--", linewidth=1.6, zorder=4)

    for bar, val in zip(bars, freqs):
        status = "Frequent" if val >= 5.0 else "Rare (Skip)"
        ax.text(
            bar.get_x() + bar.get_width() / 2.0,
            val + 0.55,
            f"{val:.2f}%\n[{status}]",
            ha="center",
            va="bottom",
            fontsize=8.8,
            fontweight="bold",
            color=PALETTE["navy"] if val >= 5.0 else PALETTE["slate"],
        )

    ax.set_ylim(0, max(freqs) + 5.8)
    ax.set_ylabel("Error Appearance Frequency (%)")
    ax.set_title("ACR Table II Profiling: Frequent vs. Rare Errors & Scope (Smart Highway Stream, N=5,000)")
    ax.grid(axis="y", zorder=0)

    from matplotlib.patches import Patch
    handles = [
        Patch(facecolor=PALETTE["blue"], label="Frequent — Real-Time Scope (Step 1)"),
        Patch(facecolor=PALETTE["teal"], label="Frequent — Batch DW Scope (Step 2)"),
        Patch(facecolor=PALETTE["light_gray"], label="Rare (< 5% Threshold — Deprioritized)"),
        plt.Line2D([0], [0], color=PALETTE["red"], linestyle="--", linewidth=1.6, label="Advisor Threshold (5.0%)"),
    ]
    ax.legend(handles=handles, loc="upper right", frameon=True, facecolor="white", edgecolor="#CBD5E1")
    plt.tight_layout()
    plt.savefig(OUT_DIR / "fig1_error_profile_and_frequency.png", dpi=300)
    plt.close(fig)


def _plot_fig2_missing_value_comparison(
    mv_results: List[Dict[str, object]],
    gt_df: pd.DataFrame,
    mv_reconstructed: Dict[str, np.ndarray],
    missing_mask: np.ndarray,
) -> None:
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11.6, 4.8), dpi=300, gridspec_kw={"width_ratios": [1.0, 1.35]})

    short_names = ["Random Range\n(Paper Sec III.E)", "Mean\nImputation", "Rolling Median\n(ACR Optimal)"]
    rmses = [r["rmse"] for r in mv_results]
    maes = [r["mae"] for r in mv_results]
    x = np.arange(len(short_names))
    w = 0.34

    b1 = ax1.bar(x - w / 2, rmses, width=w, color=PALETTE["navy"], label="RMSE (km/h)", zorder=3)
    b2 = ax1.bar(x + w / 2, maes, width=w, color=PALETTE["teal"], label="MAE (km/h)", zorder=3)
    for bar in b1:
        ax1.text(bar.get_x() + bar.get_width() / 2, bar.get_height() + 0.6, f"{bar.get_height():.2f}", ha="center", va="bottom", fontsize=9, fontweight="bold")
    for bar in b2:
        ax1.text(bar.get_x() + bar.get_width() / 2, bar.get_height() + 0.6, f"{bar.get_height():.2f}", ha="center", va="bottom", fontsize=9, fontweight="bold")

    ax1.set_xticks(x)
    ax1.set_xticklabels(short_names)
    ax1.set_ylim(0, max(rmses) * 1.24)
    ax1.set_ylabel("Imputation Error (km/h, Lower is Better)")
    ax1.set_title("A. Missing Value Strategy Accuracy (ID-ER1)")
    ax1.grid(axis="y", zorder=0)
    ax1.legend(loc="upper right", frameon=True, facecolor="white")

    sl = slice(1600, 1760)
    idx = np.arange(1600, 1760)
    gt_slice = gt_df["speed_kmh"].to_numpy()[sl]
    miss_slice = missing_mask[sl]

    ax2.plot(idx, gt_slice, color="#0F172A", linewidth=1.6, label="Ground Truth Speed", zorder=2)
    rand_vals = mv_reconstructed["RandomRangeImputation (Sec III.E)"][sl]
    roll_vals = mv_reconstructed["RollingMedianImputation"][sl]

    ax2.scatter(idx[miss_slice], rand_vals[miss_slice], color=PALETTE["red"], s=28, alpha=0.85, marker="x", linewidths=1.5, label="Paper Sec III.E (Random Range)", zorder=4)
    ax2.scatter(idx[miss_slice], roll_vals[miss_slice], color=PALETTE["teal"], s=30, alpha=0.95, marker="o", edgecolors="white", linewidths=0.5, label="ACR Selected (Rolling Median)", zorder=5)

    ax2.set_xlabel("Event Sequence Index (Morning Rush-Hour Window)")
    ax2.set_ylabel("Highway Speed (km/h)")
    ax2.set_title("B. Stream Reconstruction: Why Strategy Pattern Matters")
    ax2.grid(True, zorder=0)
    ax2.legend(loc="lower right", frameon=True, facecolor="white")

    plt.tight_layout()
    plt.savefig(OUT_DIR / "fig2_missing_value_strategies_comparison.png", dpi=300)
    plt.close(fig)


def _plot_fig3_anomaly_benchmark(anom_results: List[Dict[str, object]]) -> None:
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11.4, 4.7), dpi=300, gridspec_kw={"width_ratios": [1.45, 1.0]})

    names = [r["name"] for r in anom_results]
    prec = [r["precision"] * 100 for r in anom_results]
    rec = [r["recall"] * 100 for r in anom_results]
    f1 = [r["f1"] * 100 for r in anom_results]
    lat = [r["latency_ms"] for r in anom_results]

    x = np.arange(len(names))
    w = 0.25
    ax1.bar(x - w, prec, width=w, color=PALETTE["blue"], label="Precision (%)", zorder=3)
    ax1.bar(x, rec, width=w, color=PALETTE["teal"], label="Recall (%)", zorder=3)
    b3 = ax1.bar(x + w, f1, width=w, color=PALETTE["navy"], label="F1-Score (%)", zorder=3)

    for bar in b3:
        ax1.text(bar.get_x() + bar.get_width() / 2, bar.get_height() + 1.2, f"{bar.get_height():.1f}%", ha="center", va="bottom", fontsize=8.8, fontweight="bold", color=PALETTE["navy"])

    ax1.set_xticks(x)
    ax1.set_xticklabels(names)
    ax1.set_ylim(0, 118)
    ax1.set_ylabel("Detection Score (%)")
    ax1.set_title("A. Real-Time Anomaly Detection Quality (ID-ER3, Ref [16])")
    ax1.grid(axis="y", zorder=0)
    ax1.legend(loc="lower right", frameon=True, facecolor="white")

    max_f1 = max(a["f1"] for a in anom_results)
    bar_colors = [PALETTE["navy"] if r["f1"] == max_f1 else PALETTE["amber"] for r in anom_results]
    bars = ax2.barh(names, lat, color=bar_colors, height=0.52, zorder=3)
    for bar, val in zip(bars, lat):
        ax2.text(val + max(lat) * 0.03, bar.get_y() + bar.get_height() / 2, f"{val:.2f} ms", va="center", ha="left", fontsize=9.5, fontweight="bold")

    ax2.set_xlim(0, max(lat) * 1.35)
    ax2.set_xlabel("Processing Time for 5,000 Events (ms)")
    ax2.set_title("B. Execution Latency (Real-Time Speed)")
    ax2.grid(axis="x", zorder=0)
    ax2.invert_yaxis()

    plt.tight_layout()
    plt.savefig(OUT_DIR / "fig3_anomaly_detection_benchmark.png", dpi=300)
    plt.close(fig)


def _plot_fig4_autonomous_learning(stream_history: List[Dict[str, object]], throughput_eps: float, avg_ms_per_event: float) -> None:
    fig, ax = plt.subplots(figsize=(10.6, 5.0), dpi=300)

    batches = [h["batch"] for h in stream_history]
    raw_q = [h["raw_quality_pct"] for h in stream_history]
    clean_q = [h["cleaned_quality_pct"] for h in stream_history]

    ax.axvspan(0.5, 5.5, color="#FEF3C7", alpha=0.55, zorder=0, label="Stage 1: Advisor-Supervised Exploration (Batches 1–5)")
    ax.axvspan(5.5, 20.5, color="#DCFCE7", alpha=0.45, zorder=0, label="Stage 2: Autonomous ACR Learning Module (Batches 6–20)")
    ax.axvline(5.5, color=PALETTE["amber"], linestyle="--", linewidth=1.6, zorder=2)

    ax.plot(batches, raw_q, color=PALETTE["red"], marker="s", markersize=5.5, linewidth=1.8, linestyle=":", label="Raw Stream Data Quality (%)", zorder=3)
    ax.plot(batches, clean_q, color=PALETTE["navy"], marker="o", markersize=6.5, linewidth=2.4, label="ACR Cleaned Data Quality (%)", zorder=4)

    s2_avg = float(np.mean(clean_q[5:]))
    raw_avg = float(np.mean(raw_q))
    ax.annotate(
        f"Autonomous Convergence\nAvg Quality: {s2_avg:.1f}% (vs {raw_avg:.1f}% raw)\nThroughput: {throughput_eps:,.0f} events/s",
        xy=(13, clean_q[12]),
        xytext=(10.2, 74),
        fontsize=9.3,
        fontweight="bold",
        color=PALETTE["navy"],
        bbox=dict(boxstyle="round,pad=0.45", facecolor="white", edgecolor=PALETTE["navy"], alpha=0.95),
        arrowprops=dict(arrowstyle="->", color=PALETTE["navy"], lw=1.4),
        zorder=5,
    )

    ax.set_xticks(batches)
    ax.set_xlim(0.5, 20.5)
    ax.set_ylim(50, 106)
    ax.set_xlabel("Streaming Micro-Batch # (250 IoT Traffic Events per Batch)")
    ax.set_ylabel("Valid & Accurate Records (%)")
    ax.set_title("ACR Two-Stage Evolution: Advisor-Supervised (Stage 1) -> Autonomous Selection (Stage 2)")
    ax.grid(True, zorder=1)
    ax.legend(loc="lower left", frameon=True, facecolor="white", edgecolor="#CBD5E1", fontsize=8.8)

    plt.tight_layout()
    plt.savefig(OUT_DIR / "fig4_autonomous_learning_curve.png", dpi=300)
    plt.close(fig)


if __name__ == "__main__":
    run_demo()
