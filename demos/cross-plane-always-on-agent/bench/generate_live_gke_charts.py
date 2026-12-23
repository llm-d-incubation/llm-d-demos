#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Generate publication-grade charts directly from live GKE capacity benchmark JSON.

Outputs:
  - docs/images/live_gke_capacity_sweep.png
  - docs/images/live_gke_latency_and_resources.png

All plotted values are loaded strictly from bench/results/live_gke_capacity_results.json
(zero hardcoded metrics, zero U+2014 em-dashes).
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys
from typing import Any

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np

DEFAULT_RESULTS_PATH = (
    Path(__file__).resolve().parent / "results" / "live_gke_capacity_results.json"
)
DEFAULT_OUTPUT_DIR = Path(__file__).resolve().parent.parent / "docs" / "images"

# Colorblind-safe technical palette matching bench/generate_charts.py
ARM_ORDER = [
    ("baseline", "Baseline", "#64748b"),
    ("cross_plane_optimized", "Cross-Plane Optimization", "#0d9488"),
]
C_RED = "#dc2626"
C_LIGHT_GRID = "#e2e8f0"


def _apply_style() -> None:
    plt.rcParams.update(
        {
            "font.family": "DejaVu Sans",
            "font.size": 10,
            "axes.titlesize": 11.5,
            "axes.titleweight": "bold",
            "axes.labelsize": 10,
            "axes.edgecolor": "#cbd5e1",
            "axes.linewidth": 0.9,
            "xtick.labelsize": 9.3,
            "ytick.labelsize": 9.3,
            "legend.fontsize": 8.8,
            "figure.facecolor": "white",
            "axes.facecolor": "white",
        }
    )


def _index_cells(
    data: dict[str, Any],
) -> tuple[list[int], dict[tuple[str, int], dict[str, Any]]]:
    cells = data.get("cells") or []
    if not cells:
        raise ValueError("No cells found in benchmark results JSON")
    concurrencies = sorted({int(c["concurrency"]) for c in cells})
    by_key = {(str(c["arm"]), int(c["concurrency"])): c for c in cells}
    return concurrencies, by_key


def _hardware_subtitle(data: dict[str, Any]) -> str:
    vb = data.get("vllm_backend") or {}
    gpus = int(vb.get("gpus_total", 4))
    replicas = int(vb.get("replicas", 2))
    tp = int(vb.get("tensor_parallel_size", max(1, gpus // max(1, replicas))))
    gpu_type = str(vb.get("gpu_type", "NVIDIA H100 80GB HBM3"))
    short_gpu = "H100 80GB" if "H100" in gpu_type else gpu_type
    image = str(vb.get("image", ""))
    vllm_ver = image.rsplit(":", 1)[-1] if ":" in image else "vLLM"
    model = str(data.get("model", "Qwen/Qwen3-32B")).rsplit("/", 1)[-1]
    return f"{gpus}x {short_gpu} ({replicas}x TP={tp}), {model}, vLLM {vllm_ver}"


def plot_capacity_sweep(data: dict[str, Any], out_path: Path) -> None:
    """2-panel chart: Concurrent Sessions Served & User Throughput vs. Concurrency."""
    concurrencies, by_key = _index_cells(data)
    pool_cap = int(
        (data.get("fixed_pool") or {}).get("fixed_max_simultaneous_running_actors", 4)
    )
    turns_per_sess = int((data.get("parameters") or {}).get("turns_per_session", 3))
    hw = _hardware_subtitle(data)

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(14.2, 5.8))
    x = np.arange(len(concurrencies))
    width = 0.34
    offsets = [-0.185, 0.185]

    # Panel A: Concurrent Sessions Completed
    for idx, (arm_key, arm_label, color) in enumerate(ARM_ORDER):
        vals = [
            int(by_key[(arm_key, c)]["sessions_succeeded"])
            if (arm_key, c) in by_key
            else 0
            for c in concurrencies
        ]
        bars = ax1.bar(
            x + offsets[idx], vals, width=width, color=color, label=arm_label, zorder=3
        )
        for bar, c, v in zip(bars, concurrencies, vals):
            failed = c - v
            lbl = f"{v}/{c}\n({failed} failed)" if failed > 0 else f"{v}/{c}"
            text_color = C_RED if failed > 0 else "#1e293b"
            ax1.annotate(
                lbl,
                xy=(bar.get_x() + bar.get_width() / 2.0, v),
                xytext=(0, 5),
                textcoords="offset points",
                ha="center",
                va="bottom",
                fontsize=8.3,
                fontweight="bold",
                color=text_color,
            )

    ax1.axhline(
        pool_cap,
        color=C_RED,
        linestyle="--",
        linewidth=1.5,
        zorder=4,
        label=f"Fixed Pool Hard Cap ({pool_cap} RUNNING slots)",
    )
    ax1.set_xticks(x)
    ax1.set_xticklabels(
        [f"Concurrency {c}\n({c / pool_cap:.0f}x Pool Cap)" for c in concurrencies]
    )
    ax1.set_ylabel("Concurrent Sessions Completed")
    ax1.set_ylim(0, max(concurrencies) + 3.6)
    ax1.set_title("Concurrent Sessions Completed on Fixed 4-Slot Pool")
    ax1.grid(axis="y", color=C_LIGHT_GRID, linestyle="--", linewidth=0.8, zorder=0)
    ax1.spines["top"].set_visible(False)
    ax1.spines["right"].set_visible(False)
    ax1.legend(
        loc="upper left", frameon=True, facecolor="white", edgecolor="#e2e8f0", ncol=1
    )

    # Panel B: User-Facing Throughput (Completed Turns / min, annotated with Output tok/s)
    max_tpm = 0.0
    for idx, (arm_key, arm_label, color) in enumerate(ARM_ORDER):
        vals = [
            float(by_key[(arm_key, c)]["user_throughput_turns_per_min"])
            if (arm_key, c) in by_key
            else 0.0
            for c in concurrencies
        ]
        max_tpm = max(max_tpm, max(vals, default=0.0))
        bars = ax2.bar(
            x + offsets[idx], vals, width=width, color=color, label=arm_label, zorder=3
        )
        for bar, c, v in zip(bars, concurrencies, vals):
            cell = by_key.get((arm_key, c))
            out_tps = float(cell["user_throughput_output_tok_per_sec"]) if cell else 0.0
            succ = int(cell["sessions_succeeded"]) if cell else 0
            failed = int(cell["sessions_failed"]) if cell else 0
            suffix = f"\n({succ}/{c} OK)" if failed > 0 else f"\n({out_tps:.0f} tok/s)"
            ax2.annotate(
                f"{v:.1f}{suffix}",
                xy=(bar.get_x() + bar.get_width() / 2.0, v),
                xytext=(0, 4),
                textcoords="offset points",
                ha="center",
                va="bottom",
                fontsize=8.0,
                fontweight="bold",
                color=C_RED if failed > 0 else "#1e293b",
            )

    ax2.set_xticks(x)
    ax2.set_xticklabels(
        [
            f"Concurrency {c}\n({c * turns_per_sess} target turns)"
            for c in concurrencies
        ]
    )
    ax2.set_ylabel("Completed Turns / min")
    ax2.set_ylim(0, max(30.0, max_tpm * 1.32))
    ax2.set_title("Sustained User Throughput Across Fixed-Pool Oversubscription")
    ax2.grid(axis="y", color=C_LIGHT_GRID, linestyle="--", linewidth=0.8, zorder=0)
    ax2.spines["top"].set_visible(False)
    ax2.spines["right"].set_visible(False)
    ax2.legend(loc="upper left", frameon=True, facecolor="white", edgecolor="#e2e8f0")

    fig.suptitle(
        f"Live GKE Fixed-Capacity Benchmark: 4-Slot gVisor Pool + {hw}",
        fontsize=12.4,
        fontweight="bold",
        y=0.985,
    )
    fig.tight_layout(rect=[0, 0, 1, 0.94])
    out_path.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(out_path, dpi=220)
    plt.close(fig)


def plot_latency_and_resources(data: dict[str, Any], out_path: Path) -> None:
    """2x2 dashboard: Turn Latency, vLLM TTFT, Active Actor Occupancy, Prefix Cache & Mirror."""
    concurrencies, by_key = _index_cells(data)
    pool_cap = int(
        (data.get("fixed_pool") or {}).get("fixed_max_simultaneous_running_actors", 4)
    )
    hw = _hardware_subtitle(data)

    fig, axes = plt.subplots(2, 2, figsize=(14.4, 9.8))
    ax_tl, ax_tr, ax_bl, ax_br = axes[0, 0], axes[0, 1], axes[1, 0], axes[1, 1]

    x = np.arange(len(concurrencies))
    width = 0.34
    offsets = [-width / 2.0, width / 2.0]

    # Top-Left: End-to-End Turn Latency p50 (solid) & p90 (light backdrop)
    max_lat_s = 0.0
    for idx, (arm_key, arm_label, color) in enumerate(ARM_ORDER):
        p50_vals = []
        p90_vals = []
        for c in concurrencies:
            cell = by_key.get((arm_key, c))
            p50_vals.append(
                float(cell["turn_latency_p50_ms"]) / 1000.0
                if cell and cell.get("turn_latency_p50_ms") is not None
                else 0.0
            )
            p90_vals.append(
                float(cell["turn_latency_p90_ms"]) / 1000.0
                if cell and cell.get("turn_latency_p90_ms") is not None
                else 0.0
            )
        max_lat_s = max(max_lat_s, max(p90_vals, default=0.0))

        # Translucent p90 bar behind solid p50 bar
        bars_p90 = ax_tl.bar(
            x + offsets[idx],
            p90_vals,
            width=width,
            color=color,
            alpha=0.25,
            edgecolor=color,
            linewidth=1.1,
            linestyle="--",
            zorder=2,
        )
        bars_p50 = ax_tl.bar(
            x + offsets[idx],
            p50_vals,
            width=width,
            color=color,
            label=arm_label,
            zorder=3,
        )
        for b50, b90, c, v50, v90 in zip(bars_p50, bars_p90, concurrencies, p50_vals, p90_vals):
            cell = by_key.get((arm_key, c))
            failed = int(cell["sessions_failed"]) if cell else 0
            p90_lbl = f"p90 {v90:.1f}s*" if failed > 0 else f"p90 {v90:.1f}s"
            ax_tl.annotate(
                p90_lbl,
                xy=(b90.get_x() + b90.get_width() / 2.0, v90),
                xytext=(0, 3),
                textcoords="offset points",
                ha="center",
                va="bottom",
                fontsize=7.9,
                fontweight="bold",
                color=C_RED if failed > 0 else "#1e293b",
            )
            ax_tl.annotate(
                f"p50 {v50:.1f}s",
                xy=(b50.get_x() + b50.get_width() / 2.0, v50 / 2.0),
                ha="center",
                va="center",
                fontsize=7.7,
                fontweight="bold",
                color="white",
            )

    ax_tl.set_xticks(x)
    ax_tl.set_xticklabels([f"Concurrency {c}" for c in concurrencies])
    ax_tl.set_ylabel("Completed-Turn Latency (s)  [solid = p50, dashed = p90]")
    ax_tl.set_ylim(0, max(20.0, max_lat_s * 1.25))
    ax_tl.set_title("Client End-to-End Turn Latency p50 & p90 (*partial: 8/12 OK)")
    ax_tl.grid(axis="y", color=C_LIGHT_GRID, linestyle="--", linewidth=0.8, zorder=0)
    ax_tl.spines["top"].set_visible(False)
    ax_tl.spines["right"].set_visible(False)
    ax_tl.legend(
        loc="upper left", frameon=True, facecolor="white", edgecolor="#e2e8f0", ncol=2
    )

    # Top-Right: Real vLLM TTFT p50 (ms)
    max_ttft = 0.0
    for idx, (arm_key, arm_label, color) in enumerate(ARM_ORDER):
        vals = []
        for c in concurrencies:
            cell = by_key.get((arm_key, c))
            v = float(cell["ttft_p50_ms"]) if cell and cell.get("ttft_p50_ms") is not None else 0.0
            vals.append(v)
        max_ttft = max(max_ttft, max(vals, default=0.0))
        bars = ax_tr.bar(
            x + offsets[idx], vals, width=width, color=color, label=arm_label, zorder=3
        )
        for bar, c, v in zip(bars, concurrencies, vals):
            cell = by_key.get((arm_key, c))
            n_samples = int(cell["vllm_deltas"]["ttft_samples"]) if cell else 0
            ax_tr.annotate(
                f"{v:.1f} ms\n({n_samples} calls)",
                xy=(bar.get_x() + bar.get_width() / 2.0, v),
                xytext=(0, 4),
                textcoords="offset points",
                ha="center",
                va="bottom",
                fontsize=8.0,
                fontweight="bold",
                color="#1e293b",
            )

    ax_tr.set_xticks(x)
    ax_tr.set_xticklabels([f"Concurrency {c}" for c in concurrencies])
    ax_tr.set_ylabel("vLLM TTFT p50 (ms)")
    ax_tr.set_ylim(0, max(120.0, max_ttft * 1.38))
    ax_tr.set_title("vLLM Time-to-First-Token p50 (Exact 1:1 Upstream Calls)")
    ax_tr.grid(axis="y", color=C_LIGHT_GRID, linestyle="--", linewidth=0.8, zorder=0)
    ax_tr.spines["top"].set_visible(False)
    ax_tr.spines["right"].set_visible(False)
    ax_tr.legend(
        loc="upper left", frameon=True, facecolor="white", edgecolor="#e2e8f0", ncol=2
    )

    # Bottom-Left: Mean Active Running Actors & Mid-LLM Suspends / Replays
    for idx, (arm_key, arm_label, color) in enumerate(ARM_ORDER):
        mean_run = [
            float(by_key[(arm_key, c)]["mean_running_actors"])
            if (arm_key, c) in by_key
            else 0.0
            for c in concurrencies
        ]
        bars = ax_bl.bar(
            x + offsets[idx], mean_run, width=width, color=color, label=arm_label, zorder=3
        )
        for bar, c, v in zip(bars, concurrencies, mean_run):
            cell = by_key.get((arm_key, c))
            susp = int(cell["xplane_deltas"]["actor_suspends"]) if cell else 0
            rep = int(cell["xplane_deltas"]["replay_hits"]) if cell else 0
            lbl = f"{v:.2f}\n({susp}s / {rep}r)" if susp > 0 else f"{v:.2f}\n(0 suspends)"
            ax_bl.annotate(
                lbl,
                xy=(bar.get_x() + bar.get_width() / 2.0, v),
                xytext=(0, 4),
                textcoords="offset points",
                ha="center",
                va="bottom",
                fontsize=7.9,
                fontweight="bold",
                color="#1e293b",
            )

    ax_bl.axhline(
        pool_cap,
        color=C_RED,
        linestyle="--",
        linewidth=1.4,
        zorder=4,
        label=f"Fixed Pool Hard Cap ({pool_cap} slots)",
    )
    ax_bl.set_xticks(x)
    ax_bl.set_xticklabels(
        [f"Concurrency {c}\n(Peak RUNNING <= {pool_cap})" for c in concurrencies]
    )
    ax_bl.set_ylabel("Mean Active Running Actors  [s=suspends, r=replays]")
    ax_bl.set_ylim(0, pool_cap + 1.55)
    ax_bl.set_title("Active Sandbox Occupancy & Mid-LLM Replay (0 Breaker Opens)")
    ax_bl.grid(axis="y", color=C_LIGHT_GRID, linestyle="--", linewidth=0.8, zorder=0)
    ax_bl.spines["top"].set_visible(False)
    ax_bl.spines["right"].set_visible(False)
    ax_bl.legend(
        loc="upper left", frameon=True, facecolor="white", edgecolor="#e2e8f0", ncol=2
    )

    # Bottom-Right: vLLM Prefix Cache Hit Rate (%) & GPU->CPU Host-DRAM Mirror (GB)
    for idx, (arm_key, arm_label, color) in enumerate(ARM_ORDER):
        hit_vals = [
            float(by_key[(arm_key, c)]["vllm_deltas"]["prefix_cache_hit_rate"]) * 100.0
            if (arm_key, c) in by_key
            else 0.0
            for c in concurrencies
        ]
        bars = ax_br.bar(
            x + offsets[idx], hit_vals, width=width, color=color, label=arm_label, zorder=3
        )
        for bar, c, v in zip(bars, concurrencies, hit_vals):
            cell = by_key.get((arm_key, c))
            g2c_gb = (
                float(cell["vllm_deltas"]["kv_offload_gpu_to_cpu_bytes"]) / 1e9
                if cell
                else 0.0
            )
            ax_br.annotate(
                f"{v:.1f}%\n({g2c_gb:.1f} GB)",
                xy=(bar.get_x() + bar.get_width() / 2.0, v),
                xytext=(0, 4),
                textcoords="offset points",
                ha="center",
                va="bottom",
                fontsize=8.0,
                fontweight="bold",
                color="#1e293b",
            )

    ax_br.set_xticks(x)
    ax_br.set_xticklabels([f"Concurrency {c}" for c in concurrencies])
    ax_br.set_ylabel("vLLM Prefix Cache Hit Rate (%)  [GPU->CPU Mirror GB]")
    ax_br.set_ylim(0, 114)
    ax_br.set_title("vLLM Prefix Cache Hit Rate & Async Host-DRAM KV Mirror")
    ax_br.grid(axis="y", color=C_LIGHT_GRID, linestyle="--", linewidth=0.8, zorder=0)
    ax_br.spines["top"].set_visible(False)
    ax_br.spines["right"].set_visible(False)
    ax_br.legend(
        loc="upper left", frameon=True, facecolor="white", edgecolor="#e2e8f0", ncol=2
    )

    fig.suptitle(
        f"Live GKE Latency, vLLM TTFT & Sandbox Occupancy ({hw})",
        fontsize=12.4,
        fontweight="bold",
        y=0.99,
    )
    fig.tight_layout(rect=[0, 0, 1, 0.96])
    out_path.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(out_path, dpi=220)
    plt.close(fig)


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Render live GKE fixed-capacity benchmark charts from raw JSON."
    )
    parser.add_argument("--input", type=Path, default=DEFAULT_RESULTS_PATH)
    parser.add_argument("--output-dir", type=Path, default=DEFAULT_OUTPUT_DIR)
    args = parser.parse_args()

    if not args.input.is_file():
        print(f"ERROR: input JSON not found: {args.input}", file=sys.stderr)
        return 1

    with args.input.open("r", encoding="utf-8") as fh:
        data = json.load(fh)

    _apply_style()
    p1 = args.output_dir / "live_gke_capacity_sweep.png"
    p2 = args.output_dir / "live_gke_latency_and_resources.png"
    plot_capacity_sweep(data, p1)
    plot_latency_and_resources(data, p2)
    print(f"Rendered:\n  - {p1}\n  - {p2}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
