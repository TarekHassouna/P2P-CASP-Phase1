"""Reproducible Matplotlib plot generator for P2P-CASP Phase 2/3 measurements.

Loads `logs/raw_runs.csv` and `logs/summary_stats.csv` produced by:
    python run_swarm.py --scenario all --repeats 5

Generates four 300-DPI publication plots in `plots/`:
  1. completion_time_comparison.png  - 5-run median completion time with min-max whiskers
  2. p2p_ratio_and_bandwidth.png     - P2P transfer ratio (%) & server bandwidth (kbps <= 50)
  3. asymmetric_delay_routing.png    - Unimpaired P3+P4 share (>75% spec) & per-peer chunks served
  4. variance_across_runs.png        - Per-seed completion time & loss-rate comparison
"""

from __future__ import annotations

from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parent
LOGS = ROOT / "logs"
PLOTS = ROOT / "plots"

STEEL = "#1F4E79"
SUB = "#2E74B5"
GREEN = "#059669"
AMBER = "#D97706"
ROSE = "#BE123C"
MUTED = "#595959"
LIGHT = "#F3F6FA"

SCEN_ORDER = ["baseline", "moderate_loss", "asymmetric_delay", "peer_churn"]
SCEN_LABELS = {
    "baseline": "Baseline\n(0% loss)",
    "moderate_loss": "Moderate Loss\n(5% loss)",
    "asymmetric_delay": "Asymmetric Delay\n(100±20ms P1,P2)",
    "peer_churn": "Peer Churn\n(Kill P2 @ 50%)",
}


def configure_style() -> None:
    plt.rcParams.update(
        {
            "font.family": "DejaVu Sans",
            "font.size": 10,
            "axes.edgecolor": "#CBD5E1",
            "axes.linewidth": 0.9,
            "axes.grid": True,
            "grid.color": "#E2E8F0",
            "grid.linestyle": "--",
            "grid.linewidth": 0.7,
            "axes.axisbelow": True,
        }
    )


def plot_completion_time(summary: pd.DataFrame) -> None:
    df = summary.set_index("scenario").loc[SCEN_ORDER].reset_index()
    x = np.arange(len(df))
    med = df["completion_ms_median"].to_numpy()
    err_low = med - df["completion_ms_min"].to_numpy()
    err_high = df["completion_ms_max"].to_numpy() - med

    fig, ax = plt.subplots(figsize=(7.6, 4.2), dpi=300)
    colors = [STEEL, SUB, AMBER, "#3B82F6"]
    bars = ax.bar(x, med, width=0.52, color=colors, edgecolor="#0F172A", linewidth=0.6)
    ax.errorbar(
        x,
        med,
        yerr=[err_low, err_high],
        fmt="none",
        ecolor="#0F172A",
        elinewidth=1.4,
        capsize=5,
        capthick=1.4,
        label="Min–Max Range (5 runs)",
    )
    ax.axhline(5000, color=GREEN, linestyle="--", linewidth=1.4, label="Baseline Acceptance (< 5000 ms)")

    for bar, m, hi in zip(bars, med, df["completion_ms_max"]):
        ax.text(
            bar.get_x() + bar.get_width() / 2,
            hi + 220,
            f"{m:.0f} ms",
            ha="center",
            va="bottom",
            fontsize=9.2,
            fontweight="bold",
            color="#0F172A",
        )

    ax.set_xticks(x)
    ax.set_xticklabels([SCEN_LABELS[s] for s in df["scenario"]])
    ax.set_ylabel("Completion Time (ms)")
    ax.set_ylim(0, max(df["completion_ms_max"]) * 1.18)
    ax.set_title("P2P-CASP 5-Run Completion Time (Median & Min–Max Range)", fontweight="bold", color=STEEL)
    ax.legend(frameon=True, facecolor="white", edgecolor="#CBD5E1", loc="upper left", fontsize=8.8)
    fig.tight_layout()
    fig.savefig(PLOTS / "completion_time_comparison.png", dpi=300)
    plt.close(fig)


def plot_p2p_and_bandwidth(summary: pd.DataFrame) -> None:
    df = summary.set_index("scenario").loc[SCEN_ORDER].reset_index()
    x = np.arange(len(df))
    labels = [SCEN_LABELS[s] for s in df["scenario"]]

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(9.6, 4.0), dpi=300)

    # Panel 1: P2P Transfer Ratio
    p2p_med = df["p2p_pct_median"].to_numpy()
    p2p_lo = p2p_med - df["p2p_pct_min"].to_numpy()
    p2p_hi = df["p2p_pct_max"].to_numpy() - p2p_med
    b1 = ax1.bar(x, p2p_med, width=0.52, color=STEEL, edgecolor="#0F172A", linewidth=0.6)
    ax1.errorbar(x, p2p_med, yerr=[p2p_lo, p2p_hi], fmt="none", ecolor="#0F172A", capsize=4, lw=1.2)
    ax1.axhline(75.0, color=GREEN, linestyle="--", lw=1.3, label="4-Peer Theoretical Max (75%)")
    for bar, v, hi in zip(b1, p2p_med, df["p2p_pct_max"]):
        ax1.text(bar.get_x() + bar.get_width() / 2, hi + 1.8, f"{v:.1f}%", ha="center", va="bottom", fontsize=8.8, fontweight="bold")
    ax1.set_xticks(x)
    ax1.set_xticklabels(labels, fontsize=8.2)
    ax1.set_ylabel("P2P Transfer Ratio (%)")
    ax1.set_ylim(0, 92)
    ax1.set_title("Peer-to-Peer Offload Ratio", fontweight="bold", color=STEEL)
    ax1.legend(loc="lower right", fontsize=8)

    # Panel 2: Server Bandwidth vs 50 kbps Hard Throttle
    srv_med = df["server_kbps_median"].to_numpy()
    srv_max = df["server_kbps_max"].to_numpy()
    b2 = ax2.bar(x - 0.16, srv_med, width=0.32, color=SUB, label="Median Server kbps")
    b3 = ax2.bar(x + 0.16, srv_max, width=0.32, color=AMBER, label="Max Server kbps")
    ax2.axhline(50.0, color=ROSE, linestyle="--", lw=1.4, label="50 kbps Hard Limit")
    for bar, v in zip(b3, srv_max):
        ax2.text(bar.get_x() + bar.get_width() / 2, v + 1.2, f"{v:.1f}", ha="center", va="bottom", fontsize=8.3, fontweight="bold")
    ax2.set_xticks(x)
    ax2.set_xticklabels(labels, fontsize=8.2)
    ax2.set_ylabel("Server Outbound Bandwidth (kbps)")
    ax2.set_ylim(0, 58)
    ax2.set_title("Server Egress vs. 50 kbps Throttle", fontweight="bold", color=STEEL)
    ax2.legend(loc="upper right", fontsize=8)

    fig.tight_layout()
    fig.savefig(PLOTS / "p2p_ratio_and_bandwidth.png", dpi=300)
    plt.close(fig)


def plot_asymmetric_delay(raw: pd.DataFrame) -> None:
    asym = raw[raw["scenario"] == "asymmetric_delay"]
    if asym.empty:
        return

    # Left: Unimpaired P3+P4 share per run
    runs = sorted(asym["run_idx"].unique())
    shares = []
    for r in runs:
        sub = asym[asym["run_idx"] == r]
        tot = sub["chunks_served_to_peers"].sum()
        p34 = sub[sub["peer_id"].isin([3, 4])]["chunks_served_to_peers"].sum()
        shares.append(100.0 * p34 / tot if tot > 0 else 0.0)

    # Right: Median chunks served per peer (P1, P2 slow vs P3, P4 fast)
    peer_meds = asym.groupby("peer_id")["chunks_served_to_peers"].median().reindex([1, 2, 3, 4])

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(9.6, 4.0), dpi=300)

    y = np.arange(len(runs))
    bars = ax1.barh(y, shares, height=0.55, color=GREEN, edgecolor="#0F172A", linewidth=0.6)
    ax1.axvline(75.0, color=ROSE, linestyle="--", lw=1.5, label="Spec Threshold (> 75%)")
    for bar, s in zip(bars, shares):
        ax1.text(s + 1.0, bar.get_y() + bar.get_height() / 2, f"{s:.1f}%", va="center", fontsize=8.8, fontweight="bold")
    ax1.set_yticks(y)
    ax1.set_yticklabels([f"Run {r}" for r in runs])
    ax1.invert_yaxis()
    ax1.set_xlim(0, 108)
    ax1.set_xlabel("Unimpaired P3 + P4 Share of P2P Transfers (%)")
    ax1.set_title("Asymmetric Delay: P3+P4 Share (5 Runs)", fontweight="bold", color=STEEL)
    ax1.legend(loc="lower right", fontsize=8.2)

    px = np.arange(4)
    pcols = [ROSE, ROSE, GREEN, GREEN]
    pbars = ax2.bar(px, peer_meds.to_numpy(), width=0.52, color=pcols, edgecolor="#0F172A", linewidth=0.6)
    for bar, v in zip(pbars, peer_meds.to_numpy()):
        ax2.text(bar.get_x() + bar.get_width() / 2, v + 8, f"{v:.0f}", ha="center", va="bottom", fontsize=9, fontweight="bold")
    ax2.set_xticks(px)
    ax2.set_xticklabels(["Peer 1\n(100±20ms)", "Peer 2\n(100±20ms)", "Peer 3\n(Fast)", "Peer 4\n(Fast)"], fontsize=8.5)
    ax2.set_ylabel("Median Chunks Served to Peers")
    ax2.set_ylim(0, peer_meds.max() * 1.2)
    ax2.set_title("Dynamic RTT Routing Load Distribution", fontweight="bold", color=STEEL)

    fig.tight_layout()
    fig.savefig(PLOTS / "asymmetric_delay_routing.png", dpi=300)
    plt.close(fig)


def plot_variance_and_loss(raw: pd.DataFrame) -> None:
    online = raw[(raw["churned"] == False) & (raw["completion_time_ms"].notna())]
    run_max = (
        online.groupby(["scenario", "run_idx"])["completion_time_ms"]
        .max()
        .reset_index()
    )

    fig, ax = plt.subplots(figsize=(7.6, 4.0), dpi=300)
    markers = {"baseline": "o", "moderate_loss": "s", "asymmetric_delay": "^", "peer_churn": "D"}
    colors = {"baseline": STEEL, "moderate_loss": ROSE, "asymmetric_delay": AMBER, "peer_churn": GREEN}
    names = {
        "baseline": "Baseline (0% loss)",
        "moderate_loss": "Moderate Loss (5% loss)",
        "asymmetric_delay": "Asymmetric Delay (100±20ms)",
        "peer_churn": "Peer Churn (Kill P2 @ 50%)",
    }

    for scen in SCEN_ORDER:
        sub = run_max[run_max["scenario"] == scen].sort_values("run_idx")
        ax.plot(
            sub["run_idx"],
            sub["completion_time_ms"],
            marker=markers[scen],
            color=colors[scen],
            linewidth=2.0,
            markersize=7,
            label=names[scen],
        )

    ax.axhline(5000, color="#64748B", linestyle=":", lw=1.3, label="5000 ms Baseline Threshold")
    ax.set_xticks([1, 2, 3, 4, 5])
    ax.set_xticklabels(["Run 1\n(2126)", "Run 2\n(2226)", "Run 3\n(2326)", "Run 4\n(2426)", "Run 5\n(2526)"])
    ax.set_ylabel("Max Peer Completion Time (ms)")
    ax.set_title("Per-Run Completion Time Variance Across Deterministic Seeds", fontweight="bold", color=STEEL)
    ax.legend(frameon=True, facecolor="white", edgecolor="#CBD5E1", fontsize=8.3, ncol=2, loc="upper left")
    ax.set_ylim(3500, 10600)
    fig.tight_layout()
    fig.savefig(PLOTS / "variance_across_runs.png", dpi=300)
    plt.close(fig)


def main() -> None:
    configure_style()
    PLOTS.mkdir(parents=True, exist_ok=True)
    raw = pd.read_csv(LOGS / "raw_runs.csv")
    summary = pd.read_csv(LOGS / "summary_stats.csv")

    plot_completion_time(summary)
    plot_p2p_and_bandwidth(summary)
    plot_asymmetric_delay(raw)
    plot_variance_and_loss(raw)

    for p in sorted(PLOTS.glob("*.png")):
        print(f"Generated {p.name} ({p.stat().st_size // 1024} KB)")


if __name__ == "__main__":
    main()
