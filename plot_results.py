"""Generate the 4 P2P-CASP evaluation figures in plots/ from logs/*.csv."""

from pathlib import Path
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parent
LOGS = ROOT / "logs"
PLOTS = ROOT / "plots"

STEEL, SUB, GREEN, AMBER, ROSE = "#1F4E79", "#2E74B5", "#059669", "#D97706", "#BE123C"
ORDER = ["baseline", "moderate_loss", "asymmetric_delay", "peer_churn"]
LABELS = {
    "baseline": "Baseline\n(0% loss)",
    "moderate_loss": "Moderate Loss\n(5% loss)",
    "asymmetric_delay": "Asymmetric Delay\n(100±20ms P1,P2)",
    "peer_churn": "Peer Churn\n(Kill P2 @ 50%)",
}


def plot_completion_time(summary):
    df = summary.set_index("scenario").loc[ORDER].reset_index()
    x = np.arange(len(df))
    med = df["completion_ms_median"].to_numpy()
    yerr = [med - df["completion_ms_min"].to_numpy(), df["completion_ms_max"].to_numpy() - med]

    fig, ax = plt.subplots(figsize=(7.6, 4.2), dpi=300)
    bars = ax.bar(x, med, width=0.52, color=[STEEL, SUB, AMBER, "#3B82F6"], edgecolor="#0F172A", lw=0.6)
    ax.errorbar(x, med, yerr=yerr, fmt="none", ecolor="#0F172A", elinewidth=1.4, capsize=5, label="Min–Max (5 runs)")
    ax.axhline(5000, color=GREEN, ls="--", lw=1.4, label="Baseline Acceptance (< 5000 ms)")
    for b, m, hi in zip(bars, med, df["completion_ms_max"]):
        ax.text(b.get_x() + b.get_width() / 2, hi + 220, f"{m:.0f} ms", ha="center", fontsize=9, fontweight="bold")
    ax.set_xticks(x)
    ax.set_xticklabels([LABELS[s] for s in df["scenario"]])
    ax.set_ylabel("Completion Time (ms)")
    ax.set_ylim(0, max(df["completion_ms_max"]) * 1.18)
    ax.set_title("P2P-CASP 5-Run Completion Time (Median & Min–Max Range)", fontweight="bold", color=STEEL)
    ax.legend(loc="upper left", fontsize=8.8)
    fig.tight_layout()
    fig.savefig(PLOTS / "completion_time_comparison.png", dpi=300)
    plt.close(fig)


def plot_p2p_and_bandwidth(summary):
    df = summary.set_index("scenario").loc[ORDER].reset_index()
    x = np.arange(len(df))
    lbls = [LABELS[s] for s in df["scenario"]]

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(9.6, 4.0), dpi=300)

    med = df["p2p_pct_median"].to_numpy()
    yerr = [med - df["p2p_pct_min"].to_numpy(), df["p2p_pct_max"].to_numpy() - med]
    b1 = ax1.bar(x, med, width=0.52, color=STEEL, edgecolor="#0F172A", lw=0.6)
    ax1.errorbar(x, med, yerr=yerr, fmt="none", ecolor="#0F172A", capsize=4, lw=1.2)
    ax1.axhline(75.0, color=GREEN, ls="--", lw=1.3, label="4-Peer Theoretical Max (75%)")
    for b, v, hi in zip(b1, med, df["p2p_pct_max"]):
        ax1.text(b.get_x() + b.get_width() / 2, hi + 1.8, f"{v:.1f}%", ha="center", fontsize=8.8, fontweight="bold")
    ax1.set_xticks(x); ax1.set_xticklabels(lbls, fontsize=8.2)
    ax1.set_ylabel("P2P Transfer Ratio (%)"); ax1.set_ylim(0, 92)
    ax1.set_title("Peer-to-Peer Offload Ratio", fontweight="bold", color=STEEL)
    ax1.legend(loc="lower right", fontsize=8)

    ax2.bar(x - 0.16, df["server_kbps_median"], width=0.32, color=SUB, label="Median Server kbps")
    b3 = ax2.bar(x + 0.16, df["server_kbps_max"], width=0.32, color=AMBER, label="Max Server kbps")
    ax2.axhline(50.0, color=ROSE, ls="--", lw=1.4, label="50 kbps Hard Limit")
    for b, v in zip(b3, df["server_kbps_max"]):
        ax2.text(b.get_x() + b.get_width() / 2, v + 1.2, f"{v:.1f}", ha="center", fontsize=8.3, fontweight="bold")
    ax2.set_xticks(x); ax2.set_xticklabels(lbls, fontsize=8.2)
    ax2.set_ylabel("Server Outbound Bandwidth (kbps)"); ax2.set_ylim(0, 58)
    ax2.set_title("Server Egress vs. 50 kbps Throttle", fontweight="bold", color=STEEL)
    ax2.legend(loc="upper right", fontsize=8)

    fig.tight_layout()
    fig.savefig(PLOTS / "p2p_ratio_and_bandwidth.png", dpi=300)
    plt.close(fig)


def plot_asymmetric_delay(raw):
    asym = raw[raw["scenario"] == "asymmetric_delay"]
    runs = sorted(asym["run_idx"].unique())
    shares = [
        100.0 * asym[(asym["run_idx"] == r) & (asym["peer_id"].isin([3, 4]))]["chunks_served_to_peers"].sum()
        / max(1, asym[asym["run_idx"] == r]["chunks_served_to_peers"].sum())
        for r in runs
    ]
    peer_meds = asym.groupby("peer_id")["chunks_served_to_peers"].median().reindex([1, 2, 3, 4])

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(9.6, 4.0), dpi=300)

    y = np.arange(len(runs))
    bars = ax1.barh(y, shares, height=0.55, color=GREEN, edgecolor="#0F172A", lw=0.6)
    ax1.axvline(75.0, color=ROSE, ls="--", lw=1.5, label="Spec Threshold (> 75%)")
    for b, s in zip(bars, shares):
        ax1.text(s + 1.0, b.get_y() + b.get_height() / 2, f"{s:.1f}%", va="center", fontsize=8.8, fontweight="bold")
    ax1.set_yticks(y); ax1.set_yticklabels([f"Run {r}" for r in runs]); ax1.invert_yaxis()
    ax1.set_xlim(0, 108); ax1.set_xlabel("Unimpaired P3 + P4 Share of P2P Transfers (%)")
    ax1.set_title("Asymmetric Delay: P3+P4 Share (5 Runs)", fontweight="bold", color=STEEL)
    ax1.legend(loc="lower right", fontsize=8.2)

    pbars = ax2.bar(np.arange(4), peer_meds, width=0.52, color=[ROSE, ROSE, GREEN, GREEN], edgecolor="#0F172A", lw=0.6)
    for b, v in zip(pbars, peer_meds):
        ax2.text(b.get_x() + b.get_width() / 2, v + 8, f"{v:.0f}", ha="center", fontsize=9, fontweight="bold")
    ax2.set_xticks(np.arange(4))
    ax2.set_xticklabels(["Peer 1\n(100±20ms)", "Peer 2\n(100±20ms)", "Peer 3\n(Fast)", "Peer 4\n(Fast)"], fontsize=8.5)
    ax2.set_ylabel("Median Chunks Served to Peers"); ax2.set_ylim(0, peer_meds.max() * 1.2)
    ax2.set_title("Dynamic RTT Routing Load Distribution", fontweight="bold", color=STEEL)

    fig.tight_layout()
    fig.savefig(PLOTS / "asymmetric_delay_routing.png", dpi=300)
    plt.close(fig)


def plot_variance(raw):
    online = raw[(raw["churned"] == False) & (raw["completion_time_ms"].notna())]
    run_max = online.groupby(["scenario", "run_idx"])["completion_time_ms"].max().reset_index()

    fig, ax = plt.subplots(figsize=(7.6, 4.0), dpi=300)
    styles = {
        "baseline": ("o", STEEL, "Baseline (0% loss)"),
        "moderate_loss": ("s", ROSE, "Moderate Loss (5% loss)"),
        "asymmetric_delay": ("^", AMBER, "Asymmetric Delay (100±20ms)"),
        "peer_churn": ("D", GREEN, "Peer Churn (Kill P2 @ 50%)"),
    }
    for scen in ORDER:
        m, c, lbl = styles[scen]
        sub = run_max[run_max["scenario"] == scen].sort_values("run_idx")
        ax.plot(sub["run_idx"], sub["completion_time_ms"], marker=m, color=c, lw=2.0, ms=7, label=lbl)

    ax.axhline(5000, color="#64748B", ls=":", lw=1.3, label="5000 ms Baseline Threshold")
    ax.set_xticks([1, 2, 3, 4, 5])
    ax.set_xticklabels(["Run 1\n(2126)", "Run 2\n(2226)", "Run 3\n(2326)", "Run 4\n(2426)", "Run 5\n(2526)"])
    ax.set_ylabel("Max Peer Completion Time (ms)"); ax.set_ylim(3500, 10600)
    ax.set_title("Per-Run Completion Time Variance Across Deterministic Seeds", fontweight="bold", color=STEEL)
    ax.legend(fontsize=8.3, ncol=2, loc="upper left")
    fig.tight_layout()
    fig.savefig(PLOTS / "variance_across_runs.png", dpi=300)
    plt.close(fig)


def main():
    plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 10, "axes.grid": True, "grid.linestyle": "--", "axes.axisbelow": True})
    PLOTS.mkdir(parents=True, exist_ok=True)
    raw = pd.read_csv(LOGS / "raw_runs.csv")
    summary = pd.read_csv(LOGS / "summary_stats.csv")

    plot_completion_time(summary)
    plot_p2p_and_bandwidth(summary)
    plot_asymmetric_delay(raw)
    plot_variance(raw)
    print("Regenerated all 4 plots in plots/")


if __name__ == "__main__":
    main()
