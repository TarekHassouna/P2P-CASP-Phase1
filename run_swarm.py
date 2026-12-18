"""Multi-Peer Real-UDP Swarm Launcher & Reproducible 5-Run Evaluator (run_swarm.py).

Implements all four CSE361 Project 1 (P2P-CASP) test scenarios over real UDP
sockets (127.0.0.1:50000..50004) with deterministic seeds and min/median/max
statistical aggregation across repeated trials:

  1. baseline         : 0% loss -> all 4 clients < 5 s, server <= 50 kbps
  2. moderate_loss    : 5% loss -> 0 corruption, duplicate metric <= 2%
  3. asymmetric_delay : 100 ms +- 20 ms on Clients 1 & 2 -> Clients 3 & 4
                        handle > 75% of P2P chunk transfers
  4. peer_churn       : Hard kill Client 2 at 50% (128/256 chunks) -> Clients
                        1, 3, 4 detect timeout, prune bitmap, complete cleanly

Usage:
  python run_swarm.py --scenario baseline
  python run_swarm.py --scenario all --repeats 5
"""

from __future__ import annotations

import argparse
import csv
import json
import statistics
import subprocess
import sys
import time
from pathlib import Path

from packet_utils import DEFAULT_CHUNK_DATA_SIZE, TOTAL_CHUNKS

ROOT = Path(__file__).resolve().parent

SCENARIOS = {
    "baseline": {
        "drop_rate": 0.0,
        "slow_peers": [],
        "delay_ms": 0.0,
        "jitter_ms": 0.0,
        "churn_peer_id": None,
        "churn_at_pct": 0.0,
    },
    "moderate_loss": {
        "drop_rate": 0.05,
        "slow_peers": [],
        "delay_ms": 0.0,
        "jitter_ms": 0.0,
        "churn_peer_id": None,
        "churn_at_pct": 0.0,
    },
    "asymmetric_delay": {
        "drop_rate": 0.0,
        "slow_peers": [1, 2],
        "delay_ms": 100.0,
        "jitter_ms": 20.0,
        "churn_peer_id": None,
        "churn_at_pct": 0.0,
    },
    "peer_churn": {
        "drop_rate": 0.0,
        "slow_peers": [],
        "delay_ms": 0.0,
        "jitter_ms": 0.0,
        "churn_peer_id": 2,
        "churn_at_pct": 0.50,
    },
}


def run_udp_trial(
    name: str,
    run_idx: int,
    num_peers: int = 4,
    num_chunks: int = TOTAL_CHUNKS,
    chunk_size: int = DEFAULT_CHUNK_DATA_SIZE,
    rate_kbps: float = 50.0,
    base_port: int = 50000,
    max_runtime: float = 30.0,
    base_seed: int = 2026,
) -> dict:
    cfg = SCENARIOS[name]
    seed = base_seed + run_idx * 100
    log_dir = ROOT / "logs" / name / f"run_{run_idx}_seed_{seed}"
    log_dir.mkdir(parents=True, exist_ok=True)

    churn_peer = cfg["churn_peer_id"]
    expected_clients = num_peers - 1 if churn_peer is not None else num_peers
    server_stats_path = log_dir / "server_stats.json"

    server_cmd = [
        sys.executable,
        str(ROOT / "custom_udp_server.py"),
        "--host",
        "127.0.0.1",
        "--port",
        str(base_port),
        "--chunks",
        str(num_chunks),
        "--chunk-size",
        str(chunk_size),
        "--rate-kbps",
        str(rate_kbps),
        "--expected-clients",
        str(expected_clients),
        "--drop-rate",
        str(cfg["drop_rate"]),
        "--log-dir",
        str(log_dir),
        "--stats-out",
        str(server_stats_path),
        "--max-runtime",
        str(max_runtime),
        "--seed",
        str(seed),
    ]

    procs: list[subprocess.Popen] = []
    peer_stat_paths: list[Path] = []

    try:
        server_proc = subprocess.Popen(
            server_cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL
        )
        procs.append(server_proc)
        time.sleep(0.25)

        for pid in range(1, num_peers + 1):
            p_stats = log_dir / f"peer_{pid}_stats.json"
            peer_stat_paths.append(p_stats)

            peer_cmd = [
                sys.executable,
                str(ROOT / "custom_udp_client.py"),
                "--id",
                str(pid),
                "--port",
                str(base_port + pid),
                "--server-port",
                str(base_port),
                "--chunks",
                str(num_chunks),
                "--chunk-size",
                str(chunk_size),
                "--peer-count-hint",
                str(num_peers),
                "--drop-rate",
                str(cfg["drop_rate"]),
                "--log-dir",
                str(log_dir),
                "--stats-out",
                str(p_stats),
                "--max-runtime",
                str(max_runtime),
                "--seed",
                str(seed),
            ]
            if pid in cfg["slow_peers"]:
                peer_cmd.extend(
                    [
                        "--extra-delay-ms",
                        str(cfg["delay_ms"]),
                        "--extra-jitter-ms",
                        str(cfg["jitter_ms"]),
                    ]
                )
            if churn_peer == pid:
                peer_cmd.extend(["--churn-at-pct", str(cfg["churn_at_pct"])])

            procs.append(
                subprocess.Popen(
                    peer_cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL
                )
            )

        for proc in procs:
            proc.wait(timeout=max_runtime + 10.0)
    finally:
        for proc in procs:
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=3.0)
                except subprocess.TimeoutExpired:
                    proc.kill()

    server_stats = (
        json.loads(server_stats_path.read_text(encoding="utf-8"))
        if server_stats_path.exists()
        else {}
    )
    peer_stats = [
        json.loads(p.read_text(encoding="utf-8"))
        for p in peer_stat_paths
        if p.exists()
    ]

    online = [p for p in peer_stats if not p.get("churned")]
    total_served = sum(p.get("chunks_served_to_peers", 0) for p in peer_stats)
    unimpaired_served = sum(
        p.get("chunks_served_to_peers", 0) for p in peer_stats if p["peer_id"] in (3, 4)
    )
    unimpaired_share = (unimpaired_served / total_served) if total_served > 0 else 0.0

    max_comp_ms = max(
        (p["completion_time_ms"] for p in online if p["completion_time_ms"] is not None),
        default=0.0,
    )
    mean_comp_ms = (
        statistics.mean(
            p["completion_time_ms"] for p in online if p["completion_time_ms"] is not None
        )
        if online
        else 0.0
    )
    mean_p2p = (
        statistics.mean(p["p2p_transfer_ratio"] for p in online) if online else 0.0
    )
    mean_dup_cnt = (
        statistics.mean(p["duplicate_chunk_count"] for p in online) if online else 0.0
    )
    max_dup_pct = max((p["duplicate_rate_pct"] for p in online), default=0.0)
    mean_sig = (
        statistics.mean(p["signaling_overhead"] for p in online) if online else 0.0
    )
    mean_rtt = (
        statistics.mean(p["mean_rtt_per_peer"] for p in online) if online else 0.0
    )
    corrupt_total = sum(p.get("corrupt_chunks", 0) for p in peer_stats)
    all_verified = all(p.get("verified") for p in online) and len(online) == expected_clients

    return {
        "scenario": name,
        "run_idx": run_idx,
        "seed": seed,
        "all_verified": all_verified,
        "corrupt_total": corrupt_total,
        "max_completion_time_ms": round(max_comp_ms, 2),
        "mean_completion_time_ms": round(mean_comp_ms, 2),
        "p2p_transfer_ratio": round(mean_p2p, 4),
        "duplicate_chunk_count": round(mean_dup_cnt, 2),
        "max_duplicate_rate_pct": round(max_dup_pct, 2),
        "signaling_overhead": round(mean_sig, 4),
        "mean_rtt_per_peer": round(mean_rtt, 2),
        "unimpaired_p2p_share": round(unimpaired_share, 4),
        "server_chunks_served": server_stats.get("chunks_served", 0),
        "server_bytes_served": server_stats.get("bytes_served", 0),
        "server_achieved_kbps": server_stats.get("achieved_kbps", 0.0),
        "server": server_stats,
        "peers": peer_stats,
    }


def _mmx(values: list[float]) -> tuple[float, float, float]:
    return (
        round(min(values), 3),
        round(statistics.median(values), 3),
        round(max(values), 3),
    )


def summarize_scenario(name: str, trials: list[dict]) -> dict:
    comp = _mmx([t["max_completion_time_ms"] for t in trials])
    p2p = _mmx([t["p2p_transfer_ratio"] * 100.0 for t in trials])
    dups = _mmx([t["duplicate_chunk_count"] for t in trials])
    dup_pct = _mmx([t["max_duplicate_rate_pct"] for t in trials])
    sig = _mmx([t["signaling_overhead"] for t in trials])
    rtt = _mmx([t["mean_rtt_per_peer"] for t in trials])
    kbps = _mmx([t["server_achieved_kbps"] for t in trials])
    unimp = _mmx([t["unimpaired_p2p_share"] * 100.0 for t in trials])
    all_ok = all(t["all_verified"] and t["corrupt_total"] == 0 for t in trials)

    if name == "baseline":
        passed = all_ok and comp[1] < 5000.0 and kbps[2] <= 50.0
    elif name == "moderate_loss":
        passed = all_ok and dup_pct[1] <= 2.0
    elif name == "asymmetric_delay":
        passed = all_ok and unimp[1] > 75.0
    elif name == "peer_churn":
        passed = all_ok
    else:
        passed = all_ok

    return {
        "scenario": name,
        "runs": len(trials),
        "passed": passed,
        "completion_ms_min": comp[0],
        "completion_ms_median": comp[1],
        "completion_ms_max": comp[2],
        "p2p_pct_min": p2p[0],
        "p2p_pct_median": p2p[1],
        "p2p_pct_max": p2p[2],
        "dups_min": dups[0],
        "dups_median": dups[1],
        "dups_max": dups[2],
        "dup_pct_median": dup_pct[1],
        "signaling_min": sig[0],
        "signaling_median": sig[1],
        "signaling_max": sig[2],
        "rtt_ms_min": rtt[0],
        "rtt_ms_median": rtt[1],
        "rtt_ms_max": rtt[2],
        "server_kbps_median": kbps[1],
        "server_kbps_max": kbps[2],
        "unimpaired_p2p_pct_min": unimp[0],
        "unimpaired_p2p_pct_median": unimp[1],
        "unimpaired_p2p_pct_max": unimp[2],
    }


def write_csvs(all_trials: list[dict], summaries: list[dict]) -> None:
    logs_dir = ROOT / "logs"
    logs_dir.mkdir(parents=True, exist_ok=True)

    raw_path = logs_dir / "raw_runs.csv"
    raw_fields = [
        "scenario",
        "run_idx",
        "seed",
        "peer_id",
        "completed",
        "verified",
        "churned",
        "chunks_received",
        "completion_time_ms",
        "chunks_from_peers",
        "chunks_from_server",
        "chunks_served_to_peers",
        "p2p_transfer_ratio",
        "duplicate_chunk_count",
        "duplicate_rate_pct",
        "corrupt_chunks",
        "signaling_bytes",
        "chunk_data_bytes",
        "signaling_overhead",
        "mean_rtt_per_peer",
        "timeouts",
        "server_chunks_served",
        "server_achieved_kbps",
    ]
    with raw_path.open("w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=raw_fields)
        w.writeheader()
        for t in all_trials:
            for p in t["peers"]:
                w.writerow(
                    {
                        "scenario": t["scenario"],
                        "run_idx": t["run_idx"],
                        "seed": t["seed"],
                        "peer_id": p["peer_id"],
                        "completed": p["completed"],
                        "verified": p["verified"],
                        "churned": p["churned"],
                        "chunks_received": p["chunks_received"],
                        "completion_time_ms": p["completion_time_ms"] or "",
                        "chunks_from_peers": p["chunks_from_peers"],
                        "chunks_from_server": p["chunks_from_server"],
                        "chunks_served_to_peers": p["chunks_served_to_peers"],
                        "p2p_transfer_ratio": p["p2p_transfer_ratio"],
                        "duplicate_chunk_count": p["duplicate_chunk_count"],
                        "duplicate_rate_pct": p["duplicate_rate_pct"],
                        "corrupt_chunks": p["corrupt_chunks"],
                        "signaling_bytes": p["signaling_bytes"],
                        "chunk_data_bytes": p["chunk_data_bytes"],
                        "signaling_overhead": p["signaling_overhead"],
                        "mean_rtt_per_peer": p["mean_rtt_per_peer"],
                        "timeouts": p["timeouts"],
                        "server_chunks_served": t["server_chunks_served"],
                        "server_achieved_kbps": t["server_achieved_kbps"],
                    }
                )

    sum_path = logs_dir / "summary_stats.csv"
    with sum_path.open("w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=list(summaries[0].keys()))
        w.writeheader()
        for s in summaries:
            w.writerow(s)

    print(f"\nSaved raw runs to {raw_path}")
    print(f"Saved min/median/max summary to {sum_path}")


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Run reproducible real-UDP P2P-CASP experiments."
    )
    parser.add_argument(
        "--scenario", choices=["all", *SCENARIOS.keys()], default="baseline"
    )
    parser.add_argument("--repeats", type=int, default=1)
    parser.add_argument("--peers", type=int, default=4)
    parser.add_argument("--chunks", type=int, default=TOTAL_CHUNKS)
    parser.add_argument("--chunk-size", type=int, default=DEFAULT_CHUNK_DATA_SIZE)
    parser.add_argument("--rate-kbps", type=float, default=50.0)
    parser.add_argument("--port", type=int, default=50000)
    parser.add_argument("--max-runtime", type=float, default=30.0)
    args = parser.parse_args()

    names = list(SCENARIOS.keys()) if args.scenario == "all" else [args.scenario]
    all_trials: list[dict] = []
    summaries: list[dict] = []

    for s_idx, name in enumerate(names):
        print(f"\n================ Scenario: {name} ({args.repeats} runs) ================")
        trials: list[dict] = []
        for r in range(1, args.repeats + 1):
            port = args.port + s_idx * 100 + (r - 1) * 10
            res = run_udp_trial(
                name=name,
                run_idx=r,
                num_peers=args.peers,
                num_chunks=args.chunks,
                chunk_size=args.chunk_size,
                rate_kbps=args.rate_kbps,
                base_port=port,
                max_runtime=args.max_runtime,
            )
            trials.append(res)
            all_trials.append(res)
            print(
                f"  Run {r} (seed={res['seed']}): verified={res['all_verified']} | "
                f"max_time={res['max_completion_time_ms']:.1f}ms | "
                f"p2p={res['p2p_transfer_ratio']:.1%} | "
                f"dups={res['duplicate_chunk_count']:.1f} ({res['max_duplicate_rate_pct']:.2f}%) | "
                f"sig_ovhd={res['signaling_overhead']:.2f} | "
                f"rtt={res['mean_rtt_per_peer']:.1f}ms | "
                f"srv={res['server_achieved_kbps']:.1f}kbps | "
                f"p34_share={res['unimpaired_p2p_share']:.1%}"
            )

        summary = summarize_scenario(name, trials)
        summaries.append(summary)
        status = "PASS" if summary["passed"] else "FAIL"
        print(
            f"  --> [{status}] Median time={summary['completion_ms_median']} ms "
            f"(min={summary['completion_ms_min']}, max={summary['completion_ms_max']}) | "
            f"P2P={summary['p2p_pct_median']}% | "
            f"Dup%={summary['dup_pct_median']}% | "
            f"P3+P4 share={summary['unimpaired_p2p_pct_median']}% | "
            f"Srv kbps max={summary['server_kbps_max']}"
        )

    write_csvs(all_trials, summaries)


if __name__ == "__main__":
    main()
