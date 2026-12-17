"""Multi-Peer Real-UDP Swarm Launcher & Experiment Runner (run_swarm.py).

Spawns 1 real UDP server (127.0.0.1:50000) and N real UDP peer processes
(127.0.0.1:50001..5000N) so all P2P-CASP traffic travels over real OS loopback
UDP sockets and can be inspected live in Wireshark with:
    udp.port >= 50000 and udp.port <= 50004

Scenarios:
  - baseline         : 0% loss, 50 kbps server throttle, 4 peers
  - moderate_loss    : 5% packet loss across server and peers
  - asymmetric_delay : Peer 4 has +120 ms delay to verify lowest-RTT selection
  - peer_churn       : Peer 2 disconnects at t=1.5s to verify 500 ms failover

Usage:
  python run_swarm.py --scenario baseline
  python run_swarm.py --scenario all
"""

from __future__ import annotations

import argparse
import csv
import json
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent

SCENARIOS = {
    "baseline": {
        "drop_rate": 0.0,
        "slow_peer_id": None,
        "slow_delay_ms": 0.0,
        "churn_peer_id": None,
        "churn_after_sec": 0.0,
    },
    "moderate_loss": {
        "drop_rate": 0.05,
        "slow_peer_id": None,
        "slow_delay_ms": 0.0,
        "churn_peer_id": None,
        "churn_after_sec": 0.0,
    },
    "asymmetric_delay": {
        "drop_rate": 0.0,
        "slow_peer_id": 4,
        "slow_delay_ms": 120.0,
        "churn_peer_id": None,
        "churn_after_sec": 0.0,
    },
    "peer_churn": {
        "drop_rate": 0.0,
        "slow_peer_id": None,
        "slow_delay_ms": 0.0,
        "churn_peer_id": 2,
        "churn_after_sec": 1.5,
    },
}


def run_udp_scenario(
    name: str,
    num_peers: int = 4,
    num_chunks: int = 256,
    chunk_size: int = 128,
    rate_kbps: float = 50.0,
    base_port: int = 50000,
    max_runtime: float = 45.0,
) -> dict:
    cfg = SCENARIOS[name]
    log_dir = ROOT / "logs" / name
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
    ]

    print(f"\n================ Running Real-UDP Scenario: {name} ================")
    print(f"Wireshark filter: udp.port >= {base_port} and udp.port <= {base_port + num_peers}")

    procs: list[subprocess.Popen] = []
    peer_stat_paths: list[Path] = []

    try:
        server_proc = subprocess.Popen(server_cmd)
        procs.append(server_proc)
        time.sleep(0.35)  # Allow server socket to bind before peers join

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
            ]
            if cfg["slow_peer_id"] == pid:
                peer_cmd.extend(["--extra-delay-ms", str(cfg["slow_delay_ms"])])
            if churn_peer == pid:
                peer_cmd.extend(["--churn-after", str(cfg["churn_after_sec"])])

            procs.append(subprocess.Popen(peer_cmd))

        # Wait for all peer processes and server to finish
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

    print(f"\n--- Summary: {name} ---")
    for ps in peer_stats:
        status = (
            "CHURNED"
            if ps.get("churned")
            else ("VERIFIED" if ps.get("verified") else "INCOMPLETE")
        )
        t_ms = ps.get("completion_time_ms")
        t_str = f"{t_ms:.1f} ms" if t_ms is not None else "N/A"
        print(
            f"  Peer {ps['peer_id']} [{status:10s}] | "
            f"chunks={ps['chunks_received']:3d}/{ps['total_chunks']} | "
            f"time={t_str:>9s} | "
            f"p2p={ps['p2p_offload_ratio']:6.2%} | "
            f"srv={ps['chunks_from_server']:3d} | "
            f"served={ps['chunks_served_to_peers']:3d} | "
            f"dups={ps['duplicate_chunks']:2d} | "
            f"timeouts={ps['timeouts']:2d}"
        )
    if server_stats:
        print(
            f"  Server: served={server_stats.get('chunks_served')} chunks "
            f"({server_stats.get('bytes_served')} B), "
            f"throttled={server_stats.get('throttled_requests')}, "
            f"verified={server_stats.get('verified_peers')}"
        )

    return {"scenario": name, "server": server_stats, "peers": peer_stats}


def write_summary_csv(all_results: list[dict], out_path: Path) -> None:
    out_path.parent.mkdir(parents=True, exist_ok=True)
    fieldnames = [
        "scenario",
        "peer_id",
        "completed",
        "verified",
        "churned",
        "chunks_received",
        "total_chunks",
        "completion_time_ms",
        "chunks_from_peers",
        "chunks_from_server",
        "chunks_served_to_peers",
        "p2p_offload_ratio",
        "duplicate_chunks",
        "corrupt_chunks",
        "timeouts",
        "server_chunks_served",
        "server_bytes_served",
    ]
    with out_path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=fieldnames)
        writer.writeheader()
        for res in all_results:
            srv = res.get("server", {})
            for ps in res.get("peers", []):
                writer.writerow(
                    {
                        "scenario": res["scenario"],
                        "peer_id": ps.get("peer_id"),
                        "completed": ps.get("completed"),
                        "verified": ps.get("verified"),
                        "churned": ps.get("churned"),
                        "chunks_received": ps.get("chunks_received"),
                        "total_chunks": ps.get("total_chunks"),
                        "completion_time_ms": ps.get("completion_time_ms", ""),
                        "chunks_from_peers": ps.get("chunks_from_peers"),
                        "chunks_from_server": ps.get("chunks_from_server"),
                        "chunks_served_to_peers": ps.get("chunks_served_to_peers"),
                        "p2p_offload_ratio": ps.get("p2p_offload_ratio"),
                        "duplicate_chunks": ps.get("duplicate_chunks"),
                        "corrupt_chunks": ps.get("corrupt_chunks"),
                        "timeouts": ps.get("timeouts"),
                        "server_chunks_served": srv.get("chunks_served", ""),
                        "server_bytes_served": srv.get("bytes_served", ""),
                    }
                )


def main() -> None:
    parser = argparse.ArgumentParser(description="Run real-UDP P2P-CASP swarm experiments.")
    parser.add_argument(
        "--scenario",
        choices=["all", *SCENARIOS.keys()],
        default="baseline",
    )
    parser.add_argument("--peers", type=int, default=4)
    parser.add_argument("--chunks", type=int, default=256)
    parser.add_argument("--chunk-size", type=int, default=128)
    parser.add_argument("--rate-kbps", type=float, default=50.0)
    parser.add_argument("--port", type=int, default=50000)
    parser.add_argument("--max-runtime", type=float, default=45.0)
    args = parser.parse_args()

    names = list(SCENARIOS.keys()) if args.scenario == "all" else [args.scenario]
    results: list[dict] = []
    for idx, name in enumerate(names):
        res = run_udp_scenario(
            name=name,
            num_peers=args.peers,
            num_chunks=args.chunks,
            chunk_size=args.chunk_size,
            rate_kbps=args.rate_kbps,
            base_port=args.port + idx * 20,
            max_runtime=args.max_runtime,
        )
        results.append(res)

    summary_csv = ROOT / "logs" / "experiment_summary.csv"
    write_summary_csv(results, summary_csv)
    print(f"\nSaved experiment summary to {summary_csv}")


if __name__ == "__main__":
    main()
