"""P2P-CASP Experiment Runner & CSV Metric Logger (Zero-Socket Simulation).

Runs the four core CSE361 evaluation scenarios over ManualNetwork:
  1. baseline         - 0% packet loss, symmetric peer links
  2. moderate_loss    - 5% random packet loss
  3. asymmetric_delay - Peer 4 has high link delay (120 ms) to test RTT selection
  4. peer_churn       - Peer 2 disconnects mid-transfer (t=600 ms) to test 500 ms failover

Usage:
  python run_experiment.py
  python run_experiment.py --scenario moderate_loss
  python run_experiment.py --csv results/metrics.csv
"""

from __future__ import annotations

import argparse
import csv
from dataclasses import dataclass
from pathlib import Path

from client import CASPPeer
from network import ManualNetwork
from server import CASPServer
from utilities import SERVER_ID, TOTAL_CHUNKS


@dataclass
class ScenarioResult:
    scenario: str
    loss_rate: float
    server_kbps: float
    server_chunks_served: int
    server_bytes_served: int
    server_throttled: int
    total_packets_sent: int
    total_packets_dropped: int
    verified_peers: list[int]
    online_peer_ids: list[int]
    peers: list[CASPPeer]


def _configure_topology(net: ManualNetwork, num_peers: int, asymmetric: bool) -> None:
    for pid in range(1, num_peers + 1):
        net.set_latency(SERVER_ID, pid, 20.0)
    for a in range(1, num_peers + 1):
        for b in range(a + 1, num_peers + 1):
            if asymmetric and (a == num_peers or b == num_peers):
                # High asymmetric delay involving the last peer
                net.set_latency(a, b, 120.0, bidirectional=False)
                net.set_latency(b, a, 25.0, bidirectional=False)
            else:
                net.set_latency(a, b, 5.0 + (a + b))


def run_scenario(
    name: str,
    loss_rate: float = 0.0,
    asymmetric: bool = False,
    churn_peer_id: int | None = None,
    churn_at_ms: float = 600.0,
    num_peers: int = 4,
    max_kbps: float = 50.0,
    max_sim_ms: float = 30000.0,
    tick_ms: float = 5.0,
    seed: int = 42,
) -> ScenarioResult:
    net = ManualNetwork(loss_rate=loss_rate, seed=seed)
    server = CASPServer(net, max_kbps=max_kbps)
    peers = [CASPPeer(pid, net, peer_count_hint=num_peers) for pid in range(1, num_peers + 1)]
    _configure_topology(net, num_peers=num_peers, asymmetric=asymmetric)

    for peer in peers:
        peer.join_swarm()

    churn_triggered = False
    online_peer_ids = [p.peer_id for p in peers if p.peer_id != churn_peer_id]

    while net.now_ms < max_sim_ms:
        if churn_peer_id is not None and not churn_triggered and net.now_ms >= churn_at_ms:
            net.set_offline(churn_peer_id, True)
            churn_triggered = True

        server.step()
        for peer in peers:
            peer.step()

        expected_verified = set(online_peer_ids) if churn_triggered else {p.peer_id for p in peers}
        if expected_verified.issubset(server.verified_peers):
            break

        net.advance(tick_ms)

    return ScenarioResult(
        scenario=name,
        loss_rate=loss_rate,
        server_kbps=max_kbps,
        server_chunks_served=server.chunks_served,
        server_bytes_served=server.bytes_served,
        server_throttled=server.throttled_requests,
        total_packets_sent=net.packets_sent,
        total_packets_dropped=net.packets_dropped,
        verified_peers=sorted(server.verified_peers),
        online_peer_ids=online_peer_ids,
        peers=peers,
    )


def print_result(result: ScenarioResult) -> None:
    print(f"\n=== P2P-CASP Scenario: {result.scenario} (loss={result.loss_rate * 100:.0f}%) ===")
    for p in result.peers:
        p2p_ratio = p.chunks_from_peers / TOTAL_CHUNKS
        status = "OFFLINE" if p.peer_id not in result.online_peer_ids else (
            "COMPLETE" if p.completed else "INCOMPLETE"
        )
        time_str = f"{p.completion_time_ms:.0f} ms" if p.completion_time_ms is not None else "N/A"
        print(
            f"  Peer {p.peer_id} [{status:10s}] | "
            f"chunks={len(p.chunks):3d}/{TOTAL_CHUNKS} | "
            f"time={time_str:>8s} | "
            f"p2p_ratio={p2p_ratio:6.2%} | "
            f"from_srv={p.chunks_from_server:3d} | "
            f"dups={p.duplicate_chunks:2d} | "
            f"timeouts={p.timeouts:2d}"
        )
    print(
        f"  Server: chunks_served={result.server_chunks_served}, "
        f"bytes_served={result.server_bytes_served} B, "
        f"throttled={result.server_throttled}, "
        f"verified_peers={result.verified_peers}"
    )


def write_csv(results: list[ScenarioResult], csv_path: Path) -> None:
    csv_path.parent.mkdir(parents=True, exist_ok=True)
    fieldnames = [
        "scenario",
        "loss_rate",
        "peer_id",
        "online",
        "completed",
        "verified",
        "chunks_received",
        "completion_time_ms",
        "chunks_from_peers",
        "chunks_from_server",
        "p2p_offload_ratio",
        "duplicate_chunks",
        "timeouts",
        "server_chunks_served",
        "server_bytes_served",
    ]
    with csv_path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=fieldnames)
        writer.writeheader()
        for res in results:
            for p in res.peers:
                writer.writerow(
                    {
                        "scenario": res.scenario,
                        "loss_rate": res.loss_rate,
                        "peer_id": p.peer_id,
                        "online": p.peer_id in res.online_peer_ids,
                        "completed": p.completed,
                        "verified": p.peer_id in res.verified_peers,
                        "chunks_received": len(p.chunks),
                        "completion_time_ms": (
                            f"{p.completion_time_ms:.1f}"
                            if p.completion_time_ms is not None
                            else ""
                        ),
                        "chunks_from_peers": p.chunks_from_peers,
                        "chunks_from_server": p.chunks_from_server,
                        "p2p_offload_ratio": f"{p.chunks_from_peers / TOTAL_CHUNKS:.4f}",
                        "duplicate_chunks": p.duplicate_chunks,
                        "timeouts": p.timeouts,
                        "server_chunks_served": res.server_chunks_served,
                        "server_bytes_served": res.server_bytes_served,
                    }
                )


SCENARIOS = {
    "baseline": {"loss_rate": 0.0},
    "moderate_loss": {"loss_rate": 0.05},
    "asymmetric_delay": {"loss_rate": 0.0, "asymmetric": True},
    "peer_churn": {"loss_rate": 0.0, "churn_peer_id": 2, "churn_at_ms": 600.0},
}


def main() -> None:
    parser = argparse.ArgumentParser(description="Run P2P-CASP manual network experiments.")
    parser.add_argument(
        "--scenario",
        choices=["all", *SCENARIOS.keys()],
        default="all",
        help="Which scenario to execute (default: all).",
    )
    parser.add_argument(
        "--csv",
        type=Path,
        default=Path("results/metrics.csv"),
        help="Output path for CSV metrics (default: results/metrics.csv).",
    )
    args = parser.parse_args()

    selected = list(SCENARIOS.keys()) if args.scenario == "all" else [args.scenario]
    results: list[ScenarioResult] = []
    for name in selected:
        res = run_scenario(name, **SCENARIOS[name])
        print_result(res)
        results.append(res)

    write_csv(results, args.csv)
    print(f"\nSaved metrics to {args.csv}")


if __name__ == "__main__":
    main()
