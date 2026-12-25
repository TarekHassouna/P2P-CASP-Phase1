"""Run the 4 CSE361 P2P-CASP UDP test scenarios and save CSV stats."""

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
    "baseline":         {"drop_rate": 0.0,  "slow_peers": [],     "delay_ms": 0.0,   "jitter_ms": 0.0,  "churn_peer": None, "churn_pct": 0.0},
    "moderate_loss":    {"drop_rate": 0.05, "slow_peers": [],     "delay_ms": 0.0,   "jitter_ms": 0.0,  "churn_peer": None, "churn_pct": 0.0},
    "asymmetric_delay": {"drop_rate": 0.0,  "slow_peers": [1, 2], "delay_ms": 100.0, "jitter_ms": 20.0, "churn_peer": None, "churn_pct": 0.0},
    "peer_churn":       {"drop_rate": 0.0,  "slow_peers": [],     "delay_ms": 0.0,   "jitter_ms": 0.0,  "churn_peer": 2,    "churn_pct": 0.50},
}

RAW_FIELDS = [
    "scenario", "run_idx", "seed", "peer_id", "completed", "verified", "churned",
    "chunks_received", "completion_time_ms", "chunks_from_peers", "chunks_from_server",
    "chunks_served_to_peers", "p2p_transfer_ratio", "duplicate_chunk_count",
    "duplicate_rate_pct", "corrupt_chunks", "signaling_bytes", "chunk_data_bytes",
    "signaling_overhead", "mean_rtt_per_peer", "timeouts",
    "server_chunks_served", "server_achieved_kbps",
]


def run_udp_trial(name, run_idx, num_peers=4, num_chunks=TOTAL_CHUNKS, chunk_size=DEFAULT_CHUNK_DATA_SIZE,
                  rate_kbps=50.0, base_port=50000, max_runtime=30.0, base_seed=2026):
    cfg = SCENARIOS[name]
    seed = base_seed + run_idx * 100
    log_dir = ROOT / "logs" / name / f"run_{run_idx}_seed_{seed}"
    log_dir.mkdir(parents=True, exist_ok=True)

    churn_peer = cfg["churn_peer"]
    expected = num_peers - 1 if churn_peer is not None else num_peers
    srv_stats_path = log_dir / "server_stats.json"

    # Launch 1 UDP server + N UDP peers as real OS processes
    server_cmd = [
        sys.executable, str(ROOT / "custom_udp_server.py"),
        "--host", "127.0.0.1", "--port", str(base_port),
        "--chunks", str(num_chunks), "--chunk-size", str(chunk_size),
        "--rate-kbps", str(rate_kbps), "--expected-clients", str(expected),
        "--drop-rate", str(cfg["drop_rate"]), "--log-dir", str(log_dir),
        "--stats-out", str(srv_stats_path), "--max-runtime", str(max_runtime), "--seed", str(seed),
    ]

    procs, peer_stat_paths = [], []
    try:
        procs.append(subprocess.Popen(server_cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL))
        time.sleep(0.25)

        for pid in range(1, num_peers + 1):
            p_stats = log_dir / f"peer_{pid}_stats.json"
            peer_stat_paths.append(p_stats)
            cmd = [
                sys.executable, str(ROOT / "custom_udp_client.py"),
                "--id", str(pid), "--port", str(base_port + pid), "--server-port", str(base_port),
                "--chunks", str(num_chunks), "--chunk-size", str(chunk_size),
                "--peer-count-hint", str(num_peers), "--drop-rate", str(cfg["drop_rate"]),
                "--log-dir", str(log_dir), "--stats-out", str(p_stats),
                "--max-runtime", str(max_runtime), "--seed", str(seed),
            ]
            if pid in cfg["slow_peers"]:
                cmd += ["--extra-delay-ms", str(cfg["delay_ms"]), "--extra-jitter-ms", str(cfg["jitter_ms"])]
            if churn_peer == pid:
                cmd += ["--churn-at-pct", str(cfg["churn_pct"])]
            procs.append(subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL))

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

    srv = json.loads(srv_stats_path.read_text(encoding="utf-8")) if srv_stats_path.exists() else {}
    peers = [json.loads(p.read_text(encoding="utf-8")) for p in peer_stat_paths if p.exists()]
    online = [p for p in peers if not p.get("churned")]

    total_served = sum(p.get("chunks_served_to_peers", 0) for p in peers)
    p34_served = sum(p.get("chunks_served_to_peers", 0) for p in peers if p["peer_id"] in (3, 4))
    comp_times = [p["completion_time_ms"] for p in online if p["completion_time_ms"] is not None]

    return {
        "scenario": name,
        "run_idx": run_idx,
        "seed": seed,
        "all_verified": len(online) == expected and all(p.get("verified") for p in online),
        "corrupt_total": sum(p.get("corrupt_chunks", 0) for p in peers),
        "max_completion_time_ms": round(max(comp_times, default=0.0), 2),
        "mean_completion_time_ms": round(statistics.mean(comp_times), 2) if comp_times else 0.0,
        "p2p_transfer_ratio": round(statistics.mean(p["p2p_transfer_ratio"] for p in online), 4) if online else 0.0,
        "duplicate_chunk_count": round(statistics.mean(p["duplicate_chunk_count"] for p in online), 2) if online else 0.0,
        "max_duplicate_rate_pct": round(max((p["duplicate_rate_pct"] for p in online), default=0.0), 2),
        "signaling_overhead": round(statistics.mean(p["signaling_overhead"] for p in online), 4) if online else 0.0,
        "mean_rtt_per_peer": round(statistics.mean(p["mean_rtt_per_peer"] for p in online), 2) if online else 0.0,
        "unimpaired_p2p_share": round(p34_served / total_served, 4) if total_served else 0.0,
        "server_chunks_served": srv.get("chunks_served", 0),
        "server_bytes_served": srv.get("bytes_served", 0),
        "server_achieved_kbps": srv.get("achieved_kbps", 0.0),
        "server": srv,
        "peers": peers,
    }


def mmx(vals):
    return round(min(vals), 3), round(statistics.median(vals), 3), round(max(vals), 3)


def summarize_scenario(name, trials):
    comp = mmx([t["max_completion_time_ms"] for t in trials])
    p2p = mmx([t["p2p_transfer_ratio"] * 100.0 for t in trials])
    dups = mmx([t["duplicate_chunk_count"] for t in trials])
    dup_pct = mmx([t["max_duplicate_rate_pct"] for t in trials])
    sig = mmx([t["signaling_overhead"] for t in trials])
    rtt = mmx([t["mean_rtt_per_peer"] for t in trials])
    kbps = mmx([t["server_achieved_kbps"] for t in trials])
    unimp = mmx([t["unimpaired_p2p_share"] * 100.0 for t in trials])
    all_ok = all(t["all_verified"] and t["corrupt_total"] == 0 for t in trials)

    passed = {
        "baseline": all_ok and comp[1] < 5000.0 and kbps[2] <= 50.0,
        "moderate_loss": all_ok and dup_pct[1] <= 2.0,
        "asymmetric_delay": all_ok and unimp[1] > 75.0,
        "peer_churn": all_ok,
    }.get(name, all_ok)

    return {
        "scenario": name, "runs": len(trials), "passed": passed,
        "completion_ms_min": comp[0], "completion_ms_median": comp[1], "completion_ms_max": comp[2],
        "p2p_pct_min": p2p[0], "p2p_pct_median": p2p[1], "p2p_pct_max": p2p[2],
        "dups_min": dups[0], "dups_median": dups[1], "dups_max": dups[2],
        "dup_pct_median": dup_pct[1],
        "signaling_min": sig[0], "signaling_median": sig[1], "signaling_max": sig[2],
        "rtt_ms_min": rtt[0], "rtt_ms_median": rtt[1], "rtt_ms_max": rtt[2],
        "server_kbps_median": kbps[1], "server_kbps_max": kbps[2],
        "unimpaired_p2p_pct_min": unimp[0], "unimpaired_p2p_pct_median": unimp[1], "unimpaired_p2p_pct_max": unimp[2],
    }


def write_csvs(all_trials, summaries):
    logs_dir = ROOT / "logs"
    logs_dir.mkdir(parents=True, exist_ok=True)

    with (logs_dir / "raw_runs.csv").open("w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=RAW_FIELDS)
        w.writeheader()
        for t in all_trials:
            for p in t["peers"]:
                row = {k: p.get(k, "") for k in RAW_FIELDS}
                row.update({
                    "scenario": t["scenario"], "run_idx": t["run_idx"], "seed": t["seed"],
                    "completion_time_ms": p["completion_time_ms"] or "",
                    "server_chunks_served": t["server_chunks_served"],
                    "server_achieved_kbps": t["server_achieved_kbps"],
                })
                w.writerow(row)

    with (logs_dir / "summary_stats.csv").open("w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=list(summaries[0].keys()))
        w.writeheader()
        w.writerows(summaries)

    print(f"\nSaved CSVs to {logs_dir / 'raw_runs.csv'} and {logs_dir / 'summary_stats.csv'}")


def main():
    parser = argparse.ArgumentParser(description="Run reproducible P2P-CASP UDP experiments.")
    parser.add_argument("--scenario", choices=["all", *SCENARIOS.keys()], default="baseline")
    parser.add_argument("--repeats", type=int, default=1)
    parser.add_argument("--peers", type=int, default=4)
    parser.add_argument("--chunks", type=int, default=TOTAL_CHUNKS)
    parser.add_argument("--chunk-size", type=int, default=DEFAULT_CHUNK_DATA_SIZE)
    parser.add_argument("--rate-kbps", type=float, default=50.0)
    parser.add_argument("--port", type=int, default=50000)
    parser.add_argument("--max-runtime", type=float, default=30.0)
    args = parser.parse_args()

    names = list(SCENARIOS.keys()) if args.scenario == "all" else [args.scenario]
    all_trials, summaries = [], []

    for s_idx, name in enumerate(names):
        print(f"\n=== Scenario: {name} ({args.repeats} runs) ===")
        trials = []
        for r in range(1, args.repeats + 1):
            port = args.port + s_idx * 100 + (r - 1) * 10
            res = run_udp_trial(name, r, args.peers, args.chunks, args.chunk_size, args.rate_kbps, port, args.max_runtime)
            trials.append(res)
            all_trials.append(res)
            print(
                f"  Run {r} (seed={res['seed']}): ok={res['all_verified']} | "
                f"time={res['max_completion_time_ms']:.1f}ms | p2p={res['p2p_transfer_ratio']:.1%} | "
                f"dups={res['duplicate_chunk_count']:.1f} | srv={res['server_achieved_kbps']:.1f}kbps"
            )

        summary = summarize_scenario(name, trials)
        summaries.append(summary)
        tag = "PASS" if summary["passed"] else "FAIL"
        print(f"  --> [{tag}] median={summary['completion_ms_median']} ms | P2P={summary['p2p_pct_median']}%")

    write_csvs(all_trials, summaries)


if __name__ == "__main__":
    main()
