"""Capture real loopback .pcap traces (2 runs per scenario = 8 .pcap files) using tshark."""

from __future__ import annotations

import shutil
import subprocess
import sys
import time
from pathlib import Path

from run_swarm import SCENARIOS, run_udp_trial

ROOT = Path(__file__).resolve().parent
PCAP_DIR = ROOT / "pcaps"
TSHARK = shutil.which("tshark") or r"C:\Program Files\Wireshark\tshark.exe"


def find_loopback_iface() -> str:
    out = subprocess.check_output([TSHARK, "-D"], text=True, stderr=subprocess.STDOUT)
    for line in out.splitlines():
        if "Loopback" in line or "loopback" in line:
            return line.split(".", 1)[0].strip()
    return "lo"


def count_packets(pcap_path: Path) -> int:
    out = subprocess.check_output(
        [TSHARK, "-r", str(pcap_path), "-T", "fields", "-e", "frame.number"],
        text=True,
        stderr=subprocess.DEVNULL,
    )
    return len([ln for ln in out.splitlines() if ln.strip()])


def main() -> None:
    if not Path(TSHARK).exists():
        print(f"ERROR: tshark not found at {TSHARK}", file=sys.stderr)
        sys.exit(1)

    PCAP_DIR.mkdir(parents=True, exist_ok=True)
    iface = find_loopback_iface()
    print(f"Using tshark interface #{iface} ({TSHARK})")

    for s_idx, name in enumerate(SCENARIOS.keys()):
        for run_idx in (1, 2):
            base_port = 50000 + s_idx * 100 + (run_idx - 1) * 10
            pcap_file = PCAP_DIR / f"{name}_run{run_idx}.pcap"
            bpf = f"udp portrange {base_port}-{base_port + 4}"

            tshark_proc = subprocess.Popen(
                [TSHARK, "-i", iface, "-f", bpf, "-F", "pcap", "-w", str(pcap_file)],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
            time.sleep(0.8)  # Let Npcap initialize before traffic starts
            try:
                res = run_udp_trial(
                    name=name,
                    run_idx=run_idx,
                    base_port=base_port,
                    max_runtime=30.0,
                )
                time.sleep(0.5)
            finally:
                tshark_proc.terminate()
                try:
                    tshark_proc.wait(timeout=5.0)
                except subprocess.TimeoutExpired:
                    tshark_proc.kill()

            pkts = count_packets(pcap_file) if pcap_file.exists() else 0
            size_kb = (pcap_file.stat().st_size / 1024.0) if pcap_file.exists() else 0.0
            print(
                f"  [PCAP] {pcap_file.name:28s} | {pkts:5d} pkts | {size_kb:6.1f} KB | "
                f"verified={res['all_verified']} | time={res['max_completion_time_ms']:.1f}ms | "
                f"p2p={res['p2p_transfer_ratio']:.1%}"
            )


if __name__ == "__main__":
    main()
