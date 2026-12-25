# P2P-CASP — Decentralized Cartographer (CSE361 Project 1)

A complete, cross-platform, real-UDP implementation of **P2P-CASP (Peer-to-Peer Content-Addressable Chunk Streaming Protocol)** built using strictly Python standard libraries (`socket`, `struct`, `hashlib`, `csv`, `time`, `heapq`).

## Repository Contents (Phases 1, 2 & 3 Complete)

| File / Folder | Description |
| --- | --- |
| `packet_utils.py` | 14-byte `!2sBBHHHHH` binary header (`b"CN"` magic), 32-byte chunk bitmaps, binary `PEER_LIST` (`!H4sH`), SHA-256 chunk verification, CSV `PacketLogger` |
| `custom_udp_server.py` | Real UDP bootstrap tracker, bounded **50 kbps** paced initial seeder, authoritative SHA-256 `MAP_COMPLETE` verifier (`127.0.0.1:50000`) |
| `custom_udp_client.py` | Real UDP peer (`127.0.0.1:50001..50004`): `JOIN`, EWMA RTT + loss-aware peer selection, 32-byte bitmap gossip, `W=4` pull window, `500 ms` TTL failover, dead-peer bitmap pruning, duplicate suppression |
| `run_swarm.py` | Automated cross-platform 5-run experiment harness (deterministic seeds `2126..2526`) outputting `logs/raw_runs.csv` & `logs/summary_stats.csv` |
| `run_experiments.sh` | Linux / WSL2 `tc qdisc netem` + `tcpdump` `.pcap` automation script |
| `plot_results.py` | Reproducible Matplotlib script regenerating all 4 figures in `plots/` from CSV data |
| `tests/test_packet_utils.py` | Unit tests & live 2-peer real-UDP loopback integration test (`6/6 OK`) |
| `pcaps/` | 8 real loopback Wireshark captures (`2 runs x 4 scenarios`) |
| `plots/` | 4 publication-grade 300-DPI PNG figures generated directly from `logs/*.csv` |
| `logs/raw_runs.csv`, `logs/summary_stats.csv` | Full 20-run measurement data & min/median/max statistics |
| `P2P-CASP_Phase2_MiniRFC.pdf` | 8-page Final Mini-RFC (Sections 1–9 + Appendix A) |
| `P2P-CASP_Phase3_Technical_Report.pdf` | 7-page Phase 3 Technical Report (methodology, embedded plots, PCAP analysis, variance & limitations) |
| `P2P-CASP_Presentation.pptx` | 10-slide Phase 3 Presentation Deck (with speaker notes) |
| `README.txt` | Quick-start guide and demo video link placeholder for LMS submission |

## Environment & Requirements

- **Cross-platform:** Verified on Windows 11 and compatible unchanged on Linux / WSL2.
- **Core protocol runtime:** Python 3.9+ (verified on Python 3.12.10), **standard library only** (zero external networking libraries).
- **Plot regeneration only:** `matplotlib`, `pandas`, `numpy`.
- **Packet capture:** Wireshark / `tshark` (Windows) or `tcpdump` + `iproute2` (`tc netem`) on Linux/WSL2.

## Quick Start

### 1. Run Unit & Real-UDP Loopback Tests
```bash
python -m unittest discover -s tests -v
```

### 2. Reproduce All 4 Scenarios × 5 Seeded Runs (20 Runs)
```bash
python run_swarm.py --scenario all --repeats 5
python plot_results.py
```

### 3. Capture `.pcap` Traces Manually in Wireshark
1. Open **Wireshark** and start capturing on the **Adapter for loopback traffic capture** (`lo` on Linux).
2. Run a scenario in your terminal (e.g., `python run_swarm.py --scenario baseline`).
3. Stop capture, apply display filter `udp.port >= 50000`, and save as `.pcap` under `pcaps/`.

### 4. Linux / WSL2 `tc qdisc netem` Commands & Script
Automated runner (applies `tc netem`, runs swarm, records `.pcap`, cleans up `tc` on exit):
```bash
chmod +x run_experiments.sh
sudo ./run_experiments.sh all 5
```

Manual `tc netem` commands (loopback interface `lo`):
```bash
# Moderate Loss (5% packet loss)
sudo tc qdisc add dev lo root netem loss 5%

# Asymmetric Delay (100ms +- 20ms jitter on Clients 1 & 2, ports 50001-50002)
sudo tc qdisc add dev lo root handle 1: prio
sudo tc qdisc add dev lo parent 1:3 handle 30: netem delay 100ms 20ms
sudo tc filter add dev lo protocol ip parent 1:0 prio 3 u32 match ip sport 50001 0xffff flowid 1:3
sudo tc filter add dev lo protocol ip parent 1:0 prio 3 u32 match ip sport 50002 0xffff flowid 1:3

# Remove qdisc after each test
sudo tc qdisc del dev lo root
```

## Phase 2 / 3 Verification Summary (5 Runs per Scenario)

| Scenario | Completion Time (min / med / max) | P2P Ratio (med) | Dups % (med) | Acceptance Criterion | Status |
| --- | --- | --- | --- | --- | --- |
| **Baseline (LAN)** | `4516 / 4625 / 4843 ms` | `72.6%` | `0.0%` | `< 5 s` & Server `<= 50 kbps` (max `16.3 kbps`) | **PASS (5/5)** |
| **Moderate Loss (5%)** | `5203 / 6578 / 7656 ms` | `63.2%` | `0.0%` | `0` corruption & Dups `<= 2%` | **PASS (5/5)** |
| **Asymmetric Delay** | `7079 / 7313 / 9343 ms` | `64.0%` | `0.0%` | Unimpaired P3+P4 `> 75%` (`89.5 / 93.6 / 95.0%`) | **PASS (5/5)** |
| **Peer Churn** | `4844 / 5281 / 5812 ms` | `62.0%` | `0.0%` | Detect timeout, prune bitmap, no deadlock | **PASS (5/5)** |

## Inspecting `.pcap` Captures in Wireshark
Open any file in `pcaps/` (e.g., `pcaps/moderate_loss_run1.pcap`) and apply `udp.port >= 50000` (or inspect Frames **#116**, **#384**, and **#387** in `moderate_loss_run1.pcap` to see a live `500 ms` TTL timeout failover from Peer 1 to Peer 2 and SHA-256 recovery).
