#!/usr/bin/env bash
# CSE361 Phase 2 Reproducible Linux/WSL2 Experiment Runner (run_experiments.sh)
# Uses tc qdisc netem + optional tcpdump (.pcap) capture on loopback (lo).
#
# Usage:
#   chmod +x run_experiments.sh
#   sudo ./run_experiments.sh all 5
#   sudo ./run_experiments.sh baseline 2

set -euo pipefail

SCENARIO="${1:-all}"
REPEATS="${2:-5}"
IFACE="${IFACE:-lo}"
PYTHON="${PYTHON:-python3}"

cleanup_netem() {
    sudo tc qdisc del dev "$IFACE" root 2>/dev/null || true
}
trap cleanup_netem EXIT

run_one() {
    local scen="$1"
    local run_id="$2"
    local seed=$((2026 + run_id * 100))
    local out_dir="logs/${scen}/netem_run_${run_id}_seed_${seed}"
    mkdir -p "$out_dir"

    cleanup_netem
    case "$scen" in
        baseline)
            echo "[netem] Baseline: no impairment on $IFACE"
            ;;
        moderate_loss)
            echo "[netem] Applying 5% packet loss on $IFACE"
            sudo tc qdisc add dev "$IFACE" root netem loss 5%
            ;;
        asymmetric_delay)
            echo "[netem] Applying 100ms +- 20ms jitter delay to Clients 1 & 2 (ports 50001-50002)"
            sudo tc qdisc add dev "$IFACE" root handle 1: prio
            sudo tc qdisc add dev "$IFACE" parent 1:3 handle 30: netem delay 100ms 20ms
            sudo tc filter add dev "$IFACE" protocol ip parent 1:0 prio 3 u32 match ip sport 50001 0xffff flowid 1:3
            sudo tc filter add dev "$IFACE" protocol ip parent 1:0 prio 3 u32 match ip sport 50002 0xffff flowid 1:3
            ;;
        peer_churn)
            echo "[netem] Peer Churn: hard kill Client 2 at 50% (128/256 chunks)"
            ;;
    esac

    local pcap_pid=""
    if command -v tcpdump >/dev/null 2>&1; then
        sudo tcpdump -i "$IFACE" -w "${out_dir}/capture.pcap" "udp portrange 50000-50004" >/dev/null 2>&1 &
        pcap_pid=$!
        sleep 0.3
    fi

    "$PYTHON" run_swarm.py --scenario "$scen" --repeats 1 --port 50000

    if [ -n "$pcap_pid" ]; then
        sudo kill "$pcap_pid" 2>/dev/null || true
        wait "$pcap_pid" 2>/dev/null || true
    fi
    cleanup_netem
}

if [ "$SCENARIO" = "all" ]; then
    for s in baseline moderate_loss asymmetric_delay peer_churn; do
        for r in $(seq 1 "$REPEATS"); do
            run_one "$s" "$r"
        done
    done
else
    for r in $(seq 1 "$REPEATS"); do
        run_one "$SCENARIO" "$r"
    done
fi

echo "All netem experiments complete. Check logs/ for CSVs and .pcap captures."
