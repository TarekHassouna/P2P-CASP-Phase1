from packet_utils import *
import argparse
import json
import os
import random
import socket
import time
from collections import deque

SERVER_ID = 0
SERVER_ADDRESS = ("127.0.0.1", 50000)


def run_server(
    host="127.0.0.1",
    port=50000,
    num_chunks=TOTAL_CHUNKS,
    chunk_data_size=DEFAULT_CHUNK_DATA_SIZE,
    rate_kbps=50.0,
    expected_clients=0,
    drop_rate=0.0,
    log_dir="logs",
    stats_out=None,
    max_runtime_sec=0.0,
    seed=2026,
    on_bound=None,
):
    # Create and bind UDP socket (same pattern as TA video)
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    sock.bind((host, port))
    bound_address = sock.getsockname()
    sock.settimeout(0.01)
    if on_bound is not None:
        on_bound(bound_address)

    # Generate deterministic 64x64 map chunks and expected full SHA-256 hash
    chunks = generate_chunks(num_chunks, chunk_data_size, seed)
    expected_map_hash = compute_map_hash(chunks, num_chunks)
    rng = random.Random(seed)
    logger = PacketLogger("server_log", log_dir=log_dir)

    peers = {}          # peer_id -> (ip, port)
    verified_peers = set()
    seq = 0

    # 50 kbps outbound pacing queue
    bytes_per_sec = (rate_kbps * 1000.0) / 8.0 if rate_kbps > 0 else 0.0
    next_send_allowed = 0.0
    send_queue = deque()
    queued_keys = set()

    # Metrics
    chunks_served = 0
    bytes_served = 0
    throttled_requests = 0
    rejected_packets = 0
    simulated_drops = 0

    def send_packet(addr, msg_type, payload=b"", chunk_id=NO_CHUNK):
        nonlocal seq
        seq = (seq + 1) % 65536
        raw = encode_packet(msg_type, seq, SERVER_ID, payload, chunk_id=chunk_id)
        sock.sendto(raw, addr)
        logger.log("SEND", msg_type, seq, SERVER_ID, chunk_id, len(payload), addr)
        return len(raw)

    def drain_send_queue():
        nonlocal next_send_allowed, chunks_served, bytes_served
        while send_queue:
            now = time.monotonic()
            if bytes_per_sec > 0 and now < next_send_allowed:
                break
            addr, cid = send_queue.popleft()
            queued_keys.discard((addr, cid))
            sent_len = send_packet(addr, MSG_CHUNK_DATA, chunks[cid], chunk_id=cid)
            chunks_served += 1
            bytes_served += sent_len
            if bytes_per_sec > 0:
                next_send_allowed = max(now, next_send_allowed) + (sent_len / bytes_per_sec)

    start_time = time.monotonic()
    all_verified_at = None
    print(f"Server listening on {bound_address} | chunks={num_chunks} | rate_limit={rate_kbps} kbps")

    try:
        while True:
            now = time.monotonic()
            if max_runtime_sec > 0 and (now - start_time) >= max_runtime_sec:
                break

            # Stop cleanly 1.5 s after all expected peers are verified
            if expected_clients > 0 and len(verified_peers) >= expected_clients:
                if all_verified_at is None:
                    all_verified_at = now
                    print(f"[SERVER] All {expected_clients} peers verified! Lingering 1.5s...")
                elif (now - all_verified_at) >= 1.5:
                    break

            drain_send_queue()

            # Receive next UDP packet
            try:
                packet, client_address = sock.recvfrom(2048)
            except (socket.timeout, BlockingIOError, ConnectionResetError):
                continue

            if drop_rate > 0.0 and rng.random() < drop_rate:
                simulated_drops += 1
                continue

            try:
                msg_type, seq_num, peer_id, chunk_id, ttl_ms, payload = decode_packet(packet)
            except ValueError as error:
                rejected_packets += 1
                print(f"Rejected packet: {error}")
                continue

            logger.log("RECV", msg_type, seq_num, peer_id, chunk_id, len(payload), client_address)

            # 1. Tracker: peer joins swarm -> broadcast updated PEER_LIST
            if msg_type == MSG_JOIN:
                is_new = peers.get(peer_id) != client_address
                peers[peer_id] = client_address
                peer_list_payload = encode_peer_list(peers)
                if is_new:
                    print(f"[SERVER] Peer {peer_id} joined from {client_address}")
                    for addr in peers.values():
                        send_packet(addr, MSG_PEER_LIST, peer_list_payload)
                else:
                    send_packet(client_address, MSG_PEER_LIST, peer_list_payload)

            # 2. Paced Seeder: queue CHUNK_REQ under 50 kbps throttle
            elif msg_type == MSG_CHUNK_REQ:
                key = (client_address, chunk_id)
                if chunk_id not in chunks or key in queued_keys or len(send_queue) >= 64:
                    throttled_requests += 1
                    continue
                if bytes_per_sec > 0 and time.monotonic() < next_send_allowed:
                    throttled_requests += 1
                send_queue.append(key)
                queued_keys.add(key)
                drain_send_queue()

            # 3. State Authority: verify full 32-byte SHA-256 map hash & send ACK
            elif msg_type == MSG_MAP_COMPLETE:
                if payload == expected_map_hash:
                    if peer_id not in verified_peers:
                        verified_peers.add(peer_id)
                        print(f"[SERVER] Peer {peer_id} MAP_COMPLETE VERIFIED")
                    send_packet(client_address, MSG_MAP_COMPLETE, b"OK", chunk_id=1)
                else:
                    print(f"[SERVER] Peer {peer_id} hash mismatch!")

    except KeyboardInterrupt:
        print("\n[SERVER] Stopped by user.")
    finally:
        elapsed = time.monotonic() - start_time
        stats = {
            "server_address": f"{bound_address[0]}:{bound_address[1]}",
            "num_chunks": num_chunks,
            "chunk_data_size": chunk_data_size,
            "rate_kbps": rate_kbps,
            "registered_peers": sorted(peers.keys()),
            "verified_peers": sorted(verified_peers),
            "chunks_served": chunks_served,
            "bytes_served": bytes_served,
            "achieved_kbps": round((bytes_served * 8.0 / 1000.0) / max(0.001, elapsed), 2),
            "throttled_requests": throttled_requests,
            "rejected_packets": rejected_packets,
            "simulated_drops": simulated_drops,
            "elapsed_sec": round(elapsed, 3),
        }
        if stats_out:
            os.makedirs(os.path.dirname(stats_out) or ".", exist_ok=True)
            with open(stats_out, "w", encoding="utf-8") as fh:
                json.dump(stats, fh, indent=2)
        logger.close()
        sock.close()

    return stats


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="P2P-CASP UDP Server")
    parser.add_argument("--host", default=SERVER_ADDRESS[0])
    parser.add_argument("--port", type=int, default=SERVER_ADDRESS[1])
    parser.add_argument("--chunks", type=int, default=TOTAL_CHUNKS)
    parser.add_argument("--chunk-size", type=int, default=DEFAULT_CHUNK_DATA_SIZE)
    parser.add_argument("--rate-kbps", type=float, default=50.0)
    parser.add_argument("--expected-clients", type=int, default=0)
    parser.add_argument("--drop-rate", type=float, default=0.0)
    parser.add_argument("--log-dir", default="logs")
    parser.add_argument("--stats-out", default=None)
    parser.add_argument("--max-runtime", type=float, default=0.0)
    parser.add_argument("--seed", type=int, default=2026)
    args = parser.parse_args()

    run_server(
        host=args.host,
        port=args.port,
        num_chunks=args.chunks,
        chunk_data_size=args.chunk_size,
        rate_kbps=args.rate_kbps,
        expected_clients=args.expected_clients,
        drop_rate=args.drop_rate,
        log_dir=args.log_dir,
        stats_out=args.stats_out,
        max_runtime_sec=args.max_runtime,
        seed=args.seed,
    )
