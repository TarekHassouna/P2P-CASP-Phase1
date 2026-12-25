from packet_utils import *
import argparse
import heapq
import json
import os
import random
import socket
import time

CLIENT_ID = 1
SERVER_ADDRESS = ("127.0.0.1", 50000)
SIGNALING_TYPES = {MSG_JOIN, MSG_PEER_LIST, MSG_HEARTBEAT, MSG_CHUNK_BITMAP}


def run_client(
    peer_id=CLIENT_ID,
    bind_host="127.0.0.1",
    bind_port=0,
    server_host=SERVER_ADDRESS[0],
    server_port=SERVER_ADDRESS[1],
    num_chunks=TOTAL_CHUNKS,
    chunk_data_size=DEFAULT_CHUNK_DATA_SIZE,
    window_size=4,
    peer_count_hint=4,
    ttl_ms=TTL_MS,
    linger_sec=1.5,
    drop_rate=0.0,
    extra_delay_ms=0.0,
    extra_jitter_ms=0.0,
    churn_after_sec=0.0,
    churn_at_pct=0.0,
    log_dir="logs",
    stats_out=None,
    max_runtime_sec=60.0,
    seed=100,
):
    server_addr = (server_host, server_port)
    ttl_sec = ttl_ms / 1000.0
    extra_delay_sec = extra_delay_ms / 1000.0
    extra_jitter_sec = extra_jitter_ms / 1000.0
    churn_at_chunks = int(round(num_chunks * churn_at_pct)) if churn_at_pct > 0 else 0
    bitmap_stride = max(1, min(8, num_chunks // 8))
    rng = random.Random(seed + peer_id)

    # Create and bind UDP socket (same pattern as TA video)
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    sock.bind((bind_host, bind_port))
    local_addr = sock.getsockname()
    sock.settimeout(0.01)
    logger = PacketLogger(f"peer_{peer_id}_log", log_dir=log_dir)

    # Peer & swarm state
    seq = 0
    joined = False
    known_peers = {}               # peer_id -> (ip, port)
    peer_bitmaps = {}              # peer_id -> set of chunk IDs
    peer_rtt_ms = {}               # peer_id -> EWMA RTT in ms
    peer_consec_timeouts = {}      # peer_id -> consecutive timeouts
    peer_reqs_total = {}           # peer_id -> total requests sent
    peer_timeouts_total = {}       # peer_id -> total timeouts

    chunks = {}                    # chunk_id -> 16B hash + chunk data
    inflight = {}                  # chunk_id -> (target_pid, target_addr, sent_time)
    delayed_sends = []             # min-heap for optional extra delay/jitter tests
    delay_counter = 0

    completed = False
    verified_ack = False
    churned = False
    completion_time_ms = None
    completed_at = None
    map_hash = None

    # Timers & metrics
    last_join = 0.0
    last_heartbeat = 0.0
    last_gossip = 0.0
    last_complete = 0.0
    chunks_from_peers = 0
    chunks_from_server = 0
    chunks_served_to_peers = 0
    duplicate_chunks = 0
    corrupt_chunks = 0
    timeouts = 0
    requests_sent = 0
    signaling_bytes = 0
    chunk_data_bytes = 0

    def send_packet(addr, msg_type, payload=b"", chunk_id=NO_CHUNK, apply_delay=False):
        nonlocal seq, signaling_bytes, delay_counter
        seq = (seq + 1) % 65536
        raw = encode_packet(msg_type, seq, peer_id, payload, chunk_id=chunk_id, ttl_ms=ttl_ms)
        if msg_type in SIGNALING_TYPES:
            signaling_bytes += len(raw)

        if apply_delay and extra_delay_sec > 0.0:
            jitter = rng.uniform(-extra_jitter_sec, extra_jitter_sec) if extra_jitter_sec > 0 else 0.0
            deliver_at = time.monotonic() + max(0.0, extra_delay_sec + jitter)
            delay_counter += 1
            heapq.heappush(delayed_sends, (deliver_at, delay_counter, raw, addr, msg_type, seq, chunk_id, len(payload)))
            return

        sock.sendto(raw, addr)
        logger.log("SEND", msg_type, seq, peer_id, chunk_id, len(payload), addr)

    def send_heartbeats(now):
        nonlocal last_heartbeat
        ts = encode_timestamp(now)
        for addr in known_peers.values():
            send_packet(addr, MSG_HEARTBEAT, ts, chunk_id=0, apply_delay=True)
        last_heartbeat = now

    def broadcast_bitmap(now):
        nonlocal last_gossip
        bmap = chunks_to_bitmap(chunks.keys())
        for addr in known_peers.values():
            send_packet(addr, MSG_CHUNK_BITMAP, bmap, apply_delay=True)
        last_gossip = now

    def select_best_peer(cid, exclude_peer=None):
        candidates = [
            pid for pid in known_peers
            if pid != exclude_peer
            and cid in peer_bitmaps.get(pid, set())
            and peer_consec_timeouts.get(pid, 0) < 2
        ]
        if not candidates:
            return SERVER_ID, server_addr

        # Lowest composite score: EWMA RTT + 250 * loss_ratio
        def score(pid):
            rtt = peer_rtt_ms.get(pid, 50.0)
            reqs = peer_reqs_total.get(pid, 0)
            loss = (peer_timeouts_total.get(pid, 0) / reqs) if reqs > 0 else 0.0
            return (rtt + 250.0 * loss, pid)

        best_pid = min(candidates, key=score)
        return best_pid, known_peers[best_pid]

    def request_chunk(cid, target_pid, target_addr, now):
        nonlocal requests_sent
        send_packet(target_addr, MSG_CHUNK_REQ, chunk_id=cid, apply_delay=(target_pid != SERVER_ID))
        inflight[cid] = (target_pid, target_addr, now)
        requests_sent += 1
        if target_pid != SERVER_ID:
            peer_reqs_total[target_pid] = peer_reqs_total.get(target_pid, 0) + 1

    # Start by sending MSG_JOIN to the server
    start_time = time.monotonic()
    print(f"[PEER {peer_id}] Listening on {local_addr} -> Server {server_addr}")
    send_packet(server_addr, MSG_JOIN)
    last_join = start_time

    try:
        while True:
            now = time.monotonic()
            elapsed = now - start_time

            # Optional peer-churn hard kill (Scenario 4)
            if (churn_at_chunks > 0 and len(chunks) >= churn_at_chunks) or (
                churn_after_sec > 0 and elapsed >= churn_after_sec
            ):
                churned = True
                print(f"[PEER {peer_id}] Churn kill at {len(chunks)}/{num_chunks} chunks.")
                break
            if max_runtime_sec > 0 and elapsed >= max_runtime_sec:
                break

            # Flush any packets waiting on simulated asymmetric delay
            while delayed_sends and delayed_sends[0][0] <= now:
                _, _, raw, addr, mtype, snum, cid, plen = heapq.heappop(delayed_sends)
                sock.sendto(raw, addr)
                logger.log("SEND", mtype, snum, peer_id, cid, plen, addr)

            # 1. RECEIVE & HANDLE INCOMING PACKETS
            while True:
                try:
                    packet, src_addr = sock.recvfrom(2048)
                except (socket.timeout, BlockingIOError, ConnectionResetError):
                    break

                if drop_rate > 0.0 and rng.random() < drop_rate:
                    continue
                try:
                    msg_type, seq_num, src_pid, chunk_id, ttl_val, payload = decode_packet(packet)
                except ValueError:
                    continue

                logger.log("RECV", msg_type, seq_num, src_pid, chunk_id, len(payload), src_addr)
                recv_now = time.monotonic()

                if msg_type in SIGNALING_TYPES:
                    signaling_bytes += len(packet)
                elif msg_type == MSG_CHUNK_DATA:
                    chunk_data_bytes += len(payload)

                if src_pid not in (SERVER_ID, peer_id):
                    peer_consec_timeouts[src_pid] = 0
                    known_peers.setdefault(src_pid, src_addr)

                if msg_type == MSG_PEER_LIST:
                    joined = True
                    peer_map = decode_peer_list(payload)
                    peer_map.pop(peer_id, None)
                    if peer_map != known_peers:
                        known_peers.update(peer_map)
                        send_heartbeats(recv_now)
                        broadcast_bitmap(recv_now)

                elif msg_type == MSG_HEARTBEAT:
                    if chunk_id == 0:  # Ping -> echo Pong (chunk_id=1)
                        send_packet(src_addr, MSG_HEARTBEAT, payload, chunk_id=1, apply_delay=True)
                    elif chunk_id == 1:  # Pong -> update EWMA RTT
                        rtt_ms = max(0.0, (recv_now - decode_timestamp(payload)) * 1000.0)
                        prev = peer_rtt_ms.get(src_pid)
                        peer_rtt_ms[src_pid] = rtt_ms if prev is None else (0.7 * prev + 0.3 * rtt_ms)

                elif msg_type == MSG_CHUNK_BITMAP:
                    peer_bitmaps[src_pid] = bitmap_to_chunks(payload)

                elif msg_type == MSG_CHUNK_REQ:
                    if chunk_id in chunks:
                        send_packet(src_addr, MSG_CHUNK_DATA, chunks[chunk_id], chunk_id=chunk_id, apply_delay=True)
                        chunks_served_to_peers += 1

                elif msg_type == MSG_CHUNK_DATA:
                    inflight.pop(chunk_id, None)
                    if not verify_chunk(payload, expected_data_size=chunk_data_size):
                        corrupt_chunks += 1
                    elif chunk_id in chunks:
                        duplicate_chunks += 1
                    else:
                        chunks[chunk_id] = payload
                        if src_pid == SERVER_ID:
                            chunks_from_server += 1
                        else:
                            chunks_from_peers += 1
                        if len(chunks) % bitmap_stride == 0 or len(chunks) == num_chunks:
                            broadcast_bitmap(recv_now)

                elif msg_type == MSG_MAP_COMPLETE and src_pid == SERVER_ID and chunk_id == 1:
                    verified_ack = True

                sock.settimeout(0.0)

            sock.settimeout(0.01)
            now = time.monotonic()

            # 2. PERIODIC JOIN RETRY, HEARTBEATS & BITMAP GOSSIP
            if not joined and (now - last_join >= ttl_sec):
                send_packet(server_addr, MSG_JOIN)
                last_join = now
            if known_peers:
                if now - last_heartbeat >= 0.4:
                    send_heartbeats(now)
                if not completed and chunks and (now - last_gossip >= 0.2):
                    broadcast_bitmap(now)

            # 3. 500 ms TTL TIMEOUT FAILOVER & STALE-BITMAP PRUNING
            for cid, (old_pid, _, sent_at) in list(inflight.items()):
                if cid in chunks:
                    inflight.pop(cid, None)
                elif now - sent_at >= ttl_sec:
                    timeouts += 1
                    if old_pid != SERVER_ID:
                        peer_timeouts_total[old_pid] = peer_timeouts_total.get(old_pid, 0) + 1
                        peer_consec_timeouts[old_pid] = peer_consec_timeouts.get(old_pid, 0) + 1
                        if peer_consec_timeouts[old_pid] >= 2:
                            peer_bitmaps.pop(old_pid, None)  # Prune dead peer
                    new_pid, new_addr = select_best_peer(cid, exclude_peer=old_pid)
                    request_chunk(cid, new_pid, new_addr, now)

            # 4. REQUEST MISSING CHUNKS (PARALLEL WINDOW W=4, DISJOINT OFFSET)
            if not completed:
                missing = [c for c in range(num_chunks) if c not in chunks and c not in inflight]
                offset = ((peer_id - 1) * max(1, num_chunks // max(1, peer_count_hint))) % num_chunks
                missing.sort(key=lambda c: (c - offset) % num_chunks)

                # Prefer chunks available on peers before pulling from server
                peer_avail = [c for c in missing if select_best_peer(c)[0] != SERVER_ID]
                srv_only = [c for c in missing if select_best_peer(c)[0] == SERVER_ID]
                for cid in peer_avail + srv_only:
                    if len(inflight) >= window_size:
                        break
                    target_pid, target_addr = select_best_peer(cid)
                    request_chunk(cid, target_pid, target_addr, now)

                # 5. ALL CHUNKS ASSEMBLED -> SEND MAP_COMPLETE WITH 32-BYTE SHA-256
                if len(chunks) == num_chunks:
                    completed = True
                    completed_at = now
                    completion_time_ms = (now - start_time) * 1000.0
                    map_hash = compute_map_hash(chunks, num_chunks)
                    send_packet(server_addr, MSG_MAP_COMPLETE, map_hash, chunk_id=0)
                    last_complete = now
                    print(
                        f"[PEER {peer_id}] COMPLETE in {completion_time_ms:.1f} ms | "
                        f"p2p={chunks_from_peers / num_chunks:.1%}, srv={chunks_from_server}, "
                        f"dups={duplicate_chunks}, timeouts={timeouts}"
                    )
            else:
                if not verified_ack and (now - last_complete >= ttl_sec):
                    send_packet(server_addr, MSG_MAP_COMPLETE, map_hash, chunk_id=0)
                    last_complete = now
                elif verified_ack and (now - completed_at) >= linger_sec:
                    break

    except KeyboardInterrupt:
        print(f"\n[PEER {peer_id}] Stopped by user.")
    finally:
        p2p_ratio = chunks_from_peers / num_chunks if num_chunks else 0.0
        dup_rate = duplicate_chunks / num_chunks if num_chunks else 0.0
        sig_overhead = signaling_bytes / chunk_data_bytes if chunk_data_bytes > 0 else 0.0
        mean_rtt = sum(peer_rtt_ms.values()) / len(peer_rtt_ms) if peer_rtt_ms else 0.0
        stats = {
            "peer_id": peer_id,
            "local_addr": f"{local_addr[0]}:{local_addr[1]}",
            "completed": completed,
            "verified": verified_ack,
            "churned": churned,
            "chunks_received": len(chunks),
            "total_chunks": num_chunks,
            "completion_time_ms": round(completion_time_ms, 2) if completion_time_ms is not None else None,
            "chunks_from_peers": chunks_from_peers,
            "chunks_from_server": chunks_from_server,
            "chunks_served_to_peers": chunks_served_to_peers,
            "p2p_transfer_ratio": round(p2p_ratio, 4),
            "p2p_offload_ratio": round(p2p_ratio, 4),
            "duplicate_chunk_count": duplicate_chunks,
            "duplicate_chunks": duplicate_chunks,
            "duplicate_rate_pct": round(dup_rate * 100.0, 2),
            "corrupt_chunks": corrupt_chunks,
            "signaling_bytes": signaling_bytes,
            "chunk_data_bytes": chunk_data_bytes,
            "signaling_overhead": round(sig_overhead, 4),
            "mean_rtt_per_peer": round(mean_rtt, 2),
            "timeouts": timeouts,
            "requests_sent": requests_sent,
            "peer_rtt_ms": {str(k): round(v, 2) for k, v in sorted(peer_rtt_ms.items())},
        }
        if stats_out:
            os.makedirs(os.path.dirname(stats_out) or ".", exist_ok=True)
            with open(stats_out, "w", encoding="utf-8") as fh:
                json.dump(stats, fh, indent=2)
        logger.close()
        sock.close()

    return stats


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="P2P-CASP UDP Peer Client")
    parser.add_argument("--id", type=int, default=CLIENT_ID)
    parser.add_argument("--bind-host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=0)
    parser.add_argument("--server-host", default=SERVER_ADDRESS[0])
    parser.add_argument("--server-port", type=int, default=SERVER_ADDRESS[1])
    parser.add_argument("--chunks", type=int, default=TOTAL_CHUNKS)
    parser.add_argument("--chunk-size", type=int, default=DEFAULT_CHUNK_DATA_SIZE)
    parser.add_argument("--window", type=int, default=4)
    parser.add_argument("--peer-count-hint", type=int, default=4)
    parser.add_argument("--ttl-ms", type=int, default=TTL_MS)
    parser.add_argument("--linger", type=float, default=1.5)
    parser.add_argument("--drop-rate", type=float, default=0.0)
    parser.add_argument("--extra-delay-ms", type=float, default=0.0)
    parser.add_argument("--extra-jitter-ms", type=float, default=0.0)
    parser.add_argument("--churn-after", type=float, default=0.0)
    parser.add_argument("--churn-at-pct", type=float, default=0.0)
    parser.add_argument("--log-dir", default="logs")
    parser.add_argument("--stats-out", default=None)
    parser.add_argument("--max-runtime", type=float, default=60.0)
    parser.add_argument("--seed", type=int, default=100)
    args = parser.parse_args()

    run_client(
        peer_id=args.id,
        bind_host=args.bind_host,
        bind_port=args.port,
        server_host=args.server_host,
        server_port=args.server_port,
        num_chunks=args.chunks,
        chunk_data_size=args.chunk_size,
        window_size=args.window,
        peer_count_hint=args.peer_count_hint,
        ttl_ms=args.ttl_ms,
        linger_sec=args.linger,
        drop_rate=args.drop_rate,
        extra_delay_ms=args.extra_delay_ms,
        extra_jitter_ms=args.extra_jitter_ms,
        churn_after_sec=args.churn_after,
        churn_at_pct=args.churn_at_pct,
        log_dir=args.log_dir,
        stats_out=args.stats_out,
        max_runtime_sec=args.max_runtime,
        seed=args.seed,
    )
