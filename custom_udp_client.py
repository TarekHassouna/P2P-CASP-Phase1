"""P2P-CASP Enhanced Real-UDP Peer Client (custom_udp_client.py).

Runs over real UDP sockets (AF_INET, SOCK_DGRAM), binds a local peer port
(e.g., 127.0.0.1:50001..50004), and exchanges P2P-CASP packets with both the
central server (127.0.0.1:50000) and sibling peers directly over UDP.

Features:
  - Reliable JOIN handshake & dynamic binary PEER_LIST discovery
  - Periodic PEER_HEARTBEAT ping/pong with live EWMA RTT tracking
  - Compact 32-byte CHUNK_BITMAP gossip
  - Dynamic RTT + packet-loss-aware peer selection with parallel window
  - Per-chunk SHA-256 verification & duplicate chunk suppression
  - 500 ms TTL timeout failover & dead-peer bitmap pruning
  - Full map SHA-256 MAP_COMPLETE reporting with ACK retry
  - Post-completion P2P seeding linger so slower peers finish via P2P
  - Full CSE361 metric tracking (completion_time_ms, p2p_transfer_ratio,
    duplicate_chunk_count, signaling_overhead, mean_rtt_per_peer)
"""

from __future__ import annotations

import argparse
import heapq
import json
import os
import random
import socket
import time

from packet_utils import (
    DEFAULT_CHUNK_DATA_SIZE,
    DEFAULT_SERVER_ADDRESS,
    MSG_CHUNK_BITMAP,
    MSG_CHUNK_DATA,
    MSG_CHUNK_REQ,
    MSG_HEARTBEAT,
    MSG_JOIN,
    MSG_MAP_COMPLETE,
    MSG_PEER_LIST,
    NO_CHUNK,
    SERVER_ID,
    TOTAL_CHUNKS,
    TTL_MS,
    PacketLogger,
    bitmap_to_chunks,
    chunks_to_bitmap,
    compute_map_hash,
    decode_packet,
    decode_peer_list,
    decode_timestamp,
    encode_packet,
    encode_timestamp,
    verify_chunk,
)

SIGNALING_TYPES = {MSG_JOIN, MSG_PEER_LIST, MSG_HEARTBEAT, MSG_CHUNK_BITMAP}


class CASPUDPPeer:
    def __init__(
        self,
        peer_id: int,
        bind_host: str = "127.0.0.1",
        bind_port: int = 0,
        server_host: str = DEFAULT_SERVER_ADDRESS[0],
        server_port: int = DEFAULT_SERVER_ADDRESS[1],
        num_chunks: int = TOTAL_CHUNKS,
        chunk_data_size: int = DEFAULT_CHUNK_DATA_SIZE,
        window_size: int = 4,
        peer_count_hint: int = 4,
        ttl_ms: int = TTL_MS,
        linger_sec: float = 1.5,
        drop_rate: float = 0.0,
        extra_delay_ms: float = 0.0,
        extra_jitter_ms: float = 0.0,
        churn_after_sec: float = 0.0,
        churn_at_pct: float = 0.0,
        log_dir: str = "logs",
        stats_out: str | None = None,
        seed: int = 100,
    ) -> None:
        self.peer_id = peer_id
        self.server_addr = (server_host, server_port)
        self.num_chunks = num_chunks
        self.chunk_data_size = chunk_data_size
        self.window_size = max(1, window_size)
        self.peer_count_hint = max(1, peer_count_hint)
        self.ttl_sec = ttl_ms / 1000.0
        self.linger_sec = linger_sec
        self.drop_rate = drop_rate
        self.extra_delay_sec = extra_delay_ms / 1000.0
        self.extra_jitter_sec = extra_jitter_ms / 1000.0
        self.churn_after_sec = churn_after_sec
        self.churn_at_chunks = (
            int(round(num_chunks * churn_at_pct)) if churn_at_pct > 0 else 0
        )
        self.stats_out = stats_out
        self.rng = random.Random(seed + peer_id)

        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.sock.bind((bind_host, bind_port))
        self.local_addr = self.sock.getsockname()
        self.sock.settimeout(0.01)

        self.logger = PacketLogger(f"peer_{peer_id}_log", log_dir=log_dir)

        # Protocol state
        self.seq = 0
        self.joined = False
        self.last_join_sent = 0.0
        self.known_peers: dict[int, tuple[str, int]] = {}  # peer_id -> (ip, port)
        self.peer_bitmaps: dict[int, set[int]] = {}
        self.peer_rtt_ms: dict[int, float] = {}
        self.peer_consecutive_timeouts: dict[int, int] = {}
        self.peer_requests_total: dict[int, int] = {}
        self.peer_timeouts_total: dict[int, int] = {}

        # Periodic timers
        self.last_heartbeat = 0.0
        self.last_gossip = 0.0
        self.heartbeat_interval = 0.4
        self.gossip_interval = 0.2
        self.bitmap_stride = max(1, min(8, num_chunks // 8))

        # Min-heap for optional outbound delay + jitter simulation
        self._delay_counter = 0
        self.delayed_sends: list[
            tuple[float, int, bytes, tuple[str, int], int, int, int, int]
        ] = []

        # Chunk assembly
        self.chunks: dict[int, bytes] = {}
        self.inflight: dict[int, tuple[int, tuple[str, int], float]] = {}
        self.completed = False
        self.verified_ack = False
        self.completion_time_ms: float | None = None
        self.completed_at_mono: float | None = None
        self.last_complete_sent = 0.0
        self.map_hash: bytes | None = None
        self.churned = False

        # Mandatory CSE361 metrics
        self.chunks_from_peers = 0
        self.chunks_from_server = 0
        self.chunks_served_to_peers = 0
        self.duplicate_chunks = 0
        self.corrupt_chunks = 0
        self.timeouts = 0
        self.requests_sent = 0
        self.signaling_bytes = 0
        self.chunk_data_bytes = 0

    def _next_seq(self) -> int:
        self.seq = (self.seq + 1) % 65536
        return self.seq

    def _sample_extra_delay(self) -> float:
        if self.extra_delay_sec <= 0.0:
            return 0.0
        jitter = (
            self.rng.uniform(-self.extra_jitter_sec, self.extra_jitter_sec)
            if self.extra_jitter_sec > 0.0
            else 0.0
        )
        return max(0.0, self.extra_delay_sec + jitter)

    def _send_now(
        self,
        addr: tuple[str, int],
        msg_type: int,
        payload: bytes = b"",
        chunk_id: int = NO_CHUNK,
        apply_extra_delay: bool = False,
    ) -> None:
        seq_num = self._next_seq()
        raw = encode_packet(
            msg_type=msg_type,
            seq_num=seq_num,
            peer_id=self.peer_id,
            payload=payload,
            chunk_id=chunk_id,
            ttl_ms=int(self.ttl_sec * 1000),
        )
        if msg_type in SIGNALING_TYPES:
            self.signaling_bytes += len(raw)

        if apply_extra_delay and self.extra_delay_sec > 0.0:
            deliver_at = time.monotonic() + self._sample_extra_delay()
            self._delay_counter += 1
            heapq.heappush(
                self.delayed_sends,
                (
                    deliver_at,
                    self._delay_counter,
                    raw,
                    addr,
                    msg_type,
                    seq_num,
                    chunk_id,
                    len(payload),
                ),
            )
            return

        self.sock.sendto(raw, addr)
        self.logger.log(
            "SEND", msg_type, seq_num, self.peer_id, chunk_id, len(payload), addr
        )

    def _flush_delayed_sends(self, now: float) -> None:
        while self.delayed_sends and self.delayed_sends[0][0] <= now:
            _, _, raw, addr, msg_type, seq_num, chunk_id, payload_len = heapq.heappop(
                self.delayed_sends
            )
            self.sock.sendto(raw, addr)
            self.logger.log(
                "SEND", msg_type, seq_num, self.peer_id, chunk_id, payload_len, addr
            )

    def _send_join(self, now: float) -> None:
        self._send_now(self.server_addr, MSG_JOIN)
        self.last_join_sent = now

    def _send_heartbeats(self, now: float) -> None:
        if not self.known_peers:
            return
        ts = encode_timestamp(now)
        for pid, addr in sorted(self.known_peers.items()):
            self._send_now(
                addr, MSG_HEARTBEAT, payload=ts, chunk_id=0, apply_extra_delay=True
            )
        self.last_heartbeat = now

    def _broadcast_bitmap(self, now: float) -> None:
        if not self.known_peers:
            return
        bmap = chunks_to_bitmap(self.chunks.keys())
        for pid, addr in sorted(self.known_peers.items()):
            self._send_now(
                addr, MSG_CHUNK_BITMAP, payload=bmap, apply_extra_delay=True
            )
        self.last_gossip = now

    def _peer_score(self, pid: int) -> tuple[float, int]:
        """Score peer by EWMA RTT + packet loss penalty (lower is better)."""
        rtt = self.peer_rtt_ms.get(pid, 50.0)
        reqs = self.peer_requests_total.get(pid, 0)
        losses = self.peer_timeouts_total.get(pid, 0)
        loss_ratio = (losses / reqs) if reqs > 0 else 0.0
        return (rtt + 250.0 * loss_ratio, pid)

    def _select_best_peer(
        self, chunk_id: int, exclude_peer: int | None = None
    ) -> tuple[int, tuple[str, int]]:
        candidates = [
            pid
            for pid in self.known_peers
            if pid != exclude_peer
            and chunk_id in self.peer_bitmaps.get(pid, set())
            and self.peer_consecutive_timeouts.get(pid, 0) < 2
        ]
        if not candidates:
            return SERVER_ID, self.server_addr
        best_pid = min(candidates, key=self._peer_score)
        return best_pid, self.known_peers[best_pid]

    def _request_chunk(
        self, chunk_id: int, target_pid: int, target_addr: tuple[str, int], now: float
    ) -> None:
        self._send_now(
            target_addr,
            MSG_CHUNK_REQ,
            chunk_id=chunk_id,
            apply_extra_delay=(target_pid != SERVER_ID),
        )
        self.inflight[chunk_id] = (target_pid, target_addr, now)
        self.requests_sent += 1
        if target_pid != SERVER_ID:
            self.peer_requests_total[target_pid] = (
                self.peer_requests_total.get(target_pid, 0) + 1
            )

    def _send_map_complete(self, now: float) -> None:
        if self.map_hash is None:
            self.map_hash = compute_map_hash(self.chunks, self.num_chunks)
        self._send_now(
            self.server_addr, MSG_MAP_COMPLETE, payload=self.map_hash, chunk_id=0
        )
        self.last_complete_sent = now

    def _handle_packet(
        self, pkt: dict, src_addr: tuple[str, int], now: float, raw_len: int
    ) -> None:
        mtype = pkt["msg_type"]
        src_pid = pkt["peer_id"]

        if mtype in SIGNALING_TYPES:
            self.signaling_bytes += raw_len
        elif mtype == MSG_CHUNK_DATA:
            self.chunk_data_bytes += pkt["payload_len"]

        if src_pid != SERVER_ID and src_pid != self.peer_id:
            self.peer_consecutive_timeouts[src_pid] = 0
            if src_pid not in self.known_peers:
                self.known_peers[src_pid] = src_addr

        if mtype == MSG_PEER_LIST:
            self.joined = True
            peer_map = decode_peer_list(pkt["payload"])
            peer_map.pop(self.peer_id, None)
            if peer_map != self.known_peers:
                self.known_peers.update(peer_map)
                self._send_heartbeats(now)
                self._broadcast_bitmap(now)

        elif mtype == MSG_HEARTBEAT:
            if pkt["chunk_id"] == 0:
                self._send_now(
                    src_addr,
                    MSG_HEARTBEAT,
                    payload=pkt["payload"],
                    chunk_id=1,
                    apply_extra_delay=True,
                )
            elif pkt["chunk_id"] == 1:
                sent_ts = decode_timestamp(pkt["payload"])
                rtt_ms = max(0.0, (now - sent_ts) * 1000.0)
                prev = self.peer_rtt_ms.get(src_pid)
                self.peer_rtt_ms[src_pid] = (
                    rtt_ms if prev is None else (0.7 * prev + 0.3 * rtt_ms)
                )

        elif mtype == MSG_CHUNK_BITMAP:
            self.peer_bitmaps[src_pid] = bitmap_to_chunks(pkt["payload"])

        elif mtype == MSG_CHUNK_REQ:
            cid = pkt["chunk_id"]
            if cid in self.chunks:
                self._send_now(
                    src_addr,
                    MSG_CHUNK_DATA,
                    payload=self.chunks[cid],
                    chunk_id=cid,
                    apply_extra_delay=True,
                )
                self.chunks_served_to_peers += 1

        elif mtype == MSG_CHUNK_DATA:
            cid = pkt["chunk_id"]
            self.inflight.pop(cid, None)
            if not verify_chunk(pkt["payload"], expected_data_size=self.chunk_data_size):
                self.corrupt_chunks += 1
                return

            if cid in self.chunks:
                self.duplicate_chunks += 1
            else:
                self.chunks[cid] = pkt["payload"]
                if src_pid == SERVER_ID:
                    self.chunks_from_server += 1
                else:
                    self.chunks_from_peers += 1

                if (
                    len(self.chunks) % self.bitmap_stride == 0
                    or len(self.chunks) == self.num_chunks
                ):
                    self._broadcast_bitmap(now)

        elif mtype == MSG_MAP_COMPLETE and src_pid == SERVER_ID and pkt["chunk_id"] == 1:
            self.verified_ack = True

    def _build_stats(self) -> dict:
        p2p_ratio = self.chunks_from_peers / self.num_chunks if self.num_chunks else 0.0
        dup_rate = self.duplicate_chunks / self.num_chunks if self.num_chunks else 0.0
        sig_overhead = (
            self.signaling_bytes / self.chunk_data_bytes
            if self.chunk_data_bytes > 0
            else 0.0
        )
        mean_rtt = (
            sum(self.peer_rtt_ms.values()) / len(self.peer_rtt_ms)
            if self.peer_rtt_ms
            else 0.0
        )
        return {
            "peer_id": self.peer_id,
            "local_addr": f"{self.local_addr[0]}:{self.local_addr[1]}",
            "completed": self.completed,
            "verified": self.verified_ack,
            "churned": self.churned,
            "chunks_received": len(self.chunks),
            "total_chunks": self.num_chunks,
            "completion_time_ms": (
                round(self.completion_time_ms, 2)
                if self.completion_time_ms is not None
                else None
            ),
            "chunks_from_peers": self.chunks_from_peers,
            "chunks_from_server": self.chunks_from_server,
            "chunks_served_to_peers": self.chunks_served_to_peers,
            "p2p_transfer_ratio": round(p2p_ratio, 4),
            "p2p_offload_ratio": round(p2p_ratio, 4),
            "duplicate_chunk_count": self.duplicate_chunks,
            "duplicate_chunks": self.duplicate_chunks,
            "duplicate_rate_pct": round(dup_rate * 100.0, 2),
            "corrupt_chunks": self.corrupt_chunks,
            "signaling_bytes": self.signaling_bytes,
            "chunk_data_bytes": self.chunk_data_bytes,
            "signaling_overhead": round(sig_overhead, 4),
            "mean_rtt_per_peer": round(mean_rtt, 2),
            "timeouts": self.timeouts,
            "requests_sent": self.requests_sent,
            "peer_rtt_ms": {
                str(k): round(v, 2) for k, v in sorted(self.peer_rtt_ms.items())
            },
        }

    def run(self, max_runtime_sec: float = 60.0) -> dict:
        start_time = time.monotonic()
        print(
            f"[PEER {self.peer_id}] Bound on UDP {self.local_addr[0]}:{self.local_addr[1]} -> "
            f"Server {self.server_addr[0]}:{self.server_addr[1]}"
        )
        self._send_join(start_time)

        try:
            while True:
                now = time.monotonic()
                elapsed = now - start_time

                if (
                    self.churn_at_chunks > 0
                    and len(self.chunks) >= self.churn_at_chunks
                ) or (self.churn_after_sec > 0 and elapsed >= self.churn_after_sec):
                    self.churned = True
                    print(
                        f"[PEER {self.peer_id}] Hard-kill churn triggered at "
                        f"{elapsed:.2f}s ({len(self.chunks)}/{self.num_chunks} chunks)."
                    )
                    break

                if max_runtime_sec > 0 and elapsed >= max_runtime_sec:
                    print(f"[PEER {self.peer_id}] Reached max runtime ({max_runtime_sec}s).")
                    break

                self._flush_delayed_sends(now)

                # Drain ready incoming datagrams
                while True:
                    try:
                        raw_packet, src_addr = self.sock.recvfrom(2048)
                    except (socket.timeout, BlockingIOError, ConnectionResetError):
                        break

                    if self.drop_rate > 0.0 and self.rng.random() < self.drop_rate:
                        continue

                    try:
                        pkt = decode_packet(raw_packet)
                    except ValueError:
                        continue

                    self.logger.log(
                        "RECV",
                        pkt["msg_type"],
                        pkt["seq_num"],
                        pkt["peer_id"],
                        pkt["chunk_id"],
                        pkt["payload_len"],
                        src_addr,
                    )
                    self._handle_packet(pkt, src_addr, time.monotonic(), len(raw_packet))
                    self.sock.settimeout(0.0)

                self.sock.settimeout(0.01)
                now = time.monotonic()

                if not self.joined and (now - self.last_join_sent >= self.ttl_sec):
                    self._send_join(now)

                if self.known_peers:
                    if now - self.last_heartbeat >= self.heartbeat_interval:
                        self._send_heartbeats(now)
                    if (
                        not self.completed
                        and self.chunks
                        and (now - self.last_gossip >= self.gossip_interval)
                    ):
                        self._broadcast_bitmap(now)

                # Check 500 ms TTL timeouts, update/prune dead bitmaps, and fail over
                for cid, (old_pid, _, sent_at) in list(self.inflight.items()):
                    if cid in self.chunks:
                        self.inflight.pop(cid, None)
                        continue
                    if now - sent_at >= self.ttl_sec:
                        self.timeouts += 1
                        if old_pid != SERVER_ID:
                            self.peer_timeouts_total[old_pid] = (
                                self.peer_timeouts_total.get(old_pid, 0) + 1
                            )
                            consec = self.peer_consecutive_timeouts.get(old_pid, 0) + 1
                            self.peer_consecutive_timeouts[old_pid] = consec
                            if consec >= 2:
                                # Prune unresponsive peer's stale bitmap
                                self.peer_bitmaps.pop(old_pid, None)
                        new_pid, new_addr = self._select_best_peer(
                            cid, exclude_peer=old_pid
                        )
                        self._request_chunk(cid, new_pid, new_addr, now)

                if not self.completed:
                    missing = [
                        cid
                        for cid in range(self.num_chunks)
                        if cid not in self.chunks and cid not in self.inflight
                    ]
                    slice_step = max(1, self.num_chunks // self.peer_count_hint)
                    offset = ((self.peer_id - 1) * slice_step) % self.num_chunks
                    missing.sort(key=lambda c: (c - offset) % self.num_chunks)

                    peer_avail = [
                        cid
                        for cid in missing
                        if self._select_best_peer(cid)[0] != SERVER_ID
                    ]
                    srv_only = [
                        cid
                        for cid in missing
                        if self._select_best_peer(cid)[0] == SERVER_ID
                    ]
                    ordered = peer_avail + srv_only

                    while ordered and len(self.inflight) < self.window_size:
                        cid = ordered.pop(0)
                        target_pid, target_addr = self._select_best_peer(cid)
                        self._request_chunk(cid, target_pid, target_addr, now)

                    if len(self.chunks) == self.num_chunks:
                        self.completed = True
                        self.completed_at_mono = now
                        self.completion_time_ms = (now - start_time) * 1000.0
                        self._send_map_complete(now)
                        print(
                            f"[PEER {self.peer_id}] COMPLETE in {self.completion_time_ms:.1f} ms | "
                            f"p2p={self.chunks_from_peers / self.num_chunks:.1%} "
                            f"({self.chunks_from_peers}/{self.num_chunks}), "
                            f"srv={self.chunks_from_server}, dups={self.duplicate_chunks}, "
                            f"timeouts={self.timeouts}"
                        )
                else:
                    if not self.verified_ack and (now - self.last_complete_sent >= self.ttl_sec):
                        self._send_map_complete(now)
                    elif (
                        self.verified_ack
                        and self.completed_at_mono is not None
                        and (now - self.completed_at_mono) >= self.linger_sec
                    ):
                        break

        except KeyboardInterrupt:
            print(f"\n[PEER {self.peer_id}] Interrupted by user.")
        finally:
            stats = self._build_stats()
            if self.stats_out:
                os.makedirs(os.path.dirname(self.stats_out) or ".", exist_ok=True)
                with open(self.stats_out, "w", encoding="utf-8") as fh:
                    json.dump(stats, fh, indent=2)
            self.logger.close()
            self.sock.close()

        return stats


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="P2P-CASP Real-UDP Peer Client")
    parser.add_argument("--id", type=int, default=1, help="Unique peer ID (>= 1)")
    parser.add_argument("--bind-host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=0)
    parser.add_argument("--server-host", default=DEFAULT_SERVER_ADDRESS[0])
    parser.add_argument("--server-port", type=int, default=DEFAULT_SERVER_ADDRESS[1])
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
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    peer = CASPUDPPeer(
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
        seed=args.seed,
    )
    peer.run(max_runtime_sec=args.max_runtime)


if __name__ == "__main__":
    main()
