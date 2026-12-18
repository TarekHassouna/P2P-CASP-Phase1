"""P2P-CASP Enhanced Real-UDP Server (custom_udp_server.py).

Runs over standard UDP sockets (AF_INET, SOCK_DGRAM) on 127.0.0.1:50000 by
default so all protocol traffic can be captured directly in Wireshark with:
    udp.port == 50000

Server responsibilities:
  1. Tracker        - Registers peers via MSG_JOIN and broadcasts MSG_PEER_LIST
  2. Initial Seeder - Serves content-addressed chunks under a 50 kbps throttle
  3. State Authority- Verifies full SHA-256 map hash on MSG_MAP_COMPLETE and
                      sends an explicit ACK (chunk_id=1)
"""

from __future__ import annotations

import argparse
import json
import os
import random
import socket
import time
from collections import deque

from packet_utils import (
    DEFAULT_CHUNK_DATA_SIZE,
    DEFAULT_SERVER_ADDRESS,
    MSG_CHUNK_DATA,
    MSG_CHUNK_REQ,
    MSG_JOIN,
    MSG_MAP_COMPLETE,
    MSG_PEER_LIST,
    NO_CHUNK,
    SERVER_ID,
    TOTAL_CHUNKS,
    PacketLogger,
    compute_map_hash,
    decode_packet,
    encode_packet,
    encode_peer_list,
    generate_chunks,
)


class CASPUDPServer:
    def __init__(
        self,
        host: str = DEFAULT_SERVER_ADDRESS[0],
        port: int = DEFAULT_SERVER_ADDRESS[1],
        num_chunks: int = TOTAL_CHUNKS,
        chunk_data_size: int = DEFAULT_CHUNK_DATA_SIZE,
        rate_kbps: float = 50.0,
        expected_clients: int = 0,
        drop_rate: float = 0.0,
        log_dir: str = "logs",
        stats_out: str | None = None,
        seed: int = 2026,
    ) -> None:
        self.address = (host, port)
        self.num_chunks = num_chunks
        self.chunk_data_size = chunk_data_size
        self.rate_kbps = rate_kbps
        self.expected_clients = expected_clients
        self.drop_rate = drop_rate
        self.stats_out = stats_out
        self.rng = random.Random(seed)

        self.chunks = generate_chunks(
            num_chunks=num_chunks, chunk_data_size=chunk_data_size, seed=seed
        )
        self.expected_map_hash = compute_map_hash(self.chunks, num_chunks)

        self.peers: dict[int, tuple[str, int]] = {}  # peer_id -> (ip, port)
        self.verified_peers: set[int] = set()
        self.seq = 0

        # Outbound pacing throttle (e.g., 50 kbps = 6250 bytes/sec)
        self.bytes_per_sec = (rate_kbps * 1000.0) / 8.0 if rate_kbps > 0 else 0.0
        self.next_send_allowed = 0.0
        self.send_queue: deque[tuple[tuple[str, int], int]] = deque()
        self.send_queue_keys: set[tuple[tuple[str, int], int]] = set()
        self.max_queue_size = 64

        # Metrics
        self.chunks_served = 0
        self.bytes_served = 0
        self.throttled_requests = 0
        self.rejected_packets = 0
        self.simulated_drops = 0

        self.logger = PacketLogger("server_log", log_dir=log_dir)
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.sock.bind(self.address)
        self.address = self.sock.getsockname()
        self.sock.settimeout(0.01)

    def _next_seq(self) -> int:
        self.seq = (self.seq + 1) % 65536
        return self.seq

    def _send(
        self,
        addr: tuple[str, int],
        msg_type: int,
        payload: bytes = b"",
        chunk_id: int = NO_CHUNK,
    ) -> int:
        seq_num = self._next_seq()
        raw = encode_packet(
            msg_type=msg_type,
            seq_num=seq_num,
            peer_id=SERVER_ID,
            payload=payload,
            chunk_id=chunk_id,
        )
        self.sock.sendto(raw, addr)
        self.logger.log(
            "SEND", msg_type, seq_num, SERVER_ID, chunk_id, len(payload), addr
        )
        return len(raw)

    def _drain_send_queue(self) -> None:
        """Pace queued CHUNK_DATA responses strictly at <= rate_kbps."""
        while self.send_queue:
            now = time.monotonic()
            if self.bytes_per_sec > 0 and now < self.next_send_allowed:
                break
            client_addr, cid = self.send_queue.popleft()
            self.send_queue_keys.discard((client_addr, cid))
            sent_bytes = self._send(
                client_addr,
                MSG_CHUNK_DATA,
                payload=self.chunks[cid],
                chunk_id=cid,
            )
            self.chunks_served += 1
            self.bytes_served += sent_bytes
            if self.bytes_per_sec > 0:
                self.next_send_allowed = max(now, self.next_send_allowed) + (
                    sent_bytes / self.bytes_per_sec
                )

    def _broadcast_peer_list(self) -> None:
        payload = encode_peer_list(self.peers)
        for pid, addr in sorted(self.peers.items()):
            self._send(addr, MSG_PEER_LIST, payload=payload)

    def _save_stats(self, elapsed_sec: float) -> None:
        if not self.stats_out:
            return
        os.makedirs(os.path.dirname(self.stats_out) or ".", exist_ok=True)
        stats = {
            "server_address": f"{self.address[0]}:{self.address[1]}",
            "num_chunks": self.num_chunks,
            "chunk_data_size": self.chunk_data_size,
            "rate_kbps": self.rate_kbps,
            "registered_peers": sorted(self.peers.keys()),
            "verified_peers": sorted(self.verified_peers),
            "chunks_served": self.chunks_served,
            "bytes_served": self.bytes_served,
            "achieved_kbps": round((self.bytes_served * 8.0 / 1000.0) / max(0.001, elapsed_sec), 2),
            "throttled_requests": self.throttled_requests,
            "rejected_packets": self.rejected_packets,
            "simulated_drops": self.simulated_drops,
            "elapsed_sec": round(elapsed_sec, 3),
        }
        with open(self.stats_out, "w", encoding="utf-8") as fh:
            json.dump(stats, fh, indent=2)

    def run(self, max_runtime_sec: float = 0.0, done_linger_sec: float = 1.5) -> dict:
        start_time = time.monotonic()
        all_verified_at: float | None = None
        print(
            f"[SERVER] Listening on UDP {self.address[0]}:{self.address[1]} | "
            f"chunks={self.num_chunks} ({self.chunk_data_size}B data + 16B hash) | "
            f"rate_limit={self.rate_kbps} kbps | drop_rate={self.drop_rate:.0%}"
        )

        try:
            while True:
                now = time.monotonic()
                if max_runtime_sec > 0 and (now - start_time) >= max_runtime_sec:
                    print("[SERVER] Reached max runtime, shutting down.")
                    break

                if (
                    self.expected_clients > 0
                    and len(self.verified_peers) >= self.expected_clients
                ):
                    if all_verified_at is None:
                        all_verified_at = now
                        print(
                            f"[SERVER] All {self.expected_clients} expected peers verified! "
                            f"Lingering {done_linger_sec:.1f}s for final ACKs..."
                        )
                    elif (now - all_verified_at) >= done_linger_sec:
                        print(
                            f"[SERVER] Shutdown complete | "
                            f"chunks_served={self.chunks_served}, bytes={self.bytes_served}B."
                        )
                        break

                self._drain_send_queue()

                try:
                    raw_packet, client_addr = self.sock.recvfrom(2048)
                except (socket.timeout, BlockingIOError, ConnectionResetError):
                    continue

                if self.drop_rate > 0.0 and self.rng.random() < self.drop_rate:
                    self.simulated_drops += 1
                    continue

                try:
                    pkt = decode_packet(raw_packet)
                except ValueError as err:
                    self.rejected_packets += 1
                    print(f"[SERVER] Rejected malformed packet from {client_addr}: {err}")
                    continue

                mtype = pkt["msg_type"]
                pid = pkt["peer_id"]
                self.logger.log(
                    "RECV",
                    mtype,
                    pkt["seq_num"],
                    pid,
                    pkt["chunk_id"],
                    pkt["payload_len"],
                    client_addr,
                )

                if mtype == MSG_JOIN:
                    is_new = self.peers.get(pid) != client_addr
                    self.peers[pid] = client_addr
                    if is_new:
                        print(
                            f"[SERVER] Peer {pid} joined from {client_addr} "
                            f"(active peers: {sorted(self.peers.keys())})"
                        )
                        self._broadcast_peer_list()
                    else:
                        payload = encode_peer_list(self.peers)
                        self._send(client_addr, MSG_PEER_LIST, payload=payload)

                elif mtype == MSG_CHUNK_REQ:
                    cid = pkt["chunk_id"]
                    if cid not in self.chunks:
                        continue

                    key = (client_addr, cid)
                    if key in self.send_queue_keys:
                        self.throttled_requests += 1
                        continue
                    if len(self.send_queue) >= self.max_queue_size:
                        self.throttled_requests += 1
                        continue

                    if self.bytes_per_sec > 0 and time.monotonic() < self.next_send_allowed:
                        self.throttled_requests += 1
                    self.send_queue.append(key)
                    self.send_queue_keys.add(key)
                    self._drain_send_queue()

                elif mtype == MSG_MAP_COMPLETE:
                    if pkt["payload"] == self.expected_map_hash:
                        if pid not in self.verified_peers:
                            self.verified_peers.add(pid)
                            print(
                                f"[SERVER] Peer {pid} MAP_COMPLETE VERIFIED "
                                f"({len(self.verified_peers)}"
                                f"{f'/{self.expected_clients}' if self.expected_clients else ''})"
                            )
                        # Send explicit verification ACK (chunk_id=1)
                        self._send(client_addr, MSG_MAP_COMPLETE, payload=b"OK", chunk_id=1)
                    else:
                        print(f"[SERVER] Peer {pid} MAP_COMPLETE HASH MISMATCH!")

        except KeyboardInterrupt:
            print("\n[SERVER] Interrupted by user.")
        finally:
            elapsed = time.monotonic() - start_time
            self._save_stats(elapsed)
            self.logger.close()
            self.sock.close()

        return {
            "verified_peers": sorted(self.verified_peers),
            "chunks_served": self.chunks_served,
            "bytes_served": self.bytes_served,
            "throttled_requests": self.throttled_requests,
        }


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="P2P-CASP Real-UDP Server")
    parser.add_argument("--host", default=DEFAULT_SERVER_ADDRESS[0])
    parser.add_argument("--port", type=int, default=DEFAULT_SERVER_ADDRESS[1])
    parser.add_argument("--chunks", type=int, default=TOTAL_CHUNKS)
    parser.add_argument("--chunk-size", type=int, default=DEFAULT_CHUNK_DATA_SIZE)
    parser.add_argument("--rate-kbps", type=float, default=50.0)
    parser.add_argument(
        "--expected-clients",
        type=int,
        default=0,
        help="Stop automatically after N peers verify (0 = run forever).",
    )
    parser.add_argument("--drop-rate", type=float, default=0.0)
    parser.add_argument("--log-dir", default="logs")
    parser.add_argument("--stats-out", default=None)
    parser.add_argument("--max-runtime", type=float, default=0.0)
    parser.add_argument("--seed", type=int, default=2026)
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    server = CASPUDPServer(
        host=args.host,
        port=args.port,
        num_chunks=args.chunks,
        chunk_data_size=args.chunk_size,
        rate_kbps=args.rate_kbps,
        expected_clients=args.expected_clients,
        drop_rate=args.drop_rate,
        log_dir=args.log_dir,
        stats_out=args.stats_out,
        seed=args.seed,
    )
    server.run(max_runtime_sec=args.max_runtime)


if __name__ == "__main__":
    main()
