"""P2P-CASP Server: Tracker, 50 kbps Rate-Limited Seeder, and State Authority."""

from __future__ import annotations

import hashlib

from network import ManualNetwork
from utilities import (
    CHUNK_SIZE,
    MSG_CHUNK_DATA,
    MSG_CHUNK_REQ,
    MSG_JOIN,
    MSG_MAP_COMPLETE,
    MSG_PEER_LIST,
    SERVER_ID,
    TOTAL_CHUNKS,
    decode_packet,
    encode_packet,
    encode_peer_list,
)


class CASPServer:
    """Authoritative tracker and rate-limited initial seeder for the 64x64 map."""

    def __init__(self, net: ManualNetwork, max_kbps: float = 50.0) -> None:
        self.net = net
        self.net.register(SERVER_ID)
        self.seq = 0
        self.peers: set[int] = set()
        self.verified_peers: set[int] = set()

        # Deterministic 64x64 map split into 256 chunks of 16 bytes each (4096 B)
        self.map_chunks: dict[int, bytes] = {
            cid: hashlib.sha256(f"chunk-{cid}".encode("utf-8")).digest()[:CHUNK_SIZE]
            for cid in range(TOTAL_CHUNKS)
        }
        self.expected_map_hash: bytes = hashlib.sha256(
            b"".join(self.map_chunks[i] for i in range(TOTAL_CHUNKS))
        ).digest()

        # Outbound bandwidth throttle (50 kbps = 6.25 bytes/ms)
        self.max_kbps = max_kbps
        self.bytes_per_ms = (max_kbps * 1000.0) / 8.0 / 1000.0
        self.next_send_allowed_ms = 0.0

        # Metrics
        self.chunks_served = 0
        self.bytes_served = 0
        self.throttled_requests = 0

    def _next_seq(self) -> int:
        self.seq = (self.seq + 1) % 65536
        return self.seq

    def _broadcast_peer_list(self) -> None:
        payload = encode_peer_list(self.peers)
        for pid in sorted(self.peers):
            reply = encode_packet(MSG_PEER_LIST, self._next_seq(), SERVER_ID, payload)
            self.net.send(SERVER_ID, pid, reply)

    def step(self) -> None:
        for src_id, raw_bytes in self.net.recv_ready(SERVER_ID):
            try:
                pkt = decode_packet(raw_bytes)
            except ValueError:
                continue

            mtype = pkt["msg_type"]

            if mtype == MSG_JOIN:
                is_new = src_id not in self.peers
                self.peers.add(src_id)
                if is_new:
                    self._broadcast_peer_list()
                else:
                    # Resend peer list directly to a peer retrying JOIN
                    payload = encode_peer_list(self.peers)
                    reply = encode_packet(
                        MSG_PEER_LIST, self._next_seq(), SERVER_ID, payload
                    )
                    self.net.send(SERVER_ID, src_id, reply)

            elif mtype == MSG_CHUNK_REQ:
                if self.net.now_ms < self.next_send_allowed_ms:
                    self.throttled_requests += 1
                    continue

                cid = pkt["chunk_id"]
                if cid in self.map_chunks:
                    data = self.map_chunks[cid]
                    reply = encode_packet(
                        MSG_CHUNK_DATA,
                        self._next_seq(),
                        SERVER_ID,
                        data,
                        chunk_id=cid,
                    )
                    self.net.send(SERVER_ID, src_id, reply)
                    self.chunks_served += 1
                    self.bytes_served += len(reply)
                    self.next_send_allowed_ms = (
                        self.net.now_ms + len(reply) / self.bytes_per_ms
                    )

            elif mtype == MSG_MAP_COMPLETE:
                if pkt["payload"] == self.expected_map_hash:
                    self.verified_peers.add(src_id)
                    # Acknowledge verification (chunk_id=1 marks server ACK)
                    ack = encode_packet(
                        MSG_MAP_COMPLETE,
                        self._next_seq(),
                        SERVER_ID,
                        b"",
                        chunk_id=1,
                    )
                    self.net.send(SERVER_ID, src_id, ack)
