"""P2P-CASP Peer / Client implementation.

Implements:
  - Swarm JOIN with retry on packet loss
  - Periodic PEER_HEARTBEAT RTT measurement
  - 32-byte CHUNK_BITMAP gossip
  - Lowest-RTT peer selection with server fallback
  - Duplicate chunk suppression
  - 500 ms TTL timeout re-requesting from an alternate peer
  - SHA-256 MAP_COMPLETE reporting with ACK retry
"""

from __future__ import annotations

import hashlib

from network import ManualNetwork
from utilities import (
    MSG_CHUNK_BITMAP,
    MSG_CHUNK_DATA,
    MSG_CHUNK_REQ,
    MSG_JOIN,
    MSG_MAP_COMPLETE,
    MSG_PEER_HEARTBEAT,
    MSG_PEER_LIST,
    SERVER_ID,
    TOTAL_CHUNKS,
    TTL_MS,
    bitmap_to_chunks,
    chunks_to_bitmap,
    decode_packet,
    decode_peer_list,
    decode_timestamp,
    encode_packet,
    encode_timestamp,
)


class CASPPeer:
    """Swarm peer that fetches and shares map chunks over ManualNetwork."""

    def __init__(
        self,
        peer_id: int,
        net: ManualNetwork,
        max_inflight: int = 4,
        peer_count_hint: int = 4,
    ) -> None:
        self.peer_id = peer_id
        self.net = net
        self.net.register(peer_id)

        self.max_inflight = max_inflight
        self.peer_count_hint = max(1, peer_count_hint)
        self.seq = 0

        # Swarm state
        self.joined = False
        self.last_join_sent_ms = -TTL_MS
        self.known_peers: set[int] = set()
        self.peer_bitmaps: dict[int, set[int]] = {}
        self.peer_rtt: dict[int, float] = {}
        self.peer_consecutive_timeouts: dict[int, int] = {}

        # Periodic maintenance timers
        self.last_heartbeat_ms = -1000.0
        self.last_gossip_ms = -1000.0
        self.heartbeat_interval_ms = 500.0
        self.gossip_interval_ms = 350.0

        # Map assembly state
        self.chunks: dict[int, bytes] = {}
        self.inflight: dict[int, tuple[int, float]] = {}  # cid -> (target, sent_ms)
        self.completed = False
        self.verified_ack = False
        self.last_complete_sent_ms = -TTL_MS
        self.completion_time_ms: float | None = None
        self.map_hash: bytes | None = None

        # Metrics
        self.chunks_from_peers = 0
        self.chunks_from_server = 0
        self.duplicate_chunks = 0
        self.timeouts = 0
        self.requests_sent = 0

    def _next_seq(self) -> int:
        self.seq = (self.seq + 1) % 65536
        return self.seq

    def join_swarm(self) -> None:
        pkt = encode_packet(MSG_JOIN, self._next_seq(), self.peer_id)
        self.net.send(self.peer_id, SERVER_ID, pkt)
        self.last_join_sent_ms = self.net.now_ms

    def send_heartbeats(self) -> None:
        if not self.known_peers:
            return
        ts = encode_timestamp(self.net.now_ms)
        for pid in sorted(self.known_peers):
            pkt = encode_packet(
                MSG_PEER_HEARTBEAT,
                self._next_seq(),
                self.peer_id,
                ts,
                chunk_id=0,
            )
            self.net.send(self.peer_id, pid, pkt)
        self.last_heartbeat_ms = self.net.now_ms

    def broadcast_bitmap(self) -> None:
        if not self.known_peers:
            return
        bmap = chunks_to_bitmap(self.chunks.keys())
        for pid in sorted(self.known_peers):
            pkt = encode_packet(
                MSG_CHUNK_BITMAP,
                self._next_seq(),
                self.peer_id,
                bmap,
            )
            self.net.send(self.peer_id, pid, pkt)
        self.last_gossip_ms = self.net.now_ms

    def _select_best_peer(
        self, chunk_id: int, exclude_peer: int | None = None
    ) -> int:
        """Select the responsive peer holding `chunk_id` with lowest measured RTT."""
        candidates = [
            pid
            for pid in self.known_peers
            if pid != exclude_peer
            and chunk_id in self.peer_bitmaps.get(pid, set())
            and self.peer_consecutive_timeouts.get(pid, 0) < 2
        ]
        if not candidates:
            return SERVER_ID
        return min(candidates, key=lambda pid: (self.peer_rtt.get(pid, 9999.0), pid))

    def _request_chunk(self, chunk_id: int, target: int) -> None:
        req = encode_packet(
            MSG_CHUNK_REQ,
            self._next_seq(),
            self.peer_id,
            chunk_id=chunk_id,
        )
        self.net.send(self.peer_id, target, req)
        self.inflight[chunk_id] = (target, self.net.now_ms)
        self.requests_sent += 1

    def _send_map_complete(self) -> None:
        if self.map_hash is None:
            self.map_hash = hashlib.sha256(
                b"".join(self.chunks[i] for i in range(TOTAL_CHUNKS))
            ).digest()
        pkt = encode_packet(
            MSG_MAP_COMPLETE,
            self._next_seq(),
            self.peer_id,
            self.map_hash,
            chunk_id=0,
        )
        self.net.send(self.peer_id, SERVER_ID, pkt)
        self.last_complete_sent_ms = self.net.now_ms

    def step(self) -> None:
        if self.net.is_offline(self.peer_id):
            return

        # 1. Process incoming packets
        for src_id, raw_bytes in self.net.recv_ready(self.peer_id):
            try:
                pkt = decode_packet(raw_bytes)
            except ValueError:
                continue

            mtype = pkt["msg_type"]

            # Any packet received from a peer proves liveness
            if src_id != SERVER_ID:
                self.peer_consecutive_timeouts[src_id] = 0
                if src_id != self.peer_id:
                    self.known_peers.add(src_id)

            if mtype == MSG_PEER_LIST:
                self.joined = True
                ids = decode_peer_list(pkt["payload"])
                new_peers = {pid for pid in ids if pid != self.peer_id}
                if new_peers != self.known_peers:
                    self.known_peers.update(new_peers)
                    self.send_heartbeats()
                    self.broadcast_bitmap()

            elif mtype == MSG_PEER_HEARTBEAT:
                if pkt["chunk_id"] == 0:
                    # Echo back as pong (chunk_id=1 marks reply)
                    pong = encode_packet(
                        MSG_PEER_HEARTBEAT,
                        self._next_seq(),
                        self.peer_id,
                        pkt["payload"],
                        chunk_id=1,
                    )
                    self.net.send(self.peer_id, src_id, pong)
                else:
                    sent_ms = decode_timestamp(pkt["payload"])
                    self.peer_rtt[src_id] = max(0.0, self.net.now_ms - sent_ms)

            elif mtype == MSG_CHUNK_BITMAP:
                self.peer_bitmaps[src_id] = bitmap_to_chunks(pkt["payload"])

            elif mtype == MSG_CHUNK_REQ:
                cid = pkt["chunk_id"]
                if cid in self.chunks:
                    reply = encode_packet(
                        MSG_CHUNK_DATA,
                        self._next_seq(),
                        self.peer_id,
                        self.chunks[cid],
                        chunk_id=cid,
                    )
                    self.net.send(self.peer_id, src_id, reply)

            elif mtype == MSG_CHUNK_DATA:
                cid = pkt["chunk_id"]
                self.inflight.pop(cid, None)
                if cid in self.chunks:
                    self.duplicate_chunks += 1
                else:
                    self.chunks[cid] = pkt["payload"]
                    if src_id == SERVER_ID:
                        self.chunks_from_server += 1
                    else:
                        self.chunks_from_peers += 1

                    # Advertise newly acquired chunks every 8 chunks or on completion
                    if len(self.chunks) % 8 == 0 or len(self.chunks) == TOTAL_CHUNKS:
                        self.broadcast_bitmap()

            elif mtype == MSG_MAP_COMPLETE and src_id == SERVER_ID and pkt["chunk_id"] == 1:
                self.verified_ack = True

        # 2. Retry JOIN if initial JOIN/PEER_LIST was dropped
        if not self.joined and (self.net.now_ms - self.last_join_sent_ms >= TTL_MS):
            self.join_swarm()

        # 3. Periodic heartbeats & bitmap gossip
        if self.known_peers:
            if self.net.now_ms - self.last_heartbeat_ms >= self.heartbeat_interval_ms:
                self.send_heartbeats()
            if (
                not self.completed
                and self.chunks
                and self.net.now_ms - self.last_gossip_ms >= self.gossip_interval_ms
            ):
                self.broadcast_bitmap()

        # 4. Check for 500 ms TTL timeouts and fail over to an alternate peer
        for cid, (old_target, sent_at) in list(self.inflight.items()):
            if cid in self.chunks:
                self.inflight.pop(cid, None)
                continue
            if self.net.now_ms - sent_at >= TTL_MS:
                self.timeouts += 1
                if old_target != SERVER_ID:
                    self.peer_consecutive_timeouts[old_target] = (
                        self.peer_consecutive_timeouts.get(old_target, 0) + 1
                    )
                new_target = self._select_best_peer(cid, exclude_peer=old_target)
                self._request_chunk(cid, new_target)

        # 5. Request missing chunks (up to max_inflight parallel requests)
        if not self.completed:
            missing = [
                cid
                for cid in range(TOTAL_CHUNKS)
                if cid not in self.chunks and cid not in self.inflight
            ]
            # Offset starting slice per peer so peers seed disjoint initial chunks
            offset = ((self.peer_id - 1) * (TOTAL_CHUNKS // self.peer_count_hint)) % TOTAL_CHUNKS
            missing.sort(key=lambda c: (c - offset) % TOTAL_CHUNKS)

            # Prefer chunks already held by a peer to maximize P2P offload
            peer_available = [
                cid
                for cid in missing
                if self._select_best_peer(cid) != SERVER_ID
            ]
            server_only = [
                cid
                for cid in missing
                if self._select_best_peer(cid) == SERVER_ID
            ]
            ordered = peer_available + server_only

            while ordered and len(self.inflight) < self.max_inflight:
                cid = ordered.pop(0)
                target = self._select_best_peer(cid)
                self._request_chunk(cid, target)

            # 6. Check map completion
            if len(self.chunks) == TOTAL_CHUNKS:
                self.completed = True
                self.completion_time_ms = self.net.now_ms
                self._send_map_complete()
        elif not self.verified_ack:
            # Retry MAP_COMPLETE if the packet or server ACK was dropped
            if self.net.now_ms - self.last_complete_sent_ms >= TTL_MS:
                self._send_map_complete()
