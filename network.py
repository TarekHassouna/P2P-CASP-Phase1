"""Manual in-memory packet network for P2P-CASP (zero socket imports).

Delivers raw encoded P2P-CASP byte datagrams between nodes with configurable
one-way link latencies (symmetric or asymmetric), random packet loss, and
simulated peer churn (offline/online toggling).

To migrate to real UDP sockets for Wireshark / netem experiments later, only
this transport layer needs to be replaced—the protocol framing, server, and
peer logic remain unchanged.
"""

from __future__ import annotations

import random
from collections import defaultdict, deque


class ManualNetwork:
    """Simulated datagram channel passing raw bytes between registered nodes."""

    def __init__(
        self,
        loss_rate: float = 0.0,
        seed: int = 42,
        default_latency_ms: float = 10.0,
    ) -> None:
        self.rng = random.Random(seed)
        self.loss_rate = loss_rate
        self.default_latency_ms = default_latency_ms
        self.inboxes: dict[int, deque[tuple[float, int, bytes]]] = {}
        self.base_latencies: dict[tuple[int, int], float] = {}
        self.offline_nodes: set[int] = set()
        self.now_ms: float = 0.0

        # Network-level telemetry
        self.packets_sent: int = 0
        self.packets_dropped: int = 0
        self.bytes_sent_by_node: dict[int, int] = defaultdict(int)

    def register(self, node_id: int) -> None:
        self.inboxes[node_id] = deque()

    def set_latency(
        self,
        node_a: int,
        node_b: int,
        one_way_ms: float,
        bidirectional: bool = True,
    ) -> None:
        self.base_latencies[(node_a, node_b)] = one_way_ms
        if bidirectional:
            self.base_latencies[(node_b, node_a)] = one_way_ms

    def set_offline(self, node_id: int, offline: bool = True) -> None:
        """Toggle whether a node can send or receive packets (peer churn)."""
        if offline:
            self.offline_nodes.add(node_id)
            if node_id in self.inboxes:
                self.inboxes[node_id].clear()
        else:
            self.offline_nodes.discard(node_id)

    def is_offline(self, node_id: int) -> bool:
        return node_id in self.offline_nodes

    def send(self, src_id: int, dst_id: int, raw_bytes: bytes) -> None:
        if src_id in self.offline_nodes or dst_id not in self.inboxes:
            return

        self.packets_sent += 1
        self.bytes_sent_by_node[src_id] += len(raw_bytes)

        if dst_id in self.offline_nodes:
            self.packets_dropped += 1
            return

        if self.loss_rate > 0.0 and self.rng.random() < self.loss_rate:
            self.packets_dropped += 1
            return

        delay = self.base_latencies.get((src_id, dst_id), self.default_latency_ms)
        deliver_at = self.now_ms + delay
        self.inboxes[dst_id].append((deliver_at, src_id, raw_bytes))

    def recv_ready(self, node_id: int) -> list[tuple[int, bytes]]:
        """Return all raw datagrams that have arrived at `node_id` by `now_ms`."""
        if node_id in self.offline_nodes or node_id not in self.inboxes:
            return []

        ready: list[tuple[int, bytes]] = []
        remaining: deque[tuple[float, int, bytes]] = deque()
        inbox = self.inboxes[node_id]

        while inbox:
            deliver_at, src_id, raw_bytes = inbox.popleft()
            if deliver_at <= self.now_ms:
                ready.append((src_id, raw_bytes))
            else:
                remaining.append((deliver_at, src_id, raw_bytes))

        self.inboxes[node_id] = remaining
        return ready

    def advance(self, delta_ms: float) -> None:
        self.now_ms += delta_ms
