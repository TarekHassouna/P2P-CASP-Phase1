"""P2P-CASP Enhanced UDP Packet Utilities (packet_utils.py).

Directly enhances the baseline 10-byte Custom UDP header (!2sBBHHH) into a
14-byte P2P-CASP binary header (!2sBBHHHHH, <= 16 bytes MTU overhead):

  Field          Size     Format  Description
  ---------------------------------------------------------------------------
  MAGIC          2 bytes  2s      b"CN" (visible in Wireshark hex/ASCII pane)
  VERSION        1 byte   B       Protocol version (1)
  MSG_TYPE       1 byte   B       1..7 (JOIN..MAP_COMPLETE)
  SEQ_NUM        2 bytes  H       Per-sender wrapping sequence number
  PEER_ID        2 bytes  H       0 = Server, 1..65535 = Peers
  PAYLOAD_LEN    2 bytes  H       Payload byte length (<= 1186)
  CHUNK_ID       2 bytes  H       Chunk index (0..255), flag (0/1), or 0xFFFF
  TTL_MS         2 bytes  H       Timeout / TTL in milliseconds (default 500)

Fixes from baseline draft:
  - Uses HEADER.unpack_from(packet) instead of HEADER.unpack(packet)
  - Slices payload with packet[HEADER.size:] instead of packet[HEADER.size]
"""

from __future__ import annotations

import csv
import hashlib
import os
import random
import socket
import struct
import time
from typing import Iterable

MAGIC = b"CN"
PROTOCOL_ID = int.from_bytes(MAGIC, "big")  # 0x434E (17230)
VERSION = 1
TTL_MS = 500
MAX_DATAGRAM_SIZE = 1200  # HEADER + PAYLOAD <= 1200 bytes

MSG_JOIN = 1
MSG_PEER_LIST = 2
MSG_HEARTBEAT = 3
MSG_CHUNK_BITMAP = 4
MSG_CHUNK_REQ = 5
MSG_CHUNK_DATA = 6
MSG_MAP_COMPLETE = 7

MSG_NAMES = {
    MSG_JOIN: "JOIN",
    MSG_PEER_LIST: "PEER_LIST",
    MSG_HEARTBEAT: "HEARTBEAT",
    MSG_CHUNK_BITMAP: "CHUNK_BITMAP",
    MSG_CHUNK_REQ: "CHUNK_REQ",
    MSG_CHUNK_DATA: "CHUNK_DATA",
    MSG_MAP_COMPLETE: "MAP_COMPLETE",
}

# 14-byte header in network byte order
HEADER = struct.Struct("!2sBBHHHHH")
HEADER_SIZE = HEADER.size  # 14 bytes
MAX_PAYLOAD_SIZE = MAX_DATAGRAM_SIZE - HEADER_SIZE  # 1186 bytes

# Binary peer entry for PEER_LIST: peer_id(2B) + ipv4(4B) + port(2B) = 8 bytes
PEER_ENTRY = struct.Struct("!H4sH")

SERVER_ID = 0
DEFAULT_SERVER_ADDRESS = ("127.0.0.1", 50000)

TOTAL_CHUNKS = 256
BITMAP_SIZE = TOTAL_CHUNKS // 8  # 32 bytes (256 bits)
CHUNK_DIGEST_SIZE = 16  # 16-byte SHA-256 prefix per chunk
# 64x64 1-byte map grid = 4096 B / 256 chunks = 16 B raw + 16 B hash = 32 B payload (+ 14 B hdr = 46 B)
DEFAULT_CHUNK_DATA_SIZE = 16
NO_CHUNK = 0xFFFF


def encode_packet(
    msg_type: int,
    seq_num: int,
    peer_id: int,
    payload: bytes = b"",
    chunk_id: int = NO_CHUNK,
    ttl_ms: int = TTL_MS,
) -> bytes:
    """Pack a 14-byte P2P-CASP header + payload into raw UDP datagram bytes."""
    if msg_type not in MSG_NAMES:
        raise ValueError(f"Unknown message type: {msg_type}")
    if HEADER.size + len(payload) > MAX_DATAGRAM_SIZE:
        raise ValueError(
            f"Datagram too large: {HEADER.size + len(payload)} > {MAX_DATAGRAM_SIZE}"
        )

    header = HEADER.pack(
        MAGIC,
        VERSION,
        msg_type,
        seq_num & 0xFFFF,
        peer_id & 0xFFFF,
        len(payload),
        chunk_id & 0xFFFF,
        ttl_ms & 0xFFFF,
    )
    return header + payload


def decode_packet(packet: bytes) -> dict:
    """Unpack and validate a raw UDP datagram into a P2P-CASP packet dict."""
    if len(packet) < HEADER.size:
        raise ValueError(f"Packet too short: {len(packet)} < {HEADER.size}")

    magic, version, msg_type, seq_num, peer_id, payload_len, chunk_id, ttl_ms = (
        HEADER.unpack_from(packet)
    )

    if magic != MAGIC:
        raise ValueError(f"Unknown protocol magic: {magic!r}")
    if version != VERSION:
        raise ValueError(f"Unsupported protocol version: {version}")
    if msg_type not in MSG_NAMES:
        raise ValueError(f"Unknown message type: {msg_type}")

    payload = packet[HEADER.size:]
    if len(payload) != payload_len:
        raise ValueError(
            f"Payload length mismatch: header={payload_len}, actual={len(payload)}"
        )

    return {
        "magic": magic,
        "version": version,
        "msg_type": msg_type,
        "msg_name": MSG_NAMES[msg_type],
        "seq_num": seq_num,
        "peer_id": peer_id,
        "payload_len": payload_len,
        "chunk_id": chunk_id,
        "ttl_ms": ttl_ms,
        "payload": payload,
    }


def chunks_to_bitmap(chunk_ids: Iterable[int]) -> bytes:
    """Encode owned chunk IDs (0..255) into a 32-byte bitfield."""
    bits = bytearray(BITMAP_SIZE)
    for cid in chunk_ids:
        if not 0 <= cid < TOTAL_CHUNKS:
            raise ValueError(f"Chunk ID out of bitmap range (0..255): {cid}")
        bits[cid // 8] |= 1 << (cid % 8)
    return bytes(bits)


def bitmap_to_chunks(bitmap_bytes: bytes) -> set[int]:
    """Decode a 32-byte bitfield into a set of owned chunk IDs."""
    if len(bitmap_bytes) != BITMAP_SIZE:
        raise ValueError(
            f"Bitmap must be {BITMAP_SIZE} bytes, got {len(bitmap_bytes)}"
        )
    owned: set[int] = set()
    for cid in range(TOTAL_CHUNKS):
        if bitmap_bytes[cid // 8] & (1 << (cid % 8)):
            owned.add(cid)
    return owned


def encode_peer_list(peers: dict[int, tuple[str, int]]) -> bytes:
    """Pack {peer_id: (ip, port)} into compact 8-byte binary entries."""
    parts: list[bytes] = []
    for pid in sorted(peers):
        ip, port = peers[pid]
        parts.append(PEER_ENTRY.pack(pid & 0xFFFF, socket.inet_aton(ip), port & 0xFFFF))
    return b"".join(parts)


def decode_peer_list(payload: bytes) -> dict[int, tuple[str, int]]:
    """Unpack binary PEER_LIST payload into {peer_id: (ip, port)}."""
    if len(payload) % PEER_ENTRY.size != 0:
        raise ValueError(f"Invalid PEER_LIST payload length: {len(payload)}")
    peers: dict[int, tuple[str, int]] = {}
    for offset in range(0, len(payload), PEER_ENTRY.size):
        pid, ip_bytes, port = PEER_ENTRY.unpack_from(payload, offset)
        peers[pid] = (socket.inet_ntoa(ip_bytes), port)
    return peers


def encode_timestamp(ts_sec: float) -> bytes:
    """Serialize a 64-bit float timestamp (seconds) for RTT heartbeats."""
    return struct.pack("!d", ts_sec)


def decode_timestamp(payload: bytes) -> float:
    """Deserialize a 64-bit float timestamp (seconds) from a heartbeat."""
    if len(payload) != 8:
        raise ValueError(f"Invalid timestamp payload length: {len(payload)}")
    return struct.unpack("!d", payload)[0]


def generate_chunks(
    num_chunks: int = TOTAL_CHUNKS,
    chunk_data_size: int = DEFAULT_CHUNK_DATA_SIZE,
    seed: int = 2026,
) -> dict[int, bytes]:
    """Generate deterministic content-addressed map chunks (16B SHA-256 + data)."""
    if not 1 <= num_chunks <= TOTAL_CHUNKS:
        raise ValueError(f"num_chunks must be in 1..{TOTAL_CHUNKS}")
    payload_size = CHUNK_DIGEST_SIZE + chunk_data_size
    if HEADER_SIZE + payload_size > MAX_DATAGRAM_SIZE:
        raise ValueError(
            f"Chunk payload too large for MTU: {HEADER_SIZE + payload_size} > {MAX_DATAGRAM_SIZE}"
        )

    chunks: dict[int, bytes] = {}
    for cid in range(num_chunks):
        rng = random.Random(seed + cid)
        raw_data = bytes(rng.getrandbits(8) for _ in range(chunk_data_size))
        digest = hashlib.sha256(raw_data).digest()[:CHUNK_DIGEST_SIZE]
        chunks[cid] = digest + raw_data
    return chunks


def verify_chunk(payload: bytes, expected_data_size: int | None = None) -> bool:
    """Verify the 16-byte SHA-256 digest prefix of a received chunk payload."""
    if len(payload) <= CHUNK_DIGEST_SIZE:
        return False
    if expected_data_size is not None and len(payload) != CHUNK_DIGEST_SIZE + expected_data_size:
        return False
    digest, raw_data = payload[:CHUNK_DIGEST_SIZE], payload[CHUNK_DIGEST_SIZE:]
    return hashlib.sha256(raw_data).digest()[:CHUNK_DIGEST_SIZE] == digest


def compute_map_hash(chunks: dict[int, bytes], num_chunks: int) -> bytes:
    """Compute the authoritative 32-byte SHA-256 hash of the assembled map."""
    hasher = hashlib.sha256()
    for cid in range(num_chunks):
        hasher.update(chunks[cid])
    return hasher.digest()


class PacketLogger:
    """Packet-level CSV logger compatible with Wireshark timestamp correlation."""

    def __init__(self, node_name: str, log_dir: str = "logs") -> None:
        os.makedirs(log_dir, exist_ok=True)
        self.filepath = os.path.join(log_dir, f"{node_name}.csv")
        self._file = open(self.filepath, mode="w", newline="", encoding="utf-8")
        self._writer = csv.writer(self._file)
        self._writer.writerow(
            [
                "timestamp_ms",
                "direction",
                "msg_type",
                "seq_num",
                "peer_id",
                "chunk_id",
                "payload_len",
                "remote_addr",
            ]
        )

    def log(
        self,
        direction: str,
        msg_type: int,
        seq_num: int,
        peer_id: int,
        chunk_id: int,
        payload_len: int,
        addr: tuple[str, int],
    ) -> None:
        ts_ms = f"{time.time() * 1000.0:.3f}"
        cid_str = "N/A" if chunk_id == NO_CHUNK else str(chunk_id)
        self._writer.writerow(
            [
                ts_ms,
                direction,
                MSG_NAMES.get(msg_type, str(msg_type)),
                seq_num,
                peer_id,
                cid_str,
                payload_len,
                f"{addr[0]}:{addr[1]}",
            ]
        )
        self._file.flush()

    def close(self) -> None:
        if not self._file.closed:
            self._file.close()
