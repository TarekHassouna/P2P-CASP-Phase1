"""P2P-CASP binary framing, protocol constants, and chunk bitmap helpers.

Pure Python implementation using only the standard `struct` module (no sockets).
Header layout (14 bytes, network byte order `!HBBHHHHH`):
  - Protocol_ID    (2 bytes, uint16)
  - Version        (1 byte,  uint8)
  - Message_Type   (1 byte,  uint8)
  - Sequence_Num   (2 bytes, uint16)
  - Peer_ID        (2 bytes, uint16)
  - Payload_Length (2 bytes, uint16)
  - Chunk_ID       (2 bytes, uint16)
  - Time_to_live   (2 bytes, uint16, milliseconds)
"""

from __future__ import annotations

import struct
from typing import Iterable

PROTOCOL_ID = 20
VERSION = 1
TTL_MS = 500
MAX_DATAGRAM_SIZE = 1200

MSG_JOIN = 1
MSG_PEER_LIST = 2
MSG_PEER_HEARTBEAT = 3
MSG_CHUNK_BITMAP = 4
MSG_CHUNK_REQ = 5
MSG_CHUNK_DATA = 6
MSG_MAP_COMPLETE = 7

MSG_NAMES = {
    MSG_JOIN: "JOIN",
    MSG_PEER_LIST: "PEER_LIST",
    MSG_PEER_HEARTBEAT: "PEER_HEARTBEAT",
    MSG_CHUNK_BITMAP: "CHUNK_BITMAP",
    MSG_CHUNK_REQ: "CHUNK_REQ",
    MSG_CHUNK_DATA: "CHUNK_DATA",
    MSG_MAP_COMPLETE: "MAP_COMPLETE",
}

HEADER_STRUCT = struct.Struct("!HBBHHHHH")
HEADER_SIZE = HEADER_STRUCT.size  # 14 bytes
MAX_PAYLOAD_SIZE = MAX_DATAGRAM_SIZE - HEADER_SIZE  # 1186 bytes

TOTAL_CHUNKS = 256
CHUNK_SIZE = 16  # 256 chunks * 16 bytes = 4096 bytes (64x64 1-byte map tiles)
BITMAP_SIZE = TOTAL_CHUNKS // 8  # 32 bytes
SERVER_ID = 0


def encode_packet(
    msg_type: int,
    seq_num: int,
    peer_id: int,
    payload: bytes = b"",
    chunk_id: int = 0,
    ttl: int = TTL_MS,
) -> bytes:
    """Pack a P2P-CASP 14-byte binary header and payload into raw bytes."""
    if msg_type not in MSG_NAMES:
        raise ValueError(f"Unknown msg_type: {msg_type}")
    if len(payload) > MAX_PAYLOAD_SIZE:
        raise ValueError(f"Payload too large: {len(payload)} > {MAX_PAYLOAD_SIZE}")
    header = HEADER_STRUCT.pack(
        PROTOCOL_ID,
        VERSION,
        msg_type,
        seq_num & 0xFFFF,
        peer_id & 0xFFFF,
        len(payload),
        chunk_id & 0xFFFF,
        ttl & 0xFFFF,
    )
    return header + payload


def decode_packet(raw_bytes: bytes) -> dict:
    """Unpack and validate a raw P2P-CASP packet."""
    if len(raw_bytes) < HEADER_SIZE:
        raise ValueError(
            f"Packet smaller than {HEADER_SIZE}-byte header: got {len(raw_bytes)} bytes"
        )

    proto_id, version, msg_type, seq_num, peer_id, payload_len, chunk_id, ttl = (
        HEADER_STRUCT.unpack_from(raw_bytes)
    )

    if proto_id != PROTOCOL_ID:
        raise ValueError(f"Unknown Protocol_ID: {proto_id}")
    if version != VERSION:
        raise ValueError(f"Unsupported Version: {version}")
    if msg_type not in MSG_NAMES:
        raise ValueError(f"Unknown Message_Type: {msg_type}")

    payload = raw_bytes[HEADER_SIZE:]
    if len(payload) != payload_len:
        raise ValueError(
            f"Payload length mismatch: expected {payload_len}, got {len(payload)}"
        )

    return {
        "protocol_id": proto_id,
        "version": version,
        "msg_type": msg_type,
        "seq_num": seq_num,
        "peer_id": peer_id,
        "payload_len": payload_len,
        "chunk_id": chunk_id,
        "ttl": ttl,
        "payload": payload,
    }


def chunks_to_bitmap(chunk_ids: Iterable[int]) -> bytes:
    """Encode chunk availability (0..255) into a 32-byte bitfield."""
    bits = bytearray(BITMAP_SIZE)
    for cid in chunk_ids:
        if not 0 <= cid < TOTAL_CHUNKS:
            raise ValueError(f"Chunk ID out of range: {cid}")
        bits[cid // 8] |= 1 << (cid % 8)
    return bytes(bits)


def bitmap_to_chunks(bitmap_bytes: bytes) -> set[int]:
    """Decode a 32-byte bitfield into a set of owned chunk IDs."""
    if len(bitmap_bytes) != BITMAP_SIZE:
        raise ValueError(
            f"Bitmap must be exactly {BITMAP_SIZE} bytes, got {len(bitmap_bytes)}"
        )
    owned: set[int] = set()
    for cid in range(TOTAL_CHUNKS):
        if bitmap_bytes[cid // 8] & (1 << (cid % 8)):
            owned.add(cid)
    return owned


def encode_peer_list(peer_ids: Iterable[int]) -> bytes:
    """Serialize a sorted list of uint16 peer IDs."""
    sorted_ids = sorted(peer_ids)
    return struct.pack(f"!{len(sorted_ids)}H", *sorted_ids)


def decode_peer_list(payload: bytes) -> list[int]:
    """Deserialize uint16 peer IDs from a PEER_LIST payload."""
    if len(payload) % 2 != 0:
        raise ValueError(f"Invalid PEER_LIST payload length: {len(payload)}")
    count = len(payload) // 2
    if count == 0:
        return []
    return list(struct.unpack(f"!{count}H", payload))


def encode_timestamp(ts_ms: float) -> bytes:
    """Serialize a 64-bit IEEE 754 timestamp in milliseconds."""
    return struct.pack("!d", ts_ms)


def decode_timestamp(payload: bytes) -> float:
    """Deserialize a 64-bit IEEE 754 timestamp in milliseconds."""
    if len(payload) != 8:
        raise ValueError(f"Invalid timestamp payload length: {len(payload)}")
    return struct.unpack("!d", payload)[0]
