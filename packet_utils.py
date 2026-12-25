import csv
import hashlib
import os
import random
import socket
import struct
import time

# ==========================================
# PROTOCOL CONSTANTS (Enhanced from TA Video)
# ==========================================
MAGIC = b"CN"
VERSION = 1
TTL_MS = 500
MAX_DATAGRAM_SIZE = 1200  # HEADER + PAYLOAD

# MSG_TYPE =>> 7 P2P-CASP message types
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

# HEADER =>> MAGIC(2b) + VERSION(1b) + MSG_TYPE(1b) + SEQ_NUM(2b) + PEER_ID(2b) + LEN_PAYLOAD(2b) + CHUNK_ID(2b) + TTL_MS(2b)
HEADER = struct.Struct("!2sBBHHHHH")
HEADER_SIZE = HEADER.size  # 14 bytes
MAX_PAYLOAD_SIZE = MAX_DATAGRAM_SIZE - HEADER_SIZE  # 1186 bytes

# PEER_LIST binary entry =>> PEER_ID(2b) + IPv4(4b) + PORT(2b)
PEER_ENTRY = struct.Struct("!H4sH")

SERVER_ID = 0
SERVER_ADDRESS = ("127.0.0.1", 50000)

TOTAL_CHUNKS = 256
BITMAP_SIZE = TOTAL_CHUNKS // 8  # 32 bytes (256 bits)
CHUNK_DIGEST_SIZE = 16           # 16-byte SHA-256 prefix
DEFAULT_CHUNK_DATA_SIZE = 16     # 64x64 map (4096 B / 256 chunks = 16 B)
NO_CHUNK = 0xFFFF


# ==========================================
# PACKET ENCODE & DECODE (TA Style)
# ==========================================
def encode_packet(msg_type, seq_num, peer_id, payload=b"", chunk_id=NO_CHUNK, ttl_ms=TTL_MS):
    # HEADER SIZE + PAYLOAD LEN <= MAX_DATAGRAM_SIZE
    if msg_type not in MSG_NAMES:
        raise ValueError(f"Unknown message type: {msg_type}")
    if HEADER.size + len(payload) > MAX_DATAGRAM_SIZE:
        raise ValueError("Datagram is too large")

    header = HEADER.pack(
        MAGIC, VERSION, msg_type,
        seq_num & 0xFFFF, peer_id & 0xFFFF,
        len(payload), chunk_id & 0xFFFF, ttl_ms & 0xFFFF,
    )
    # packet => header + payload
    return header + payload


def decode_packet(packet):
    if len(packet) < HEADER.size:
        raise ValueError("Packet is too short")

    magic, version, msg_type, seq_num, peer_id, payload_len, chunk_id, ttl_ms = (
        HEADER.unpack_from(packet)
    )
    if magic != MAGIC:
        raise ValueError("Unknown protocol")
    if version != VERSION:
        raise ValueError("Unsupported protocol version")
    if msg_type not in MSG_NAMES:
        raise ValueError("Unknown message type")

    payload = packet[HEADER.size:]
    if payload_len != len(payload):
        raise ValueError("Payload len does not match the payload_len from header")

    return msg_type, seq_num, peer_id, chunk_id, ttl_ms, payload


# ==========================================
# BITMAP, PEER LIST, HEARTBEAT & SHA-256 HELPERS
# ==========================================
def chunks_to_bitmap(chunk_ids):
    bits = bytearray(BITMAP_SIZE)
    for cid in chunk_ids:
        bits[cid // 8] |= 1 << (cid % 8)
    return bytes(bits)


def bitmap_to_chunks(bitmap_bytes):
    if len(bitmap_bytes) != BITMAP_SIZE:
        raise ValueError("Invalid bitmap size")
    return {cid for cid in range(TOTAL_CHUNKS) if bitmap_bytes[cid // 8] & (1 << (cid % 8))}


def encode_peer_list(peers):
    return b"".join(
        PEER_ENTRY.pack(pid & 0xFFFF, socket.inet_aton(ip), port & 0xFFFF)
        for pid, (ip, port) in sorted(peers.items())
    )


def decode_peer_list(payload):
    if len(payload) % PEER_ENTRY.size != 0:
        raise ValueError("Invalid peer list length")
    peers = {}
    for offset in range(0, len(payload), PEER_ENTRY.size):
        pid, ip_bytes, port = PEER_ENTRY.unpack_from(payload, offset)
        peers[pid] = (socket.inet_ntoa(ip_bytes), port)
    return peers


def encode_timestamp(ts_sec):
    return struct.pack("!d", ts_sec)


def decode_timestamp(payload):
    if len(payload) != 8:
        raise ValueError("Invalid timestamp length")
    return struct.unpack("!d", payload)[0]


def generate_chunks(num_chunks=TOTAL_CHUNKS, chunk_data_size=DEFAULT_CHUNK_DATA_SIZE, seed=2026):
    chunks = {}
    for cid in range(num_chunks):
        rng = random.Random(seed + cid)
        raw_data = bytes(rng.getrandbits(8) for _ in range(chunk_data_size))
        digest = hashlib.sha256(raw_data).digest()[:CHUNK_DIGEST_SIZE]
        chunks[cid] = digest + raw_data
    return chunks


def verify_chunk(payload, expected_data_size=None):
    if len(payload) <= CHUNK_DIGEST_SIZE:
        return False
    if expected_data_size is not None and len(payload) != CHUNK_DIGEST_SIZE + expected_data_size:
        return False
    digest, raw_data = payload[:CHUNK_DIGEST_SIZE], payload[CHUNK_DIGEST_SIZE:]
    return hashlib.sha256(raw_data).digest()[:CHUNK_DIGEST_SIZE] == digest


def compute_map_hash(chunks, num_chunks):
    hasher = hashlib.sha256()
    for cid in range(num_chunks):
        hasher.update(chunks[cid])
    return hasher.digest()


# ==========================================
# SIMPLE CSV PACKET LOGGER
# ==========================================
class PacketLogger:
    def __init__(self, node_name, log_dir="logs"):
        os.makedirs(log_dir, exist_ok=True)
        self.file = open(os.path.join(log_dir, f"{node_name}.csv"), "w", newline="", encoding="utf-8")
        self.writer = csv.writer(self.file)
        self.writer.writerow(
            ["timestamp_ms", "direction", "msg_type", "seq_num", "peer_id", "chunk_id", "payload_len", "remote_addr"]
        )

    def log(self, direction, msg_type, seq_num, peer_id, chunk_id, payload_len, addr):
        cid_str = "N/A" if chunk_id == NO_CHUNK else str(chunk_id)
        self.writer.writerow([
            f"{time.time() * 1000.0:.3f}", direction, MSG_NAMES.get(msg_type, str(msg_type)),
            seq_num, peer_id, cid_str, payload_len, f"{addr[0]}:{addr[1]}",
        ])
        self.file.flush()

    def close(self):
        if not self.file.closed:
            self.file.close()
