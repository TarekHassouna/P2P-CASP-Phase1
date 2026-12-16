"""Unit and integration tests for the pure-Python P2P-CASP implementation."""

from __future__ import annotations

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from run_experiment import run_scenario
from utilities import (
    BITMAP_SIZE,
    HEADER_SIZE,
    HEADER_STRUCT,
    MAX_PAYLOAD_SIZE,
    MSG_CHUNK_DATA,
    MSG_JOIN,
    PROTOCOL_ID,
    TOTAL_CHUNKS,
    TTL_MS,
    VERSION,
    bitmap_to_chunks,
    chunks_to_bitmap,
    decode_packet,
    decode_peer_list,
    decode_timestamp,
    encode_packet,
    encode_peer_list,
    encode_timestamp,
)


class TestFramingAndBitmap(unittest.TestCase):
    def test_header_size_is_14_bytes(self) -> None:
        self.assertEqual(HEADER_SIZE, 14)

    def test_encode_decode_roundtrip(self) -> None:
        payload = b"0123456789abcdef"
        raw = encode_packet(
            msg_type=MSG_CHUNK_DATA,
            seq_num=42,
            peer_id=3,
            payload=payload,
            chunk_id=128,
            ttl=TTL_MS,
        )
        self.assertEqual(len(raw), HEADER_SIZE + len(payload))
        pkt = decode_packet(raw)
        self.assertEqual(pkt["protocol_id"], PROTOCOL_ID)
        self.assertEqual(pkt["version"], VERSION)
        self.assertEqual(pkt["msg_type"], MSG_CHUNK_DATA)
        self.assertEqual(pkt["seq_num"], 42)
        self.assertEqual(pkt["peer_id"], 3)
        self.assertEqual(pkt["chunk_id"], 128)
        self.assertEqual(pkt["ttl"], TTL_MS)
        self.assertEqual(pkt["payload"], payload)

    def test_payload_size_limit(self) -> None:
        with self.assertRaises(ValueError):
            encode_packet(MSG_CHUNK_DATA, 1, 1, b"x" * (MAX_PAYLOAD_SIZE + 1))

    def test_decode_rejects_short_packet(self) -> None:
        with self.assertRaises(ValueError):
            decode_packet(b"\x00" * (HEADER_SIZE - 1))

    def test_decode_rejects_bad_protocol_id(self) -> None:
        bad = HEADER_STRUCT.pack(99, VERSION, MSG_JOIN, 1, 1, 0, 0, TTL_MS)
        with self.assertRaises(ValueError):
            decode_packet(bad)

    def test_decode_rejects_bad_version(self) -> None:
        bad = HEADER_STRUCT.pack(PROTOCOL_ID, 2, MSG_JOIN, 1, 1, 0, 0, TTL_MS)
        with self.assertRaises(ValueError):
            decode_packet(bad)

    def test_decode_rejects_length_mismatch(self) -> None:
        raw = encode_packet(MSG_CHUNK_DATA, 1, 1, b"hello", chunk_id=5)
        with self.assertRaises(ValueError):
            decode_packet(raw[:-1])

    def test_bitmap_roundtrip(self) -> None:
        owned = {0, 1, 7, 8, 63, 128, 255}
        bmap = chunks_to_bitmap(owned)
        self.assertEqual(len(bmap), BITMAP_SIZE)
        self.assertEqual(bitmap_to_chunks(bmap), owned)

    def test_peer_list_and_timestamp_helpers(self) -> None:
        encoded = encode_peer_list([4, 1, 3, 2])
        self.assertEqual(decode_peer_list(encoded), [1, 2, 3, 4])
        ts_raw = encode_timestamp(1234.5)
        self.assertAlmostEqual(decode_timestamp(ts_raw), 1234.5)


class TestSimulationScenarios(unittest.TestCase):
    def test_baseline_all_peers_verified_and_offload_server(self) -> None:
        res = run_scenario("baseline", loss_rate=0.0)
        self.assertEqual(res.verified_peers, [1, 2, 3, 4])
        for p in res.peers:
            self.assertTrue(p.completed)
            self.assertEqual(len(p.chunks), TOTAL_CHUNKS)
            self.assertGreater(p.chunks_from_peers, 0)

    def test_moderate_loss_recovers(self) -> None:
        res = run_scenario("moderate_loss", loss_rate=0.05)
        self.assertEqual(res.verified_peers, [1, 2, 3, 4])

    def test_asymmetric_delay_completes(self) -> None:
        res = run_scenario("asymmetric_delay", loss_rate=0.0, asymmetric=True)
        self.assertEqual(res.verified_peers, [1, 2, 3, 4])

    def test_peer_churn_online_peers_complete(self) -> None:
        res = run_scenario(
            "peer_churn", loss_rate=0.0, churn_peer_id=2, churn_at_ms=600.0
        )
        self.assertEqual(res.verified_peers, [1, 3, 4])


if __name__ == "__main__":
    unittest.main()
