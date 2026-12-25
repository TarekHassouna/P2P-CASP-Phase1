"""Unit & Real-UDP loopback integration tests for P2P-CASP."""

import sys
import tempfile
import threading
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from custom_udp_client import run_client
from custom_udp_server import run_server
from packet_utils import *


class TestPacketUtils(unittest.TestCase):
    def test_header_is_14_bytes_with_cn_magic(self):
        self.assertEqual(HEADER_SIZE, 14)
        raw = encode_packet(MSG_JOIN, seq_num=1, peer_id=50)
        self.assertEqual(raw[:2], MAGIC)
        self.assertEqual(len(raw), 14)

    def test_encode_decode_roundtrip(self):
        payload = b"Hello P2P-CASP"
        raw = encode_packet(MSG_CHUNK_DATA, seq_num=7, peer_id=2, payload=payload, chunk_id=42, ttl_ms=TTL_MS)
        msg_type, seq_num, peer_id, chunk_id, ttl_ms, decoded_payload = decode_packet(raw)
        self.assertEqual(msg_type, MSG_CHUNK_DATA)
        self.assertEqual(seq_num, 7)
        self.assertEqual(peer_id, 2)
        self.assertEqual(chunk_id, 42)
        self.assertEqual(ttl_ms, TTL_MS)
        self.assertEqual(decoded_payload, payload)

    def test_validation_errors(self):
        with self.assertRaises(ValueError):
            encode_packet(MSG_CHUNK_DATA, 1, 1, b"x" * (MAX_PAYLOAD_SIZE + 1))
        with self.assertRaises(ValueError):
            decode_packet(b"short")
        bad_magic = HEADER.pack(b"XX", VERSION, MSG_JOIN, 1, 1, 0, 0, TTL_MS)
        with self.assertRaises(ValueError):
            decode_packet(bad_magic)
        bad_ver = HEADER.pack(MAGIC, 9, MSG_JOIN, 1, 1, 0, 0, TTL_MS)
        with self.assertRaises(ValueError):
            decode_packet(bad_ver)
        truncated = encode_packet(MSG_CHUNK_DATA, 1, 1, b"abcdef", chunk_id=0)[:-2]
        with self.assertRaises(ValueError):
            decode_packet(truncated)

    def test_bitmap_and_peer_list_roundtrip(self):
        owned = {0, 3, 8, 127, 255}
        bmap = chunks_to_bitmap(owned)
        self.assertEqual(len(bmap), BITMAP_SIZE)
        self.assertEqual(bitmap_to_chunks(bmap), owned)

        peers = {1: ("127.0.0.1", 50001), 2: ("127.0.0.1", 50002)}
        self.assertEqual(decode_peer_list(encode_peer_list(peers)), peers)

        ts = 12345.678
        self.assertAlmostEqual(decode_timestamp(encode_timestamp(ts)), ts)

    def test_chunk_sha256_verification(self):
        chunks = generate_chunks(num_chunks=4, chunk_data_size=64)
        self.assertTrue(verify_chunk(chunks[0], expected_data_size=64))
        corrupted = bytearray(chunks[0])
        corrupted[-1] ^= 0xFF
        self.assertFalse(verify_chunk(bytes(corrupted), expected_data_size=64))


class TestRealUDPLoopback(unittest.TestCase):
    def test_two_peers_complete_over_real_udp(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            ready = threading.Event()
            bound = {}
            srv_result = {}

            def on_bound(addr):
                bound["port"] = addr[1]
                ready.set()

            def start_srv():
                srv_result.update(
                    run_server(
                        host="127.0.0.1",
                        port=0,
                        num_chunks=16,
                        chunk_data_size=64,
                        rate_kbps=50.0,
                        expected_clients=2,
                        log_dir=tmpdir,
                        max_runtime_sec=15.0,
                        on_bound=on_bound,
                    )
                )

            srv_thread = threading.Thread(target=start_srv, daemon=True)
            srv_thread.start()
            self.assertTrue(ready.wait(timeout=5.0))

            peer_results = []

            def start_peer(pid):
                peer_results.append(
                    run_client(
                        peer_id=pid,
                        bind_port=0,
                        server_port=bound["port"],
                        num_chunks=16,
                        chunk_data_size=64,
                        peer_count_hint=2,
                        linger_sec=0.5,
                        log_dir=tmpdir,
                        max_runtime_sec=15.0,
                    )
                )

            t1 = threading.Thread(target=start_peer, args=(1,), daemon=True)
            t2 = threading.Thread(target=start_peer, args=(2,), daemon=True)
            t1.start()
            t2.start()
            t1.join(timeout=16.0)
            t2.join(timeout=16.0)
            srv_thread.join(timeout=16.0)

            self.assertEqual(srv_result.get("verified_peers"), [1, 2])
            self.assertEqual(len(peer_results), 2)
            for res in peer_results:
                self.assertTrue(res["completed"])
                self.assertTrue(res["verified"])
                self.assertEqual(res["chunks_received"], 16)


if __name__ == "__main__":
    unittest.main()
