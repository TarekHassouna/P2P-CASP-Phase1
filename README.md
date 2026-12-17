# P2P-CASP — Enhanced Real-UDP Implementation

An enhanced **Peer-to-Peer Chunk-Assisted State Protocol (P2P-CASP)** built directly on the 3-file Custom UDP socket architecture (`packet_utils.py`, `custom_udp_server.py`, `custom_udp_client.py`) using Python standard libraries only (`socket`, `struct`, `hashlib`, `csv`, `time`).

## Enhancements Over the Basic UDP Demo

| Baseline Demo (10-Byte UDP) | Enhanced P2P-CASP (This Branch) |
| --- | --- |
| 10-byte header (`!2sBBHHH`) | **14-byte header** (`!2sBBHHHHH`) adding `CHUNK_ID` and `TTL_MS` (still `<= 16 B`) |
| 2 message types (`DATA`, `ACK`) | **7 protocol messages** (`JOIN`, `PEER_LIST`, `HEARTBEAT`, `CHUNK_BITMAP`, `CHUNK_REQ`, `CHUNK_DATA`, `MAP_COMPLETE`) |
| Single client -> server message | **Multi-peer P2P swarm** over real loopback UDP sockets (`127.0.0.1:50000..50004`) |
| No data integrity check | **Per-chunk 16-byte SHA-256 verification** + full map SHA-256 `MAP_COMPLETE` verification |
| Single 2 s timeout & exit | **500 ms TTL timeout failover**, duplicate suppression, EWMA RTT lowest-latency peer selection, and **50 kbps server rate throttling** |
| Console prints only | **Packet-level CSV traces** (`logs/server_log.csv`, `logs/peer_<id>_log.csv`) + automated experiment runner (`run_swarm.py`) |

> Also fixes the draft framing pitfalls (`HEADER.unpack_from(packet)` instead of `unpack`, `packet[HEADER.size:]` slice instead of single-byte index, and decoding received responses).

## Binary Packet Format (14-Byte Header)

Every UDP datagram uses network byte order (`!2sBBHHHHH`) and respects `MAX_DATAGRAM_SIZE = 1200` bytes:

| Offset | Field | Size | Format | Description |
| --- | --- | --- | --- | --- |
| `0..1` | `MAGIC` | 2 bytes | `2s` | `b"CN"` (`43 4e` in Wireshark) |
| `2` | `VERSION` | 1 byte | `B` | Protocol version (`1`) |
| `3` | `MSG_TYPE` | 1 byte | `B` | `1` JOIN, `2` PEER_LIST, `3` HEARTBEAT, `4` CHUNK_BITMAP, `5` CHUNK_REQ, `6` CHUNK_DATA, `7` MAP_COMPLETE |
| `4..5` | `SEQ_NUM` | 2 bytes | `H` | Per-sender wrapping sequence number |
| `6..7` | `PEER_ID` | 2 bytes | `H` | `0` for server, `1..N` for peers |
| `8..9` | `PAYLOAD_LEN` | 2 bytes | `H` | Payload length in bytes (`<= 1186`) |
| `10..11` | `CHUNK_ID` | 2 bytes | `H` | Chunk ID (`0..255`), reply flag (`0`/`1`), or `0xFFFF` |
| `12..13` | `TTL_MS` | 2 bytes | `H` | Request timeout / TTL in milliseconds (`500`) |

## Project Files

- `packet_utils.py` — 14-byte header framing, 32-byte chunk bitmaps, binary `PEER_LIST` pack/unpack, SHA-256 chunk generator/verifier, and CSV `PacketLogger`.
- `custom_udp_server.py` — Real UDP tracker, 50 kbps rate-limited initial seeder, and SHA-256 state verifier (`127.0.0.1:50000`).
- `custom_udp_client.py` — Real UDP peer implementing `JOIN`, RTT heartbeats, bitmap gossip, lowest-RTT peer selection, 500 ms failover, and P2P chunk serving.
- `run_swarm.py` — Launches 1 server + 4 peer UDP processes across `baseline`, `moderate_loss`, `asymmetric_delay`, and `peer_churn` scenarios and writes `logs/experiment_summary.csv`.
- `tests/test_packet_utils.py` — Unit tests and real loopback UDP integration test.

## How to Run

### Option 1: Automated 4-Peer Swarm (Recommended)

```bash
# Baseline 4-peer swarm on 127.0.0.1:50000..50004
python run_swarm.py --scenario baseline

# Run all 4 scenarios (baseline, moderate_loss, asymmetric_delay, peer_churn)
python run_swarm.py --scenario all
```

### Option 2: Separate Terminals (Great for Live TA Demo)

Terminal 1 (Server):
```bash
python custom_udp_server.py --port 50000 --chunks 256 --rate-kbps 50
```

Terminals 2–5 (Peers 1..4):
```bash
python custom_udp_client.py --id 1 --port 50001 --server-port 50000
python custom_udp_client.py --id 2 --port 50002 --server-port 50000
python custom_udp_client.py --id 3 --port 50003 --server-port 50000
python custom_udp_client.py --id 4 --port 50004 --server-port 50000
```

### Run Unit & Real-UDP Loopback Tests

```bash
python -m unittest discover -s tests -v
```

## Inspecting Traffic in Wireshark

1. Open **Wireshark** and start capturing on **Adapter for loopback traffic capture** (Windows) or **`lo`** (Linux/WSL2).
2. Run `python run_swarm.py --scenario baseline` (or start server + peers manually).
3. Stop the capture and apply one of these display filters:
   - Server traffic only: `udp.port == 50000`
   - Full server + 4-peer P2P swarm: `udp.port >= 50000 and udp.port <= 50004`
4. Click any UDP packet and inspect **Data** in the packet bytes pane:
   - Bytes `0..1`: `43 4e` (`CN` magic keyword)
   - Byte `2`: `01` (Version 1)
   - Byte `3`: `01`..`07` (Message Type: `01`=JOIN, `02`=PEER_LIST, `03`=HEARTBEAT, `04`=CHUNK_BITMAP, `05`=CHUNK_REQ, `06`=CHUNK_DATA, `07`=MAP_COMPLETE)
   - Bytes `4..13`: `SEQ_NUM`, `PEER_ID`, `PAYLOAD_LEN`, `CHUNK_ID`, `TTL_MS` (`01 f4` = `500 ms`)
