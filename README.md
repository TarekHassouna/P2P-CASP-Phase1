# P2P-CASP — Peer-to-Peer Chunk-Assisted State Protocol

A pure-Python implementation of **P2P-CASP** built from scratch over raw binary datagrams with **zero `socket` imports** (using a modular in-memory transport layer that can be swapped directly for UDP sockets later for Wireshark `.pcap` captures and `netem` testing).

## Binary Packet Format (14-Byte Header)

Every datagram starts with a fixed **14-byte header** in network byte order (`!HBBHHHHH`), followed by a variable-length payload (capped at `MAX_DATAGRAM_SIZE = 1200` bytes):

| Field | Size | Struct Format | Description |
| --- | --- | --- | --- |
| `Protocol_ID` | 2 bytes | `H` | Protocol identifier (`20`) |
| `Version` | 1 byte | `B` | Protocol version (`1`) |
| `Message_Type` | 1 byte | `B` | `1` JOIN, `2` PEER_LIST, `3` PEER_HEARTBEAT, `4` CHUNK_BITMAP, `5` CHUNK_REQ, `6` CHUNK_DATA, `7` MAP_COMPLETE |
| `Sequence_Num` | 2 bytes | `H` | Per-sender wrapping sequence number |
| `Peer_ID` | 2 bytes | `H` | Sender ID (`0` for server, `1..N` for peers) |
| `Payload_Length` | 2 bytes | `H` | Payload byte length (`<= 1186`) |
| `Chunk_ID` | 2 bytes | `H` | Chunk index (`0..255`) or reply flag (`1`) |
| `Time_to_live` | 2 bytes | `H` | Request timeout / TTL in milliseconds (`500`) |

## Project Structure

- `utilities.py` — Protocol constants, `encode_packet` / `decode_packet`, 32-byte chunk bitmap (`256` chunks for the `64x64` map), and payload helpers.
- `network.py` — `ManualNetwork` in-memory datagram channel supporting symmetric/asymmetric latency, random packet loss, and peer churn (no `socket` usage).
- `server.py` — `CASPServer`: swarm tracker, 50 kbps rate-limited initial seeder, and SHA-256 map state verifier.
- `client.py` — `CASPPeer`: swarm `JOIN`, RTT heartbeat measurement, bitmap gossip, lowest-RTT peer selection, duplicate suppression, 500 ms TTL failover, and `MAP_COMPLETE`.
- `run_experiment.py` — Runs the 4 evaluation scenarios (`baseline`, `moderate_loss`, `asymmetric_delay`, `peer_churn`) and logs metrics to `results/metrics.csv`.
- `tests/test_protocol.py` — Unit and end-to-end tests (`unittest`).

## Usage

Run all 4 scenarios and generate `results/metrics.csv`:

```bash
python run_experiment.py
```

Run a single scenario:

```bash
python run_experiment.py --scenario moderate_loss
```

Run the test suite:

```bash
python -m unittest discover -s tests -v
```

## Migrating to Real UDP Sockets (Wireshark / `netem`)

All protocol framing (`utilities.py`), server state (`server.py`), and peer logic (`client.py`) operate strictly on raw `bytes`. When you are ready to capture Wireshark `.pcap` traces or run `tc netem` tests, replace only `ManualNetwork.send()` and `ManualNetwork.recv_ready()` in `network.py` with a standard UDP datagram transport.
