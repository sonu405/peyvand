# Peyvand

Peer-to-peer file distribution and chat over UDP with reliable framing, peer exchange (PEX), and distributed chunk storage.

---

## Build Instructions

### Prerequisites
- CMake >= 4.00
- C++20 compiler (GCC / Clang)
- Ninja
- `vcpkg` with `VCPKG_ROOT` exported in your environment (for example, `export VCPKG_ROOT="$HOME/.local/share/vcpkg"`)

### Configure and Build

List available CMake presets:

```bash
cmake --list-presets
```

Configure and build the debug preset (installs dependencies via `vcpkg` on the first run):

```bash
cmake --preset debug
cmake --build --preset debug
```

For a release build, substitute `release` for `debug`.

---

## First-Time Running (Up to 4 Peers)

Each peer stores its identity, known peers, and chunks under its own `--data-dir` and binds to a UDP `--port`.

When starting from scratch, start one seed peer first (without a bootstrap file), create a bootstrap file pointing to that seed peer, and launch the remaining peers using `--bootstrap_file`. Once connected, peers automatically discover each other via Peer Exchange (PEX) and remember known peers in SQLite.

> **Note on file publishing:** Chunk placement defaults to 2 replicas per chunk and ensures no single peer holds every chunk, so **at least 3 live peers** (and a file larger than 64 KiB / at least 2 chunks) are required to publish a file.

### 1. Create the bootstrap file

```bash
mkdir -p build/data
cat << 'EOF' > build/data/bootstrap.txt
127.0.0.1:9001
EOF
```

### 2. Start Peer 1 (seed peer on port `9001`)

```bash
./build/debug/apps/peer/peyvand_peer --data-dir build/data/peer_1 --port 9001
```

### 3. Start Peers 2, 3, and 4 in separate terminals

**Peer 2 (port `9002`):**

```bash
./build/debug/apps/peer/peyvand_peer --data-dir build/data/peer_2 --port 9002 --bootstrap_file build/data/bootstrap.txt
```

**Peer 3 (port `9003`):**

```bash
./build/debug/apps/peer/peyvand_peer --data-dir build/data/peer_3 --port 9003 --bootstrap_file build/data/bootstrap.txt
```

**Peer 4 (port `9004`):**

```bash
./build/debug/apps/peer/peyvand_peer --data-dir build/data/peer_4 --port 9004 --bootstrap_file build/data/bootstrap.txt
```

---

## Interface Modes

- **TUI (default):** Launches the FTXUI interface with `Files` (publish, inspect chunk locations, download), `Peers`, `Chat`, and `Logs` tabs.
- **Line CLI (`--cli`):** Pass `--cli` to any peer command above to use the plain text command prompt (`help`, `peers`, `publish <path>`, `files`, `where <id-prefix>`, `local`, `status <file-id>`, `download <id-prefix> <outfile>`, `chat <msg>`, `quit`).

---

## Documentation

Detailed architecture, protocol, and storage notes live in `docs/`:
- [Implementation Details](docs/Implementation%20Details.md) — distributed storage design, bootstrapping/PEX, handshakes, Selective Repeat ARQ, and `tc netem` loss testing
- [Storage Peer Integration](docs/Storage%20Peer%20Integration.md) — `StorageNode` integration with `Peer`, `ChannelMux`, and `StorageService`
