# Storage integration with the peer application

This document explains the storage integration added to the live peer executable. The storage
library and its fake in-memory network are still useful for isolated library tests; the peer
executable now uses the real membership and reliable-message path through `StorageNode`.

## Runtime path

```text
StorageService
    | Network::send / Network::alivePeers
StorageNode
    | storage channel
ChannelMux
    | reliable frames, fragmentation and reassembly
Peer / ReliableTransport
```

Incoming storage messages follow the reverse path. `ChannelMux` reassembles a full message and
calls the registered storage-channel handler, which feeds its bytes to `StorageService`.

## Files changed or added

- `apps/peer/include/Peer.hpp`: read-only peer identity accessor.
- `apps/peer/include/StorageNode.hpp`, `apps/peer/src/StorageNode.cpp`: real storage network
  adapter and storage lifecycle forwarding.
- `apps/peer/include/commands.hpp`, `apps/peer/src/commands.cpp`: asynchronous terminal commands.
- `apps/peer/src/main.cpp`: storage object, recovery, periodic tick, and command-loop startup.
- `apps/peer/CMakeLists.txt`: compile the adapter/commands and link `peyvand::storage`.

## Function-by-function notes

### Peer identity

`Peer::peerId()` returns `const PeerID&` to the identity created or loaded by `Peer`. Returning a
const reference avoids copying while preventing callers from changing the identity. The storage
adapter needs this ID so its `Network::alivePeers()` result includes the local peer, as required by
the storage placement algorithm.

### `StorageNode`

`StorageNode::StorageNode(Peer&, path)` initializes the storage identity, chunk store, metadata
database, and `StorageService`. The database is stored at `storage/storage.sqlite`; `ChunkStore`
receives the storage root and creates its own `chunks/` and `tmp/` directories below it. The injected
clock uses steady-clock milliseconds so storage deadlines do not depend on wall-clock changes.

The constructor registers a handler on `ChannelMux::kStorage`. When a whole storage message has
been reassembled, this handler converts the sender ID and passes a byte span to
`StorageService::onMessage()`. It also registers the peer-up and peer-down callbacks described
below. These callbacks run on the same event-loop thread as storage, matching the service's
single-threaded contract.

`StorageNode::toStorageId(const PeerID&)` copies the peer's 16 raw ID bytes into the storage
library's 16-byte `PeerId` type. The two representations have the same byte layout.

`StorageNode::toPeerId(const PeerId&)` performs the reverse, length-checked conversion using
`PeerID::from_bytes`. It returns an optional so invalid input can be handled without constructing
an invalid peer identity.

`StorageNode::alivePeers()` begins with the local storage ID, then adds every currently established
peer from `PeerBook`. This is the membership snapshot used when storage chooses chunk holders.

`StorageNode::send(const PeerId&, vector<uint8_t>)` converts the destination ID, preserves the
message as binary bytes in a string, and sends it on `ChannelMux::kStorage`. The mux fragments
messages that exceed one reliable frame and the receiver reassembles them before calling storage.
Invalid IDs and messages that the mux refuses to queue are logged.

`StorageNode::recover()` forwards to `StorageService::recover()`. This reconciles database records
with verified chunks on disk and is called once before the event loop begins.

`StorageNode::tick()` forwards one periodic maintenance step to `StorageService::tick()`, which
handles timed-out work and storage rebalancing.

`StorageNode::peerJoined(const PeerID&)` informs storage that the member is available so storage
can rebalance. On the first established peer only, it also calls `startSync()` to request that
peer's current file manifests. The service tracks the request deadline and can try another live
peer if the first one does not respond.

`StorageNode::peerLeft(const PeerID&)` forwards the departure to storage. Storage removes the
departed peer's chunk-location claims, restarts affected downloads, replaces failed publish
replicas, and rebalances.

`StorageNode::service()` returns a reference to the integrated `StorageService`; terminal commands
use it to publish files and inspect manifests, replica locations, local chunks, and publish status.

### Terminal commands

`commandLoop(io_context&, Peer&, StorageNode&)` uses an Asio POSIX stream descriptor for standard
input, so it waits asynchronously without blocking networking. It accepts:

- `help`: list commands.
- `peers`: show established peer IDs and endpoints.
- `publish <path>`: start publishing a file and print its full hash.
- `files`: list available shared files, sizes, and chunk counts.
- `where <id-prefix>`: show known holders for each chunk of matching available files.
- `local`: list chunks this peer can read locally for known available files.
- `status <id-prefix>`: inspect an available file, or use the full 64-character hash printed by
  `publish` to check an active publish job.
- `quit` / `exit`: send graceful leave messages, save known peers, and stop the event loop.

The local helper `lower()` makes hash-prefix matching case-insensitive. `matchingFiles()` filters
the service's available manifest list by that prefix. `publishStatusName()` converts a publish
status to the short label shown by the commands. `printHelp()` prints usage and command descriptions.

### Startup and build wiring

In `main()`, `StorageNode` is constructed after `Peer`, `recover()` is called before networking
starts, and a 500 ms timer coroutine calls `tick()`. The peer-up callbacks are registered before
the event loop runs, so newly established peers immediately become visible to storage. The command
coroutine is also started on the same `io_context`.

`apps/peer/CMakeLists.txt` adds `StorageNode.cpp` and `commands.cpp` to the executable and links
`peyvand::storage`, allowing the peer app to use the storage library and its transitive headers and
libraries.

## Verification performed

In WSL, the peer executable compiled, all repository targets built, and the existing standalone
test suite passed: **80/80 tests**. The WSL system did not provide the `unofficial-sqlite3` CMake
package name required by `libs/core/CMakeLists.txt`, so a temporary package shim was placed inside
the ignored `build/wsl-debug` directory. No source CMake workaround or `.gitignore` change was made.

The tests exercise the storage library's fake network and storage behavior. They do not launch a
multi-process live peer cluster, so end-to-end runtime networking still needs a manual multi-peer
smoke test.
