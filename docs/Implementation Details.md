# Implementation Details

## Generating Packet Loss for Testing

Introduce artificial loss, delay, reordering, and duplication on loopback:

```bash
sudo tc qdisc add dev lo root netem loss 30% delay 20ms 10ms reorder 25% duplicate 5%
```

Change parameters:

```bash
sudo tc qdisc change dev lo root netem loss 30% delay 20ms 10ms reorder 25% duplicate 5%
```

Verify or remove:

```bash
tc qdisc show dev lo
sudo tc qdisc del dev lo root
```

## Distributed Storage

The storage library runs inside each peer process. `StorageNode` adapts the library's `Network` interface to live peer membership and reliable messages:

```text
StorageService
    | Network::send / Network::alivePeers
StorageNode
    | storage channel
ChannelMux
    | reliable frames, fragmentation and reassembly
Peer / ReliableTransport
```

`StorageNode::alivePeers()` returns the local peer ID together with currently established peer IDs. Peer IDs and storage IDs are both 16-byte values; the adapter converts between these types. Storage messages are encoded as binary data, sent on `ChannelMux::kStorage`, reassembled by the receiving mux, then passed to `StorageService::onMessage()`.

### File and chunk layout

The storage root is `<data-dir>/storage/`. It contains `storage.sqlite` for manifests, chunk locations, and local chunk records, plus `chunks/` for chunk data. The service uses a 64 KiB chunk size and two replicas per chunk by default.

| Value | Meaning |
| --- | --- |
| File ID | SHA-256 of the complete file. It is 32 bytes and displayed as 64 hexadecimal characters. |
| Chunk index | Zero-based position of the chunk in the file. |
| Chunk hash | SHA-256 of one chunk, stored in the manifest and checked against chunk bytes. |
| Holder ID | Peer ID recorded as storing a replica of that chunk. |

The manifest records the file name, size, chunk size, file ID, and ordered chunk hashes. Placement uses the file ID, chunk index, and peer IDs to choose holders deterministically. Each chunk is assigned to two distinct peers, and the placement planner checks that no peer receives every chunk. Publishing therefore requires at least three live peers and a file containing at least two chunks.

### Publish and membership flow

1. `publish <path>` builds the manifest and plans chunk holders from the current live-peer list.
2. The service sends each assigned chunk to its holders. A receiver checks the chunk against the manifest hash and writes it to `ChunkStore` before returning a storage acknowledgement.
3. The publisher records acknowledged locations and reports `complete` when every chunk has the requested replica count. The file manifest is then announced to peers.
4. On startup, `StorageNode::recover()` reconciles metadata with verified chunks on disk. A 500 ms maintenance tick handles timeouts and rebalancing.
5. When a peer joins, the storage callback starts manifest synchronization with a live peer. The joining peer records the manifests and takes its assigned chunk share.
6. When a peer leaves or times out, the storage callback removes its location claims and triggers rebalancing so missing replicas can be copied from another holder.

Peer-up and peer-down callbacks are registered before the peer event loop starts. Storage message handling, membership callbacks, and periodic maintenance run on the peer's `io_context` thread.

### Storage commands (`--cli` mode)

| Command | Behavior |
| --- | --- |
| `publish <path>` | Start publishing a local file and print its file ID. |
| `status <full-file-id>` | Show the status of this peer's publish job. |
| `files` | List known available manifests, file sizes, and chunk counts. |
| `where <file-id-or-prefix>` | Show each chunk index and the short IDs of its recorded holders. |
| `local` | List chunks this peer can read and verify locally. |

For example, `chunk 0: 0631 f542` means that peers with short IDs `0631` and `f542` are recorded as the two holders of chunk zero. Use `peers` to map short IDs to full peer IDs. The full file ID printed by `publish` can be passed to `status`; a prefix can be used with `where` and `files`.

## Bootstrapping + PEX

We store three tiers of peer knowledge:

| Tier | Where | Meaning |
| --- | --- | --- |
| Candidate | memory (and optionally disk) | An address learned from bootstrap or PEX, never handshaken. Unverified. |
| Known | SQLite | A peer you completed a handshake with at least once. The persistent address book. |
| Established | memory only (`sessions_`) | A live session right now. Gone on restart. |

A peer moves candidate -> known on its first successful handshake, and known -> established on every new session.

## Handshakes

Currently 2-way (`SYN` -> `SYN_ACK`); planned future work is 3-way with a challenge nonce.

Why 3-way instead of 2-way:

```text
A --SYN--> B      B: "A is at this endpoint" -> Known + Established
A <-SYN_ACK- B
```

- **Identity hijack**: An attacker sends a `SYN` with a real peer's `sender_id` from its own endpoint, overwriting that peer's endpoint.
- **Poisoned address book**: Known peers are persisted and later shared via PEX, so a forged entry gets saved and gossiped.

With a 3-way challenge:

```text
A --SYN-------------> B    B: half-open entry (id, endpoint, challenge), NOT Known
A <-SYN_ACK(challenge)- B
A --ACK(echo)--------> B   B: challenge matches -> Known + Established
```

| Message | Purpose |
| --- | --- |
| `SYN` | "I'm peer X, let's talk." |
| `SYN_ACK` | Reply carrying B's identity. Separate from transport `ACK`. |
| `RESET` | "I don't know you, re-handshake." Sent in reply to any non-SYN packet from a non-established sender. |
| `LEAVE` | Graceful end of session. |

### Bootstrap file format

Currently parsed as one IPv4 `ip:port` per line (`#` comments supported):

```text
# peyvand bootstrap list
127.0.0.1:9001
192.168.1.20:9000
```

### PEX

Two triggers:
1. After a handshake completes (in the `SYN_ACK` handler): sends `MESSAGE_TYPE_PEX_REQUEST`.
2. Periodically via `pexLoop` every `kPexInterval` (+/- 5 s jitter), sending `PexRequest` to every established peer.

### Session notes

If a packet arrives from a peer with a different `session_id` (or `session_id == 0`), `PeerBook::touch` rejects it and the dispatcher sends a `RESET` so the peer re-handshakes.

## Selective Repeat

| Scheme | In flight | On a loss |
| --- | --- | --- |
| Stop-and-wait | 1 | Resend that packet. The link sits idle while waiting. |
| Go-Back-N | up to N | Resend the lost packet and everything after it, even packets that arrived. |
| Selective Repeat | up to N | Resend only the lost packet. |

Drawback of Selective Repeat: receiver must buffer out-of-order packets and sender must track each packet individually.

### Sender state
- `base`: the oldest unacknowledged sequence number
- `next_seq`: the next number to assign
- For each packet in `[base, base + W)`: its payload, send time, retry count, and an acked flag

The sender may transmit while `next_seq < base + W`. When the window is full, new messages wait in a queue.

### Receiver state
- `rcv_base`: the next sequence number it expects to be delivered
- A buffer for packets in `[rcv_base, rcv_base + W)` that arrived early

### Rules
1. The sender transmits packet `n` and starts a timer for that packet.
2. The receiver gets packet `n`:
   - If `n` is inside the window, store it and send `ACK(n)`.
   - If `n < rcv_base` (a duplicate already delivered), drop it but still send `ACK(n)`.
   - If `n` is beyond the window, drop it.
   - While the buffer holds `rcv_base`, deliver it to the application and advance `rcv_base`.
3. The sender gets `ACK(n)`: mark `n` acknowledged. If `n == base`, slide `base` forward to the next unacknowledged packet.
4. If a packet's timer expires, retransmit only that packet and restart its timer.

### Refinement notes
- Cumulative ACK + bitmap can cover multiple packets per ACK.
- Keep one timer per peer/flow aimed at the earliest deadline rather than one timer per packet.
- RFC 6298 timeout estimator: $\text{RTO} = \text{SRTT} + 4\,\text{RTTVAR}$ with exponential backoff, skipping RTT samples from retransmitted packets.
- Tie sequence spaces to a session (reset on each handshake) so a restarted peer's `seq = 0` is not mistaken for a duplicate.
