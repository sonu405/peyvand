# Projects

## List Presets
cmake --list-presets

## Configure Debug
cmake --preset debug

## Build Debug
cmake --build --preset debug



./build/debug/apps/peer/peyvand_peer --data-dir build/data/peer_1 --port 9001
./build/debug/apps/peer/peyvand_peer --data-dir build/data/peer_1 --port 9001 --bootstrap_file=build/data/peer_1/bootstrapFile

Generating Loss

introduce loss with: sudo tc qdisc add dev lo root netem loss 30% delay 20ms 10ms reorder 25% duplicate 5%
changing loss with: sudo tc qdisc change dev lo root netem loss 30% delay 20ms 10ms reorder 25% duplicate 5%
verify: tc qdisc show dev lo
Remove with: tc qdisc del dev lo root

## Distributed Storage

The storage library runs inside each peer process. `StorageNode` adapts the library's `Network`
interface to live peer membership and reliable messages:

```text
StorageService
    | Network::send / Network::alivePeers
StorageNode
    | storage channel
ChannelMux
    | reliable frames, fragmentation and reassembly
Peer / ReliableTransport
```

`StorageNode::alivePeers()` returns the local peer ID together with currently established peer
IDs. Peer IDs and storage IDs are both 16-byte values; the adapter converts between these types.
Storage messages are encoded as binary data, sent on `ChannelMux::kStorage`, reassembled by the
receiving mux, then passed to `StorageService::onMessage()`.

### File and chunk layout

The storage root is `<data-dir>/storage/`. It contains `storage.sqlite` for manifests, chunk
locations, and local chunk records, plus `chunks/` for chunk data. The service uses a 64 KiB chunk
size and two replicas per chunk by default.

| Value | Meaning |
| --- | --- |
| File ID | SHA-256 of the complete file. It is 32 bytes and displayed as 64 hexadecimal characters. |
| Chunk index | Zero-based position of the chunk in the file. |
| Chunk hash | SHA-256 of one chunk, stored in the manifest and checked against chunk bytes. |
| Holder ID | Peer ID recorded as storing a replica of that chunk. |

The manifest records the file name, size, chunk size, file ID, and ordered chunk hashes. Placement
uses the file ID, chunk index, and peer IDs to choose holders deterministically. Each chunk is
assigned to two distinct peers, and the placement planner checks that no peer receives every
chunk. Publishing therefore requires at least three live peers and a file containing at least two
chunks.

### Publish and membership flow

1. `publish <path>` builds the manifest and plans chunk holders from the current live-peer list.
2. The service sends each assigned chunk to its holders. A receiver checks the chunk against the
   manifest hash and writes it to `ChunkStore` before returning a storage acknowledgement.
3. The publisher records acknowledged locations and reports `complete` when every chunk has the
   requested replica count. The file manifest is then announced to peers.
4. On startup, `StorageNode::recover()` reconciles metadata with verified chunks on disk. A
   500 ms maintenance tick handles timeouts and rebalancing.
5. When a peer joins, the storage callback starts manifest synchronization with a live peer. The
   joining peer records the manifests and takes its assigned chunk share.
6. When a peer leaves or times out, the storage callback removes its location claims and triggers
   rebalancing so missing replicas can be copied from another holder.

Peer-up and peer-down callbacks are registered before the peer event loop starts. Storage message
handling, membership callbacks, and periodic maintenance run on the peer's `io_context` thread.

### Storage commands

| Command | Behavior |
| --- | --- |
| `publish <path>` | Start publishing a local file and print its file ID. |
| `status <full-file-id>` | Show the status of this peer's publish job. |
| `files` | List known available manifests, file sizes, and chunk counts. |
| `where <file-id-or-prefix>` | Show each chunk index and the short IDs of its recorded holders. |
| `local` | List chunks this peer can read and verify locally. |

For example, `chunk 0: 0631 f542` means that peers with short IDs `0631` and `f542` are recorded
as the two holders of chunk zero. Use `peers` to map short IDs to full peer IDs. The full file ID
printed by `publish` can be passed to `status`; a prefix can be used with `where` and `files`.

# For Bootstrapping + PEX 
We need to store three tiers of peer knowledge

Tier	      Where	Meaning
Candidate	  memory (and optionally disk)	  An address learned from bootstrap or PEX, never handshaken. Unverified.
Known	      SQLite	                      A peer you completed a handshake with at least once. The persistent address book.
Established	  memory only (sessions_)	      A live session right now. Gone on restart.

A peer moves candidate → known on its first successful handshake, and known → established on every new session.

# Handshakes

We are doing 2 way for now. [TODO]: later 3 way

Why 3 way and not 2 way.

With 2 way:
A --SYN--> B      B: "A is at this endpoint" → Known + Established
A <-SYN_ACK- B

- Identity hijack. An attacker sends a SYN with a real peer's sender_id from its
own endpoint. With insert_or_assign, B overwrites that peer's endpoint.

- **Poisoned address book**: Known is persisted and later shared via PEX, so a
forged entry gets saved and gossiped to others.

A --SYN-------------> B    B: half-open entry (id, endpoint, challenge), NOT Known
A <-SYN_ACK(challenge)- B
A --ACK(echo)--------> B    B: challenge matches → Known + Established

B commits only after the peer proves it receives at that address. A attacker who
forges the source address never sees the SYN_ACK, so it can't echo the challenge

The challenge is what does the work. Without an unguessable value in the SYN_ACK
that the ACK must echo, the third packet proves nothing, because an attacker can
forge it as easily as the SYN. So 3-way without a nonce is mostly ceremony.

Message	Purpose
SYN	"I'm peer X, let's talk." Carries nothing beyond the packet's sender_id, for now.
SYN_ACK	Reply carrying B's identity. Name it differently from the spec's transport ACK so the two layers don't blur.
RESET	"I don't know you, re-handshake." Sent in reply to any non-SYN packet from a non-established sender.
LEAVE	Graceful end of session.

# Bootstrap file Fomrat
```
# peyvand bootstrap list
# one entry per line: [peer_id@]host:port

127.0.0.1:9001
192.168.1.20:9000
[::1]:9002
seed.example.org:9000
a3f9c1d2-7b4e-4c1a-9f20-5d8e1b6a0c33@10.0.0.5:9000   # pinned identity
```

# PEX
Two triggers: 
1.After a handshake completes, in both the SYN and SYN_ACK handlers: sendPacket(from, MESSAGE_TYPE_PEX_REQUEST, peyvand::PexRequest{});

2. Periodically, a coroutine like heartBeatsLoop with kPexInterval, sending a request to every established peer.


# NOTES
1. If we get a packet from a user with the same endpoint and peer_id but a different session_id, we don't cater its requests so that its forced to restart. 

WE can optionally send a reset.

# Selective Repeat
Scheme	            In flight   	On a loss
Stop-and-wait	    1	            Resend that packet. The link sits idle while waiting.
Go-Back-N	        up to N	        Resend the lost packet and everything after it, even packets that arrived.
Selective Repeat	up to N	        Resend only the lost packet.

Drawback of Selective Repeat: receiver must buffer out of order packets and sender much traack each packet individually.

For implementation, both the sender and receiver need to keep a window of sequence numbers.

### Sender state: 
- `base`: the oldest unacknowledged sequence number
- `next_seq`: the next number to assign
- For each packet in `[base, base + W)`: its payload, send time, retry count, and an acked flag

The sender may transmit while next_seq < base + W. When the window is full, new messages wait in a queue.


### Receiver State
- `rcv_base`: the next sequence number it expects to be delivered
- A buffer for packets in `[rcv_base, rcv_base + W)` that arrived early

### Simple Rules:
1. The sender transmits packet `n` and starts a timer for that packet.
2. The receiver gets packet n:
    - If n is inside the window, store it and send ACK(n).
    - If n < rcv_base (a duplicate of something already delivered), drop it but still send ACK(n), because the first ACK may have been the lost one.
    - If n is beyond the window, drop it.
    - While the buffer holds rcv_base, deliver it to the application and advance rcv_base. This is how a gap closing releases a run of buffered packets in order.

3. The sender gets ACK(n): mark n acknowledged. If n == base, slide base forward to the next unacknowledged packet.
4. If a packet's timer expires, retransmit only that packet and restart its timer. After a retry limit, report failure upward.


### Implementation Details
Details that matter in a real implementation
- ACK format. Per-packet ACKs are the textbook form. A common refinement is a
cumulative ACK plus a bitmap: "I have everything up to $a$, and also these
packets after it". One ACK can then cover many packets, and a lost ACK is
covered by the next one.

- Timers. Don't create one timer per packet. Keep one timer per peer and flow,
aimed at the earliest deadline.

- Timeout value. Start with a fixed value, then move to the RFC 6298 estimator:
$$\text{RTO} = \text{SRTT} + 4\,\text{RTTVAR}$$

with exponential backoff on each timeout, and no RTT samples from retransmitted packets.

- Flow control. The receiver's window size acts as flow control, since a slow
receiver simply stops sliding. Congestion control is out of scope for your
project.

- Bounded buffers. Cap both the send queue and the reorder buffer, and fail the

send when the queue is full.
- Session lifetime. Tie sequence spaces to a session (reset on each handshake),
so a restarted peer's sequence 1 isn't mistaken for a duplicate.


# Uploading Workflow
1. command: publish A
2. buildManifest(A)           reads the whole file once, hashes every chunk, produces the manifest + fileId
3. planFile(manifest, peers)  decides which 2 peers hold each chunk
4. for each chunk i, for each holder h:
       data = readChunk(A, manifest, i)      re-reads chunk i from the ORIGINAL file at A
       if h is me:   ChunkStore.put(...)     save locally
       else:         send StoreChunk(i, data) to h
5. holder h receives StoreChunk:
       ChunkStore.put(fileId, i, expectedHash, data)   verifies the hash, writes to disk
       db.markLocal + addLocation
       reply StorageAck(OK)
6. uploader counts ACKs; when every chunk has 2 confirmed holders → file is Available, announce it