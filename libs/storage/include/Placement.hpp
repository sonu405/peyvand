#pragma once

#include "Chunker.hpp"
#include "Sha256.hpp"

#include <array>
#include <cstdint>
#include <vector>

namespace peyvand::storage {

// Same 16 bytes as the repo's PeerID. Converting later is a plain byte copy.
using PeerId = std::array<uint8_t, 16>;

constexpr uint32_t kDefaultReplicas = 2;

// Who should store each chunk of one file. holders[i] lists the peers for chunk i, best first.
struct FilePlacement {
    std::vector<std::vector<PeerId>> holders;
};

// Score of one peer for one chunk: the first 8 bytes (big-endian) of
// SHA-256(fileId || chunkIndex as 4 bytes big-endian || peerId). Higher score wins.
uint64_t placementScore(const Hash& fileId, uint32_t chunkIndex, const PeerId& peer);

// All peers sorted best first for this chunk. Equal scores are ordered by peer id.
// The order of `peers` does not matter, and duplicate ids are ignored.
std::vector<PeerId> rankPeers(const Hash& fileId, uint32_t chunkIndex,
                              const std::vector<PeerId>& peers);

// The top `replicas` peers for this chunk.
std::vector<PeerId> pickHolders(const Hash& fileId, uint32_t chunkIndex,
                                const std::vector<PeerId>& peers,
                                uint32_t replicas = kDefaultReplicas);

// Placement for a whole file. Starts from pickHolders for every chunk, then makes sure no
// single peer ends up holding every chunk (moves that peer's weakest chunk to another peer).
// Throws std::invalid_argument if the rules cannot be met, for example fewer than
// replicas + 1 peers, or a file with fewer than 2 chunks.
FilePlacement planFile(const FileManifest& manifest, const std::vector<PeerId>& peers,
                       uint32_t replicas = kDefaultReplicas);

// How many chunks of the file this peer holds under the plan.
uint32_t chunksHeldBy(const FilePlacement& plan, const PeerId& peer);

// True if the plan gives this peer every chunk of the file.
bool holdsWholeFile(const FilePlacement& plan, const PeerId& peer);

} // namespace peyvand::storage
