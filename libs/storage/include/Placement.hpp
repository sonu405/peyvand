#pragma once

#include "Chunker.hpp"
#include "Sha256.hpp"

#include <array>
#include <cstdint>
#include <vector>

namespace peyvand::storage {

//peer id uses the same 16 bytes as the peer application
using PeerId = std::array<uint8_t, 16>;

constexpr uint32_t kDefaultReplicas = 2;

//holders for each chunk ordered by placement score
struct FilePlacement {
    std::vector<std::vector<PeerId>> holders;
};

//higher scores rank first
uint64_t placementScore(const Hash& fileId, uint32_t chunkIndex, const PeerId& peer);

//rank peers independently of input order
std::vector<PeerId> rankPeers(const Hash& fileId, uint32_t chunkIndex,
                              const std::vector<PeerId>& peers);

//select the top peers for this chunk
std::vector<PeerId> pickHolders(const Hash& fileId, uint32_t chunkIndex,
                                const std::vector<PeerId>& peers,
                                uint32_t replicas = kDefaultReplicas);

//assign chunks while keeping a full copy off each peer
FilePlacement planFile(const FileManifest& manifest, const std::vector<PeerId>& peers,
                       uint32_t replicas = kDefaultReplicas);

//count this peer's assigned chunks
uint32_t chunksHeldBy(const FilePlacement& plan, const PeerId& peer);

//check whether this peer holds every chunk
bool holdsWholeFile(const FilePlacement& plan, const PeerId& peer);

} //namespace peyvand::storage
