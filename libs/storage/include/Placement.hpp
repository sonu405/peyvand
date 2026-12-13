#pragma once

#include "Chunker.hpp"
#include "Sha256.hpp"

#include "PeerID.hpp"
#include <array>
#include <cstdint>
#include <vector>

namespace peyvand::storage {

constexpr uint32_t kDefaultReplicas = 2;

//holders for each chunk ordered by placement score
struct FilePlacement {
    std::vector<std::vector<PeerID>> holders;
};

//higher scores rank first
uint64_t placementScore(const Hash& fileId, uint32_t chunkIndex, const PeerID& peer);

//rank peers independently of input order
std::vector<PeerID> rankPeers(const Hash& fileId, uint32_t chunkIndex,
                              const std::vector<PeerID>& peers);

//select the top peers for this chunk
std::vector<PeerID> pickHolders(const Hash& fileId, uint32_t chunkIndex,
                                const std::vector<PeerID>& peers,
                                uint32_t replicas = kDefaultReplicas);

//assign chunks while keeping a full copy off each peer
FilePlacement planFile(const FileManifest& manifest, const std::vector<PeerID>& peers,
                       uint32_t replicas = kDefaultReplicas);

//count this peer's assigned chunks
uint32_t chunksHeldBy(const FilePlacement& plan, const PeerID& peer);

//check whether this peer holds every chunk
bool holdsWholeFile(const FilePlacement& plan, const PeerID& peer);

} //namespace peyvand::storage
