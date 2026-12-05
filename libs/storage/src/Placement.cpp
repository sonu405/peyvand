#include "Placement.hpp"

#include <algorithm>
#include <map>
#include <stdexcept>

namespace peyvand::storage {

namespace {

// Peers sorted by id with duplicates removed, so every machine starts from the same list.
std::vector<PeerId> normalize(const std::vector<PeerId>& peers) {
    std::vector<PeerId> sorted = peers;
    std::sort(sorted.begin(), sorted.end());
    sorted.erase(std::unique(sorted.begin(), sorted.end()), sorted.end());
    return sorted;
}

bool contains(const std::vector<PeerId>& list, const PeerId& peer) {
    return std::find(list.begin(), list.end(), peer) != list.end();
}

} // namespace

uint64_t placementScore(const Hash& fileId, uint32_t chunkIndex, const PeerId& peer) {
    std::array<uint8_t, 32 + 4 + 16> input{};
    std::copy(fileId.begin(), fileId.end(), input.begin());
    input[32] = static_cast<uint8_t>(chunkIndex >> 24);
    input[33] = static_cast<uint8_t>(chunkIndex >> 16);
    input[34] = static_cast<uint8_t>(chunkIndex >> 8);
    input[35] = static_cast<uint8_t>(chunkIndex);
    std::copy(peer.begin(), peer.end(), input.begin() + 36);

    Hash digest = sha256(input);
    uint64_t score = 0;
    for (size_t i = 0; i < 8; ++i) {
        score = (score << 8) | digest[i];
    }
    return score;
}

std::vector<PeerId> rankPeers(const Hash& fileId, uint32_t chunkIndex,
                              const std::vector<PeerId>& peers) {
    std::vector<PeerId> ranked = normalize(peers);
    std::map<PeerId, uint64_t> scores;
    for (const PeerId& peer : ranked) {
        scores[peer] = placementScore(fileId, chunkIndex, peer);
    }
    std::sort(ranked.begin(), ranked.end(), [&](const PeerId& a, const PeerId& b) {
        if (scores[a] != scores[b]) {
            return scores[a] > scores[b];
        }
        return a < b;
    });
    return ranked;
}

std::vector<PeerId> pickHolders(const Hash& fileId, uint32_t chunkIndex,
                                const std::vector<PeerId>& peers, uint32_t replicas) {
    std::vector<PeerId> ranked = rankPeers(fileId, chunkIndex, peers);
    if (ranked.size() > replicas) {
        ranked.resize(replicas);
    }
    return ranked;
}

FilePlacement planFile(const FileManifest& manifest, const std::vector<PeerId>& peers,
                       uint32_t replicas) {
    std::vector<PeerId> alive = normalize(peers);
    uint32_t chunkCount = manifest.chunkCount();

    if (replicas < 2) {
        throw std::invalid_argument("need at least 2 replicas per chunk");
    }
    if (alive.size() < static_cast<size_t>(replicas) + 1) {
        throw std::invalid_argument("not enough peers: need at least replicas + 1");
    }
    if (chunkCount < 2) {
        throw std::invalid_argument(
            "a file needs at least 2 chunks to avoid one peer holding it all");
    }
    // Every peer may hold at most chunkCount - 1 chunks, so the total slots must fit.
    if (static_cast<uint64_t>(replicas) * chunkCount >
        static_cast<uint64_t>(alive.size()) * (chunkCount - 1)) {
        throw std::invalid_argument("too few chunks for this many replicas and peers");
    }

    FilePlacement plan;
    plan.holders.reserve(chunkCount);
    std::map<PeerId, uint32_t> held;
    for (const PeerId& peer : alive) {
        held[peer] = 0;
    }
    for (uint32_t i = 0; i < chunkCount; ++i) {
        plan.holders.push_back(pickHolders(manifest.fileId, i, alive, replicas));
        for (const PeerId& peer : plan.holders[i]) {
            ++held[peer];
        }
    }

    // Fix any peer that holds every chunk. Peers are visited in sorted order, so the result
    // is the same on every machine.
    for (const PeerId& full : alive) {
        if (held[full] != chunkCount) {
            continue;
        }
        // Try this peer's chunks from weakest claim (lowest score) to strongest.
        std::vector<uint32_t> order(chunkCount);
        for (uint32_t i = 0; i < chunkCount; ++i) {
            order[i] = i;
        }
        std::sort(order.begin(), order.end(), [&](uint32_t a, uint32_t b) {
            uint64_t sa = placementScore(manifest.fileId, a, full);
            uint64_t sb = placementScore(manifest.fileId, b, full);
            if (sa != sb) {
                return sa < sb;
            }
            return a < b;
        });

        bool fixed = false;
        for (uint32_t index : order) {
            // Best-ranked peer that lacks this chunk and would not become a full holder.
            for (const PeerId& candidate : rankPeers(manifest.fileId, index, alive)) {
                if (contains(plan.holders[index], candidate)) {
                    continue;
                }
                if (held[candidate] + 1 >= chunkCount) {
                    continue;
                }
                std::vector<PeerId>& list = plan.holders[index];
                std::replace(list.begin(), list.end(), full, candidate);
                --held[full];
                ++held[candidate];
                fixed = true;
                break;
            }
            if (fixed) {
                break;
            }
        }
        if (!fixed) {
            throw std::invalid_argument("cannot place chunks so that no peer holds the whole file");
        }
    }
    return plan;
}

uint32_t chunksHeldBy(const FilePlacement& plan, const PeerId& peer) {
    uint32_t count = 0;
    for (const std::vector<PeerId>& list : plan.holders) {
        if (contains(list, peer)) {
            ++count;
        }
    }
    return count;
}

bool holdsWholeFile(const FilePlacement& plan, const PeerId& peer) {
    return !plan.holders.empty() && chunksHeldBy(plan, peer) == plan.holders.size();
}

} // namespace peyvand::storage
