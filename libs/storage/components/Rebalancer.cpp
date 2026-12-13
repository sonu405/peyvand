#include "Rebalancer.hpp"
#include "model/Placement.hpp"

#include <algorithm>

namespace peyvand::storage {

Rebalancer::Rebalancer(Context& context, Fetcher& fetcher) : ctx_(context), fetcher_(fetcher) {}

void Rebalancer::attach() {
    ctx_.events.fileKnown.connect([this](const Hash&) { rebalance(); });
    ctx_.events.inventoryChanged.connect([this](const Hash&) { rebalance(); });
    ctx_.events.chunkStored.connect([this](const Hash&, uint32_t) { rebalance(); });
    ctx_.net.peerUp().connect([this](const PeerID&) { rebalance(); });
    ctx_.net.peerDown().connect([this](const PeerID&) { rebalance(); });
}

void Rebalancer::rebalance() {
    for (const Hash& file : ctx_.db.listFiles(FileState::Available)) {
        rebalanceFile(file);
    }
}

void Rebalancer::rebalanceFile(const Hash& fileId) {
    const auto manifest = ctx_.db.getManifest(fileId);
    if (!manifest || ctx_.db.getState(fileId) != FileState::Available) { return; }
    FilePlacement plan;
    try {
        plan = planFile(*manifest, ctx_.net.alivePeers(), ctx_.config.replicas);
    } catch (const std::invalid_argument&) { return; }

    for (uint32_t index = 0; index < manifest->chunkCount(); ++index) {
        const auto& desired = plan.holders[index];
        const bool shouldHold =
            std::find(desired.begin(), desired.end(), ctx_.self) != desired.end();
        if (!shouldHold || ctx_.db.hasLocal(fileId, index) || fetcher_.pending(fileId, index)) {
            continue;
        }
        std::vector<PeerID> candidates = ctx_.inventory.holders(fileId, index);
        candidates.erase(std::remove(candidates.begin(), candidates.end(), ctx_.self),
                         candidates.end());
        if (candidates.empty()) { continue; }
        const FileManifest copy = *manifest;
        fetcher_.request(
            fileId, index,
            [this, copy](const Hash&, uint32_t chunk, std::span<const uint8_t> data) {
                return ctx_.storeChunk(copy, chunk, data);
            },
            std::move(candidates));
    }
}

void Rebalancer::tick() {
    const Millis now = ctx_.clock();
    if (now - lastRun_ < ctx_.config.rebalanceInterval) { return; }
    lastRun_ = now;
    rebalance();
}

} // namespace peyvand::storage
