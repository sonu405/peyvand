#include "Inventory.hpp"

#include <algorithm>

namespace peyvand::storage {

Inventory::Inventory(PeerID self) : self_(std::move(self)) {}

void Inventory::setPeer(const PeerID& peer, const Hash& file, Bitfield bits) {
    if (peer == self_) {
        local_.insert_or_assign(file, std::move(bits));
        return;
    }
    remote_[file].insert_or_assign(peer, std::move(bits));
}

void Inventory::markHave(const PeerID& peer, const Hash& file, uint32_t index) {
    if (peer == self_) {
        Bitfield& bits = local_[file];
        if (bits.size() <= index) {
            Bitfield grown(index + 1);
            for (uint32_t i = 0; i < bits.size(); ++i) {
                if (bits.test(i)) { grown.set(i); }
            }
            bits = std::move(grown);
        }
        bits.set(index);
        return;
    }
    auto& peers = remote_[file];
    auto [it, inserted] = peers.try_emplace(peer, index + 1);
    if (!inserted && it->second.size() <= index) {
        Bitfield grown(index + 1);
        for (uint32_t i = 0; i < it->second.size(); ++i) {
            if (it->second.test(i)) { grown.set(i); }
        }
        it->second = std::move(grown);
    }
    it->second.set(index);
}

void Inventory::dropPeer(const PeerID& peer) {
    for (auto file = remote_.begin(); file != remote_.end();) {
        file->second.erase(peer);
        if (file->second.empty()) {
            file = remote_.erase(file);
        } else {
            ++file;
        }
    }
}

std::vector<PeerID> Inventory::holders(const Hash& file, uint32_t index) const {
    std::vector<PeerID> result;
    if (const Bitfield* bits = local(file); bits && index < bits->size() && bits->test(index)) {
        result.push_back(self_);
    }
    const auto fileIt = remote_.find(file);
    if (fileIt != remote_.end()) {
        for (const auto& [peer, bits] : fileIt->second) {
            if (index < bits.size() && bits.test(index)) { result.push_back(peer); }
        }
    }
    std::sort(result.begin(), result.end());
    return result;
}

uint32_t Inventory::replicas(const Hash& file, uint32_t index) const {
    return static_cast<uint32_t>(holders(file, index).size());
}

Bitfield& Inventory::local(const Hash& file) {
    return local_[file];
}

const Bitfield* Inventory::local(const Hash& file) const {
    const auto it = local_.find(file);
    return it == local_.end() ? nullptr : &it->second;
}

void Inventory::ensureFile(const Hash& file, uint32_t chunkCount) {
    Bitfield& bits = local_[file];
    if (bits.size() == chunkCount) { return; }
    Bitfield resized(chunkCount);
    for (uint32_t i = 0; i < std::min(bits.size(), chunkCount); ++i) {
        if (bits.test(i)) { resized.set(i); }
    }
    bits = std::move(resized);
}

} // namespace peyvand::storage
