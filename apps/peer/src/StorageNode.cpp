#include "StorageNode.hpp"

#include <ChannelMux.hpp>
#include <Peer.hpp>
#include <spdlog/spdlog.h>

#include "PeerID.hpp"
#include <algorithm>
#include <chrono>
#include <span>
#include <string>

using peyvand::storage::Millis;

StorageNode::StorageNode(Peer& peer, const std::filesystem::path& storageRoot) :
    peer_(peer),
    self_(toStorageId(peer.peerId())),
    store_(storageRoot),
    db_(storageRoot / "storage.sqlite"),
    service_(self_, *this, db_, store_, [] {
        return std::chrono::duration_cast<Millis>(
            std::chrono::steady_clock::now().time_since_epoch());
    }) {
    peer_.onChannel(ChannelMux::kStorage, [this](const PeerID& from, std::string bytes) {
        const auto* data = reinterpret_cast<const uint8_t*>(bytes.data());
        service_.onMessage(toStorageId(from), std::span<const uint8_t>(data, bytes.size()));
    });
    peer_.addPeerUpListener([this](const PeerID& id) { peerJoined(id); });
    peer_.addPeerDownListener([this](const PeerID& id) { peerLeft(id); });
}

std::vector<PeerID> StorageNode::alivePeers() const {
    std::vector<PeerID> alive{self_};
    alive.reserve(peer_.peerBook.established().size() + 1);
    for (const auto& [id, _] : peer_.peerBook.established()) {
        alive.push_back(id);
    }
    return alive;
}

void StorageNode::send(const PeerID& to, std::vector<uint8_t> message) {
    const auto peerId = toPeerId(to);
    if (!peerId) {
        spdlog::warn("storage tried to send to an invalid peer ID");
        return;
    }
    std::string bytes;
    if (!message.empty()) {
        bytes.assign(reinterpret_cast<const char*>(message.data()), message.size());
    }
    if (!peer_.sendChannel(*peerId, ChannelMux::kStorage, bytes)) {
        spdlog::debug("storage message could not be queued for peer {}", peerId->short_tag());
    }
}

void StorageNode::recover() {
    service_.recover();
}

void StorageNode::tick() {
    service_.tick();
}

void StorageNode::peerJoined(const PeerID& id) {
    const PeerID storageId = toStorageId(id);
    service_.onPeerJoined(storageId);
    if (!initialSyncStarted_) {
        initialSyncStarted_ = true;
        service_.startSync();
    }
}

void StorageNode::peerLeft(const PeerID& id) {
    service_.onPeerLeft(toStorageId(id));
}
