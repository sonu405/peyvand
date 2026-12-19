#include "StorageNode.hpp"

#include <ChannelMux.hpp>
#include <Peer.hpp>
#include <asio/post.hpp>
#include <spdlog/spdlog.h>

#include <algorithm>
#include <chrono>
#include <exception>
#include <functional>
#include <future>
#include <span>
#include <string>

using peyvand::storage::Millis;
using peyvand::storage::PeerId;

StorageNode::StorageNode(asio::io_context& ctx, Peer& peer,
                         const std::filesystem::path& storageRoot) :
    ctx_(ctx),
    peer_(peer),
    self_(toStorageId(peer.peerId())),
    store_(storageRoot),
    db_(storageRoot / "storage.sqlite"),
    service_(self_, *this, db_, store_,
             [] {
                 return std::chrono::duration_cast<Millis>(
                     std::chrono::steady_clock::now().time_since_epoch());
             }),
    alivePeers_{self_} {
    peer_.onChannel(ChannelMux::kStorage, [this](const PeerID& from, std::string bytes) {
        if (chunkInterceptor && chunkInterceptor(from, bytes)) return; //added by hamza for donwloader
        const PeerId storageId = toStorageId(from);
        post([this, storageId, bytes = std::move(bytes)] {
            const auto* data = reinterpret_cast<const uint8_t*>(bytes.data());
            service_.onMessage(storageId, std::span<const uint8_t>(data, bytes.size()));
        });
    });
    peer_.addPeerUpListener([this](const PeerID& id) {
        post([this, id] { peerJoined(id); });
    });
    peer_.addPeerDownListener([this](const PeerID& id) {
        post([this, id] { peerLeft(id); });
    });
    worker_ = std::thread([this] { workerLoop(); });
}

StorageNode::~StorageNode() {
    {
        std::lock_guard<std::mutex> lock(mutex_);
        stopping_ = true;
        queue_.clear();
    }
    cv_.notify_all();
    if (worker_.joinable()) worker_.join();
}

void StorageNode::post(std::function<void()> task) {
    if (!task) return;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (stopping_) return;
        queue_.push_back(std::move(task));
    }
    cv_.notify_one();
}

void StorageNode::workerLoop() {
    for (;;) {
        std::function<void()> task;
        {
            std::unique_lock<std::mutex> lock(mutex_);
            cv_.wait(lock, [this] { return stopping_ || !queue_.empty(); });
            if (stopping_ && queue_.empty()) return;
            task = std::move(queue_.front());
            queue_.pop_front();
        }
        try {
            task();
        } catch (const std::exception& e) {
            spdlog::error("storage worker task failed: {}", e.what());
        } catch (...) {
            spdlog::error("storage worker task failed with an unknown exception");
        }
    }
}

PeerId StorageNode::toStorageId(const PeerID& id) {
    PeerId result{};
    std::copy(id.bytes().begin(), id.bytes().end(), result.begin());
    return result;
}

std::optional<PeerID> StorageNode::toPeerId(const PeerId& id) {
    return PeerID::from_bytes(id);
}

std::vector<PeerId> StorageNode::alivePeers() const {
    return alivePeers_;
}

void StorageNode::send(const PeerId& to, std::vector<uint8_t> message) {
    const auto peerId = toPeerId(to);
    if (!peerId) {
        spdlog::warn("storage tried to send to an invalid peer ID");
        return;
    }
    std::string bytes;
    if (!message.empty()) {
        bytes.assign(reinterpret_cast<const char*>(message.data()), message.size());
    }
    asio::post(ctx_, [this, id = *peerId, bytes = std::move(bytes)] {
        if (!peer_.sendChannel(id, ChannelMux::kStorage, bytes)) {
            spdlog::debug("storage message could not be queued for peer {}", id.short_tag());
        }
    });
}

void StorageNode::recover() {
    std::promise<void> done;
    auto future = done.get_future();
    post([this, &done] {
        try {
            service_.recover();
            done.set_value();
        } catch (...) {
            done.set_exception(std::current_exception());
        }
    });
    future.get();
}

void StorageNode::tick() {
    if (tickPending_.exchange(true)) return;
    post([this] {
        tickPending_.store(false);
        service_.tick();
    });
}

void StorageNode::peerJoined(const PeerID& id) {
    const PeerId storageId = toStorageId(id);
    if (std::find(alivePeers_.begin(), alivePeers_.end(), storageId) == alivePeers_.end()) {
        alivePeers_.push_back(storageId);
    }
    service_.onPeerJoined(storageId);
    if (!initialSyncStarted_) {
        initialSyncStarted_ = true;
        service_.startSync();
    }
}

void StorageNode::peerLeft(const PeerID& id) {
    const PeerId storageId = toStorageId(id);
    alivePeers_.erase(std::remove(alivePeers_.begin(), alivePeers_.end(), storageId),
                      alivePeers_.end());
    service_.onPeerLeft(storageId);
}
