#pragma once

#include "PeerID.hpp"
#include <ChunkStore.hpp>
#include <MetadataDb.hpp>
#include <StorageService.hpp>

#include <asio/awaitable.hpp>
#include <asio/io_context.hpp>
#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <filesystem>
#include <functional> // added by hamza for donwloader
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <vector>

class Peer;

class StorageNode final : public peyvand::storage::Network {
  public:
    std::function<bool(const PeerID&, const std::string&)>
        chunkInterceptor; //added by hamza for donwloader
    StorageNode(asio::io_context& ctx, Peer& peer, const std::filesystem::path& storageRoot);
    ~StorageNode() override;

    StorageNode(const StorageNode&) = delete;
    StorageNode& operator=(const StorageNode&) = delete;

    //Queue work onto the storage worker thread so disk I/O never blocks the io_context thread.
    void post(std::function<void()> task);

    std::vector<peyvand::storage::PeerId> alivePeers() const override;
    void send(const peyvand::storage::PeerId& to, std::vector<uint8_t> message) override;

    peyvand::storage::StorageService& service() {
        return service_;
    }
    const peyvand::storage::StorageService& service() const {
        return service_;
    }
    void recover();
    void tick();

    static peyvand::storage::PeerId toStorageId(const PeerID& id);
    static std::optional<PeerID> toPeerId(const peyvand::storage::PeerId& id);

  private:
    void peerJoined(const PeerID& id);
    void peerLeft(const PeerID& id);
    void workerLoop();

    asio::io_context& ctx_;
    Peer& peer_;
    peyvand::storage::PeerId self_;
    peyvand::storage::ChunkStore store_;
    peyvand::storage::MetadataDb db_;
    peyvand::storage::StorageService service_;
    std::vector<peyvand::storage::PeerId> alivePeers_; //worker thread only
    bool initialSyncStarted_ = false;                  //worker thread only

    std::mutex mutex_;
    std::condition_variable cv_;
    std::deque<std::function<void()>> queue_;
    bool stopping_ = false;
    std::atomic<bool> tickPending_{false};
    std::thread worker_;
};
