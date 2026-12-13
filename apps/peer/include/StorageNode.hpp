#pragma once

#include "PeerID.hpp"
#include <ChunkStore.hpp>
#include <MetadataDb.hpp>
#include <StorageService.hpp>

#include <asio/awaitable.hpp>

#include <cstdint>
#include <filesystem>
#include <optional>
#include <vector>

class Peer;

class StorageNode final : public peyvand::storage::Network {
  public:
    StorageNode(Peer& peer, const std::filesystem::path& storageRoot);

    std::vector<PeerID> alivePeers() const override;
    void send(const PeerID& to, std::vector<uint8_t> message) override;

    peyvand::storage::StorageService& service() {
        return service_;
    }
    const peyvand::storage::StorageService& service() const {
        return service_;
    }
    void recover();
    void tick();

    static PeerID toStorageId(const PeerID& id);
    static std::optional<PeerID> toPeerId(const PeerID& id);

  private:
    void peerJoined(const PeerID& id);
    void peerLeft(const PeerID& id);

    Peer& peer_;
    PeerID self_;
    peyvand::storage::ChunkStore store_;
    peyvand::storage::MetadataDb db_;
    peyvand::storage::StorageService service_;
    bool initialSyncStarted_ = false;
};
