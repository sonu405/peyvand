#pragma once

#include "PeerID.hpp"
#include <ChunkStore.hpp>
#include <MetadataDb.hpp>
#include <StorageService.hpp>

#include <asio/awaitable.hpp>
#include<functional> // added by hamza for donwloader
#include <cstdint>
#include <filesystem>
#include <optional>
#include <string>
#include <vector>

class Peer;

class StorageNode final : public peyvand::storage::Network {
  public:
    std::function<bool(const PeerID&, const std::string&)> chunkInterceptor; // added by hamza for donwloader
    StorageNode(Peer& peer, const std::filesystem::path& storageRoot);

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

    Peer& peer_;
    peyvand::storage::PeerId self_;
    peyvand::storage::ChunkStore store_;
    peyvand::storage::MetadataDb db_;
    peyvand::storage::StorageService service_;
    bool initialSyncStarted_ = false;
};
