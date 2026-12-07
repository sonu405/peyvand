#pragma once

#include "Peer.hpp"
#include <ChunkStore.hpp>
#include <MetadataDb.hpp>
#include <StorageService.hpp>

#include <filesystem>
#include <vector>

// Bridges the peer application's membership/reliable-message APIs to storage.
class StorageNode final : public peyvand::storage::Network {
  public:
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
