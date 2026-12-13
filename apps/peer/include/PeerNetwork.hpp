#pragma once

#include "PeerID.hpp"
#include <Network.hpp>

class Peer;

class PeerNetwork final : public peyvand::storage::Network {
  public:
    explicit PeerNetwork(Peer& peer);

    std::vector<PeerID> alivePeers() const override;
    bool send(const PeerID& to, std::vector<uint8_t> message) override;
    Signal<PeerID>& peerUp() override;
    Signal<PeerID>& peerDown() override;

  private:
    Peer& peer_;
    PeerID self_;
};
