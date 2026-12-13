#pragma once

#include "PeerID.hpp"
#include "Signal.hpp"

#include <cstdint>
#include <vector>

namespace peyvand::storage {

class Network {
  public:
    virtual ~Network() = default;
    virtual std::vector<PeerID> alivePeers() const = 0;
    virtual bool send(const PeerID& to, std::vector<uint8_t> message) = 0;
    virtual Signal<PeerID>& peerUp() = 0;
    virtual Signal<PeerID>& peerDown() = 0;
};

} // namespace peyvand::storage
