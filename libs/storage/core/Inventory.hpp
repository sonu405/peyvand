#pragma once

#include "Bitfield.hpp"
#include "PeerID.hpp"
#include "Sha256.hpp"

#include <map>
#include <vector>

namespace peyvand::storage {

class Inventory {
  public:
    explicit Inventory(PeerID self);

    void setPeer(const PeerID& peer, const Hash& file, Bitfield bits);
    void markHave(const PeerID& peer, const Hash& file, uint32_t index);
    void dropPeer(const PeerID& peer);
    std::vector<PeerID> holders(const Hash& file, uint32_t index) const;
    uint32_t replicas(const Hash& file, uint32_t index) const;

    Bitfield& local(const Hash& file);
    const Bitfield* local(const Hash& file) const;
    void ensureFile(const Hash& file, uint32_t chunkCount);

  private:
    PeerID self_;
    std::map<Hash, std::map<PeerID, Bitfield>> remote_;
    std::map<Hash, Bitfield> local_;
};

} // namespace peyvand::storage
