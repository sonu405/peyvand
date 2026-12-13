#pragma once

#include "Context.hpp"

namespace peyvand::storage {

class ChunkServer {
  public:
    explicit ChunkServer(Context& context);
    void attach();

  private:
    void onStoreChunk(const PeerID& from, const pb::StoreChunk& message);
    void onChunkRequest(const PeerID& from, const pb::ChunkRequest& message);
    void onManifestRequest(const PeerID& from);

    Context& ctx_;
};

} // namespace peyvand::storage
