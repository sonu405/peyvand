#pragma once

#include "Context.hpp"

namespace peyvand::storage {

class Syncer {
  public:
    explicit Syncer(Context& context);
    void attach();
    void sendInventory(const PeerID& peer, const Hash& file);
    void announce(const FileManifest& manifest);

  private:
    void onPeerUp(const PeerID& peer);
    void onPeerDown(const PeerID& peer);
    void onManifestResponse(const PeerID& from, const pb::ManifestResponse& message);
    void onAnnouncement(const PeerID& from, const pb::FileAnnouncement& message);
    void onInventory(const PeerID& from, const pb::Inventory& message);
    void onHave(const PeerID& from, const pb::Have& message);
    bool ingest(const pb::Manifest& wire);

    Context& ctx_;
};

} // namespace peyvand::storage
