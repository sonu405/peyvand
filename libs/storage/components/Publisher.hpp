#pragma once

#include "Context.hpp"
#include "model/Placement.hpp"

#include <map>
#include <set>

namespace peyvand::storage {

class Publisher {
  public:
    explicit Publisher(Context& context);
    void attach();
    void tick();
    PublishResult publishFile(const std::filesystem::path& path);
    PublishStatus status(const Hash& fileId) const;

  private:
    struct ChunkJob {
        std::set<PeerID> confirmed;
        std::map<PeerID, Millis> pending;
        std::set<PeerID> tried;
    };
    struct Job {
        FileManifest manifest;
        std::filesystem::path path;
        PublishStatus status = PublishStatus::InProgress;
        std::vector<ChunkJob> chunks;
    };

    void onAck(const PeerID& from, const pb::StorageAck& message);
    void assign(Job& job, uint32_t index, const PeerID& peer);
    void refill(Job& job, uint32_t index);
    void failPeer(Job& job, uint32_t index, const PeerID& peer);
    void check(Job& job);
    void expire(Millis now);
    uint32_t assignedTo(const Job& job, const PeerID& peer) const;
    std::optional<PeerID> replacement(const Job& job, uint32_t index) const;

    Context& ctx_;
    std::map<Hash, Job> jobs_;
};

} // namespace peyvand::storage
