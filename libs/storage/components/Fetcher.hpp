#pragma once

#include "Context.hpp"

#include <functional>
#include <map>
#include <set>

namespace peyvand::storage {

class Fetcher {
  public:
    using Sink = std::function<bool(const Hash&, uint32_t, std::span<const uint8_t>)>;
    using SourceChange =
        std::function<void(const std::optional<PeerID>&, const std::optional<PeerID>&)>;
    using Completion = std::function<void(bool)>;

    explicit Fetcher(Context& context);
    void attach();
    bool request(const Hash& file, uint32_t index, Sink sink, std::vector<PeerID> candidates = {},
                 SourceChange changed = {}, Completion completed = {});
    void tick();
    bool pending(const Hash& file, uint32_t index) const;

  private:
    using Key = std::pair<Hash, uint32_t>;
    struct Pending {
        std::optional<PeerID> source;
        Millis deadline{};
        std::vector<PeerID> candidates;
        size_t next = 0;
        Sink sink;
        SourceChange changed;
        Completion completed;
    };

    void onData(const PeerID& from, const pb::ChunkData& message);
    void onPeerDown(const PeerID& peer);
    void tryNext(const Key& key);
    void finish(const Key& key, bool success);

    Context& ctx_;
    std::map<Key, Pending> pending_;
};

} // namespace peyvand::storage
