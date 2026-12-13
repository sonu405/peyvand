#pragma once

#include "core/Context.hpp"
#include "core/Events.hpp"
#include "core/Network.hpp"
#include "core/StorageConfig.hpp"
#include "model/Manifest.hpp"
#include "model/Placement.hpp"
#include "persistence/ChunkStore.hpp"
#include "persistence/MetadataDb.hpp"

#include "components/ChunkServer.hpp"
#include "components/Downloader.hpp"
#include "components/Fetcher.hpp"
#include "components/Publisher.hpp"
#include "components/Rebalancer.hpp"
#include "components/Syncer.hpp"

#include "PeerID.hpp"
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <map>
#include <optional>
#include <set>
#include <span>
#include <string>
#include <utility>
#include <vector>

namespace peyvand::storage {

class Storage {
  public:
    Storage(PeerID self, Network& network, MetadataDb& db, ChunkStore& store,
            std::function<Millis()> clock, StorageConfig config = {});

    void recover();
    PublishResult publishFile(const std::filesystem::path& path);
    PublishStatus publishStatus(const Hash& fileId) const;
    bool download(const Hash& fileId, const std::filesystem::path& output);
    DownloadStatus downloadStatus(const Hash& fileId) const;
    void onMessage(const PeerID& from, std::span<const uint8_t> bytes);
    void tick();

    std::vector<FileManifest> availableFiles() const;
    std::optional<FileManifest> manifestOf(const Hash& fileId) const;
    std::vector<PeerID> locationsOf(const Hash& fileId, uint32_t index) const;
    std::optional<std::vector<uint8_t>> readLocalChunk(const Hash& fileId, uint32_t index);
    uint64_t rejectedMessages() const;
    Events& events() {
        return ctx_.events;
    }

  private:
    Context ctx_;
    ChunkServer server_;
    Publisher publisher_;
    Fetcher fetcher_;
    Downloader downloader_;
    Syncer syncer_;
    Rebalancer rebalancer_;
    uint64_t rejected_ = 0;
};

} // namespace peyvand::storage
