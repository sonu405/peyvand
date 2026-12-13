#pragma once

#include "Context.hpp"
#include "Fetcher.hpp"

#include <fstream>
#include <map>
#include <memory>
#include <set>

namespace peyvand::storage {

class Downloader {
  public:
    Downloader(Context& context, Fetcher& fetcher);
    bool download(const Hash& fileId, const std::filesystem::path& output);
    DownloadStatus status(const Hash& fileId) const;
    void tick();

  private:
    struct Job {
        FileManifest manifest;
        std::filesystem::path output;
        std::filesystem::path partial;
        std::fstream stream;
        Bitfield complete;
        std::set<uint32_t> requested;
        std::map<PeerID, uint32_t> inFlightByPeer;
        DownloadStatus status = DownloadStatus::InProgress;
    };

    void schedule(Job& job);
    void writeChunk(const Hash& fileId, uint32_t index, std::span<const uint8_t> data);
    void finish(Job& job);
    void fail(Job& job);

    Context& ctx_;
    Fetcher& fetcher_;
    std::map<Hash, std::shared_ptr<Job>> jobs_;
};

} // namespace peyvand::storage
