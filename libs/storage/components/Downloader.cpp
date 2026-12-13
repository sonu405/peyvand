#include "Downloader.hpp"

#include <algorithm>
#include <array>
#include <filesystem>
#include <stdexcept>

namespace peyvand::storage {

Downloader::Downloader(Context& context, Fetcher& fetcher) : ctx_(context), fetcher_(fetcher) {}

bool Downloader::download(const Hash& fileId, const std::filesystem::path& output) {
    if (jobs_.contains(fileId)) { return false; }
    const auto manifest = ctx_.db.getManifest(fileId);
    if (!manifest || ctx_.db.getState(fileId) != FileState::Available) { return false; }

    auto job = std::make_shared<Job>();
    job->manifest = *manifest;
    job->output = output;
    job->partial = output;
    job->partial += ".part";
    if (std::filesystem::exists(output) || std::filesystem::exists(job->partial)) { return false; }
    if (!output.parent_path().empty()) {
        std::filesystem::create_directories(output.parent_path());
    }
    job->stream.open(job->partial,
                     std::ios::binary | std::ios::in | std::ios::out | std::ios::trunc);
    if (!job->stream) { return false; }
    if (manifest->fileSize != 0) {
        job->stream.seekp(static_cast<std::streamoff>(manifest->fileSize - 1));
        job->stream.put('\0');
        job->stream.flush();
        if (!job->stream) {
            job->stream.close();
            std::error_code ignored;
            std::filesystem::remove(job->partial, ignored);
            return false;
        }
    }
    job->complete = Bitfield(manifest->chunkCount());
    jobs_.emplace(fileId, job);
    if (manifest->chunkCount() == 0) {
        finish(*job);
    } else {
        schedule(*job);
    }
    return true;
}

DownloadStatus Downloader::status(const Hash& fileId) const {
    const auto it = jobs_.find(fileId);
    return it == jobs_.end() ? DownloadStatus::Unknown : it->second->status;
}

void Downloader::schedule(Job& job) {
    if (job.status != DownloadStatus::InProgress) { return; }
    std::vector<uint32_t> order;
    for (uint32_t index = 0; index < job.manifest.chunkCount(); ++index) {
        if (!job.complete.test(index) && !job.requested.contains(index)) { order.push_back(index); }
    }
    std::stable_sort(order.begin(), order.end(), [&](uint32_t a, uint32_t b) {
        return ctx_.inventory.replicas(job.manifest.fileId, a) <
               ctx_.inventory.replicas(job.manifest.fileId, b);
    });

    for (uint32_t index : order) {
        std::vector<PeerID> candidates = ctx_.inventory.holders(job.manifest.fileId, index);
        candidates.erase(std::remove(candidates.begin(), candidates.end(), ctx_.self),
                         candidates.end());
        const auto alive = ctx_.net.alivePeers();
        candidates.erase(std::remove_if(candidates.begin(), candidates.end(),
                                        [&](const PeerID& id) {
                                            return std::find(alive.begin(), alive.end(), id) ==
                                                       alive.end() ||
                                                   job.inFlightByPeer[id] >= 3;
                                        }),
                         candidates.end());
        if (candidates.empty()) { continue; }
        std::stable_sort(candidates.begin(), candidates.end(),
                         [&](const PeerID& a, const PeerID& b) {
                             if (job.inFlightByPeer[a] != job.inFlightByPeer[b]) {
                                 return job.inFlightByPeer[a] < job.inFlightByPeer[b];
                             }
                             return a < b;
                         });

        job.requested.insert(index);
        const Hash fileId = job.manifest.fileId;
        const bool started = fetcher_.request(
            fileId, index,
            [this](const Hash& file, uint32_t chunk, std::span<const uint8_t> data) {
                writeChunk(file, chunk, data);
                return true;
            },
            std::move(candidates),
            [this, fileId](const std::optional<PeerID>& oldPeer,
                           const std::optional<PeerID>& newPeer) {
                const auto it = jobs_.find(fileId);
                if (it == jobs_.end()) { return; }
                auto& counts = it->second->inFlightByPeer;
                if (oldPeer && counts[*oldPeer] > 0) { --counts[*oldPeer]; }
                if (newPeer) { ++counts[*newPeer]; }
            },
            [this, fileId, index](bool success) {
                const auto it = jobs_.find(fileId);
                if (it == jobs_.end()) { return; }
                Job& active = *it->second;
                active.requested.erase(index);
                if (!success) { return; }
                if (active.complete.count() == active.manifest.chunkCount()) {
                    finish(active);
                } else {
                    schedule(active);
                }
            });
        if (!started) { job.requested.erase(index); }
    }
}

void Downloader::writeChunk(const Hash& fileId, uint32_t index, std::span<const uint8_t> data) {
    const auto it = jobs_.find(fileId);
    if (it == jobs_.end() || index >= it->second->manifest.chunkCount()) {
        throw std::runtime_error("download job no longer exists");
    }
    Job& job = *it->second;
    const uint64_t offset = static_cast<uint64_t>(index) * job.manifest.chunkSize;
    job.stream.seekp(static_cast<std::streamoff>(offset));
    job.stream.write(reinterpret_cast<const char*>(data.data()),
                     static_cast<std::streamsize>(data.size()));
    job.stream.flush();
    if (!job.stream) { throw std::runtime_error("failed to write downloaded chunk"); }
    job.complete.set(index);
}

void Downloader::finish(Job& job) {
    job.stream.flush();
    job.stream.close();
    Sha256 hash;
    std::ifstream input(job.partial, std::ios::binary);
    std::array<uint8_t, 64 * 1024> buffer{};
    while (input) {
        input.read(reinterpret_cast<char*>(buffer.data()), buffer.size());
        const auto count = input.gcount();
        if (count > 0) {
            hash.update(std::span<const uint8_t>(buffer.data(), static_cast<size_t>(count)));
        }
    }
    if (input.bad() || hash.finish() != job.manifest.contentHash) {
        fail(job);
        return;
    }
    std::error_code error;
    std::filesystem::rename(job.partial, job.output, error);
    if (error) {
        fail(job);
        return;
    }
    job.status = DownloadStatus::Complete;
    ctx_.events.downloadFinished.emit(job.manifest.fileId, job.status);
}

void Downloader::fail(Job& job) {
    job.status = DownloadStatus::Failed;
    if (job.stream.is_open()) { job.stream.close(); }
    std::error_code ignored;
    std::filesystem::remove(job.partial, ignored);
    ctx_.events.downloadFinished.emit(job.manifest.fileId, job.status);
}

void Downloader::tick() {
    for (auto& [_, job] : jobs_) {
        if (job->status == DownloadStatus::InProgress) { schedule(*job); }
    }
}

} // namespace peyvand::storage
