#include "Storage.hpp"

#include "WireCodec.hpp"

#include <limits>
#include <stdexcept>

namespace peyvand::storage {

namespace {} // namespace

Storage::Storage(PeerID self, Network& network, MetadataDb& db, ChunkStore& store,
                 std::function<Millis()> clock, StorageConfig config) :
    ctx_(std::move(self), network, db, store, std::move(clock), config),
    server_(ctx_),
    publisher_(ctx_),
    fetcher_(ctx_),
    downloader_(ctx_, fetcher_),
    syncer_(ctx_),
    rebalancer_(ctx_, fetcher_) {
    if (config.replicas < 2) { throw std::invalid_argument("need at least 2 replicas per chunk"); }
    server_.attach();
    publisher_.attach();
    fetcher_.attach();
    syncer_.attach();
    rebalancer_.attach();
}

void Storage::recover() {
    ctx_.store.cleanTmp();
    for (const Hash& fileId : ctx_.db.listFiles()) {
        const auto manifest = ctx_.db.getManifest(fileId);
        if (!manifest) { continue; }
        ctx_.inventory.ensureFile(fileId, manifest->chunkCount());
        for (uint32_t index : ctx_.db.localChunks(fileId)) {
            auto data = ctx_.store.get(fileId, index);
            if (!data && manifest->contentHash != fileId) {
                data = ctx_.store.get(manifest->contentHash, index);
                if (data && manifest->verify(index, *data)) {
                    ctx_.store.put(fileId, index, manifest->chunkHashes[index], *data);
                }
            }
            if (data && manifest->verify(index, *data)) {
                ctx_.inventory.markHave(ctx_.self, fileId, index);
            } else {
                ctx_.db.unmarkLocal(fileId, index);
            }
        }
        for (uint32_t index : ctx_.store.list(fileId)) {
            if (index >= manifest->chunkCount()) { continue; }
            const auto data = ctx_.store.get(fileId, index);
            if (data && manifest->verify(index, *data)) {
                ctx_.db.markLocal(fileId, index);
                ctx_.inventory.markHave(ctx_.self, fileId, index);
            }
        }
    }
}

PublishResult Storage::publishFile(const std::filesystem::path& path) {
    return publisher_.publishFile(path);
}

PublishStatus Storage::publishStatus(const Hash& fileId) const {
    return publisher_.status(fileId);
}

bool Storage::download(const Hash& fileId, const std::filesystem::path& output) {
    return downloader_.download(fileId, output);
}

DownloadStatus Storage::downloadStatus(const Hash& fileId) const {
    return downloader_.status(fileId);
}

void Storage::onMessage(const PeerID& from, std::span<const uint8_t> bytes) {
    if (from == ctx_.self) { return; }
    pb::StorageMessage message;
    if (bytes.size() > static_cast<size_t>(std::numeric_limits<int>::max()) ||
        !message.ParseFromArray(bytes.data(), static_cast<int>(bytes.size())) ||
        message.version() != kProtocolVersion ||
        message.body_case() == pb::StorageMessage::BODY_NOT_SET) {
        ++rejected_;
        return;
    }
    try {
        ctx_.router.dispatch(message.body_case(), from, message);
    } catch (const std::exception&) { ++rejected_; }
}

void Storage::tick() {
    publisher_.tick();
    fetcher_.tick();
    downloader_.tick();
    rebalancer_.tick();
}

std::vector<FileManifest> Storage::availableFiles() const {
    std::vector<FileManifest> files;
    for (const Hash& fileId : ctx_.db.listFiles(FileState::Available)) {
        if (const auto manifest = ctx_.db.getManifest(fileId)) { files.push_back(*manifest); }
    }
    return files;
}

std::optional<FileManifest> Storage::manifestOf(const Hash& fileId) const {
    if (ctx_.db.getState(fileId) != FileState::Available) { return std::nullopt; }
    return ctx_.db.getManifest(fileId);
}

std::vector<PeerID> Storage::locationsOf(const Hash& fileId, uint32_t index) const {
    return ctx_.inventory.holders(fileId, index);
}

std::optional<std::vector<uint8_t>> Storage::readLocalChunk(const Hash& fileId, uint32_t index) {
    const auto manifest = ctx_.db.getManifest(fileId);
    if (!manifest || index >= manifest->chunkCount()) { return std::nullopt; }
    auto data = ctx_.store.get(fileId, index);
    if (!data && manifest->contentHash != fileId) {
        data = ctx_.store.get(manifest->contentHash, index);
        if (data && manifest->verify(index, *data)) {
            ctx_.store.put(fileId, index, manifest->chunkHashes[index], *data);
        }
    }
    if (!data || !manifest->verify(index, *data)) { return std::nullopt; }
    ctx_.db.markLocal(fileId, index);
    ctx_.inventory.ensureFile(fileId, manifest->chunkCount());
    ctx_.inventory.markHave(ctx_.self, fileId, index);
    return data;
}

uint64_t Storage::rejectedMessages() const {
    return rejected_;
}

} // namespace peyvand::storage
