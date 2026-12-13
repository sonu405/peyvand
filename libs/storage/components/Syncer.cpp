#include "Syncer.hpp"
#include "WireCodec.hpp"

#include <cstring>
#include <utility>

namespace peyvand::storage {

namespace {

std::optional<Hash> parseHash(const std::string& bytes) {
    if (bytes.size() != Hash{}.size()) { return std::nullopt; }
    Hash hash{};
    std::memcpy(hash.data(), bytes.data(), hash.size());
    return hash;
}

std::string rawHash(const Hash& hash) {
    return {reinterpret_cast<const char*>(hash.data()), hash.size()};
}

} // namespace

Syncer::Syncer(Context& context) : ctx_(context) {}

void Syncer::attach() {
    ctx_.router.on(pb::StorageMessage::kManifestResponse,
                   [this](const PeerID& from, const pb::StorageMessage& message) {
                       onManifestResponse(from, message.manifest_response());
                   });
    ctx_.router.on(pb::StorageMessage::kFileAnnouncement,
                   [this](const PeerID& from, const pb::StorageMessage& message) {
                       onAnnouncement(from, message.file_announcement());
                   });
    ctx_.router.on(pb::StorageMessage::kInventory,
                   [this](const PeerID& from, const pb::StorageMessage& message) {
                       onInventory(from, message.inventory());
                   });
    ctx_.router.on(pb::StorageMessage::kHave,
                   [this](const PeerID& from, const pb::StorageMessage& message) {
                       onHave(from, message.have());
                   });
    ctx_.net.peerUp().connect([this](const PeerID& peer) { onPeerUp(peer); });
    ctx_.net.peerDown().connect([this](const PeerID& peer) { onPeerDown(peer); });
    ctx_.events.chunkStored.connect([this](const Hash& file, const uint32_t& index) {
        const auto manifest = ctx_.db.getManifest(file);
        if (!manifest) { return; }
        pb::StorageMessage message;
        auto* have = message.mutable_have();
        have->set_file_id(rawHash(file));
        have->set_chunk_index(index);
        have->set_chunk_count(manifest->chunkCount());
        ctx_.broadcast(message);
    });
}

void Syncer::onPeerUp(const PeerID& peer) {
    pb::StorageMessage request;
    request.mutable_manifest_request();
    ctx_.send(peer, request);
    for (const Hash& file : ctx_.db.localFiles()) {
        sendInventory(peer, file);
    }
}

void Syncer::onPeerDown(const PeerID& peer) {
    ctx_.inventory.dropPeer(peer);
    for (const Hash& file : ctx_.db.listFiles()) {
        ctx_.events.inventoryChanged.emit(file);
    }
}

void Syncer::onManifestResponse(const PeerID& from, const pb::ManifestResponse& message) {
    for (const pb::Manifest& manifest : message.manifests()) {
        if (ingest(manifest)) {
            if (const auto file = parseHash(manifest.file_id())) { sendInventory(from, *file); }
        }
    }
}

void Syncer::onAnnouncement(const PeerID&, const pb::FileAnnouncement& message) {
    if (ingest(message.manifest())) {
        if (const auto file = parseHash(message.manifest().file_id())) {
            for (const PeerID& peer : ctx_.net.alivePeers()) {
                if (peer != ctx_.self) { sendInventory(peer, *file); }
            }
        }
    }
}

void Syncer::onInventory(const PeerID& from, const pb::Inventory& message) {
    const auto file = parseHash(message.file_id());
    const auto manifest = file ? ctx_.db.getManifest(*file) : std::nullopt;
    if (!manifest || manifest->chunkCount() != message.chunk_count()) { return; }
    auto bits = Bitfield::fromBytes(message.bits(), message.chunk_count());
    if (!bits) { return; }
    ctx_.inventory.setPeer(from, *file, std::move(*bits));
    ctx_.events.inventoryChanged.emit(*file);
}

void Syncer::onHave(const PeerID& from, const pb::Have& message) {
    const auto file = parseHash(message.file_id());
    const auto manifest = file ? ctx_.db.getManifest(*file) : std::nullopt;
    if (!manifest || manifest->chunkCount() != message.chunk_count() ||
        message.chunk_index() >= manifest->chunkCount()) {
        return;
    }
    ctx_.inventory.markHave(from, *file, message.chunk_index());
    ctx_.events.inventoryChanged.emit(*file);
}

bool Syncer::ingest(const pb::Manifest& wire) {
    const auto manifest = fromProto(wire, ctx_.config);
    if (!manifest) { return false; }
    if (const auto known = ctx_.db.getManifest(manifest->fileId);
        known && known->contentHash != manifest->contentHash) {
        return false;
    }
    ctx_.db.addFile(*manifest, FileState::Available);
    ctx_.db.setState(manifest->fileId, FileState::Available);
    ctx_.inventory.ensureFile(manifest->fileId, manifest->chunkCount());

    for (uint32_t index : ctx_.db.localChunks(manifest->fileId)) {
        auto bytes = ctx_.store.get(manifest->fileId, index);
        if (!bytes && manifest->contentHash != manifest->fileId) {
            bytes = ctx_.store.get(manifest->contentHash, index);
            if (bytes && manifest->verify(index, *bytes)) {
                ctx_.store.put(manifest->fileId, index, manifest->chunkHashes[index], *bytes);
            }
        }
        if (bytes && manifest->verify(index, *bytes)) {
            ctx_.inventory.markHave(ctx_.self, manifest->fileId, index);
        } else {
            ctx_.db.unmarkLocal(manifest->fileId, index);
        }
    }
    for (uint32_t index : ctx_.store.list(manifest->fileId)) {
        if (index >= manifest->chunkCount()) { continue; }
        const auto bytes = ctx_.store.get(manifest->fileId, index);
        if (bytes && manifest->verify(index, *bytes)) {
            ctx_.db.markLocal(manifest->fileId, index);
            ctx_.inventory.markHave(ctx_.self, manifest->fileId, index);
        } else {
            ctx_.store.remove(manifest->fileId, index);
        }
    }
    ctx_.events.fileKnown.emit(manifest->fileId);
    ctx_.events.inventoryChanged.emit(manifest->fileId);
    return true;
}

void Syncer::sendInventory(const PeerID& peer, const Hash& file) {
    ctx_.sendInventory(peer, file);
}

void Syncer::announce(const FileManifest& manifest) {
    pb::StorageMessage message;
    toProto(manifest, *message.mutable_file_announcement()->mutable_manifest());
    ctx_.broadcast(message);
    for (const PeerID& peer : ctx_.net.alivePeers()) {
        if (peer != ctx_.self) { sendInventory(peer, manifest.fileId); }
    }
}

} // namespace peyvand::storage
