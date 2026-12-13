#include "ChunkServer.hpp"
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

ChunkServer::ChunkServer(Context& context) : ctx_(context) {}

void ChunkServer::attach() {
    ctx_.router.on(pb::StorageMessage::kStoreChunk,
                   [this](const PeerID& from, const pb::StorageMessage& message) {
                       onStoreChunk(from, message.store_chunk());
                   });
    ctx_.router.on(pb::StorageMessage::kChunkRequest,
                   [this](const PeerID& from, const pb::StorageMessage& message) {
                       onChunkRequest(from, message.chunk_request());
                   });
    ctx_.router.on(
        pb::StorageMessage::kManifestRequest,
        [this](const PeerID& from, const pb::StorageMessage&) { onManifestRequest(from); });
}

void ChunkServer::onStoreChunk(const PeerID& from, const pb::StoreChunk& message) {
    pb::StorageMessage reply;
    pb::StorageAck* ack = reply.mutable_storage_ack();
    ack->set_file_id(message.file_id());
    ack->set_chunk_index(message.chunk_index());

    const std::optional<Hash> fileId = parseHash(message.file_id());
    const std::optional<Hash> chunkHash = parseHash(message.chunk_hash());
    const std::optional<FileManifest> manifest = fromProto(message.manifest(), ctx_.config);
    if (!fileId || !chunkHash || !manifest || manifest->fileId != *fileId ||
        message.chunk_index() >= manifest->chunkCount() ||
        manifest->chunkHashes[message.chunk_index()] != *chunkHash ||
        message.data().size() != manifest->chunkLength(message.chunk_index())) {
        ack->set_status(pb::STATUS_BAD_REQUEST);
    } else {
        try {
            if (const auto known = ctx_.db.getManifest(*fileId);
                known && (known->contentHash != manifest->contentHash ||
                          known->chunkHashes != manifest->chunkHashes)) {
                ack->set_status(pb::STATUS_BAD_REQUEST);
            } else {
                ctx_.db.addFile(*manifest, FileState::Publishing);
                const auto* data = reinterpret_cast<const uint8_t*>(message.data().data());
                if (ctx_.storeChunk(*manifest, message.chunk_index(),
                                    std::span<const uint8_t>(data, message.data().size()))) {
                    ack->set_status(pb::STATUS_OK);
                } else {
                    ack->set_status(pb::STATUS_HASH_MISMATCH);
                }
            }
        } catch (const std::exception&) { ack->set_status(pb::STATUS_STORAGE_ERROR); }
    }
    ctx_.send(from, reply);
}

void ChunkServer::onChunkRequest(const PeerID& from, const pb::ChunkRequest& message) {
    pb::StorageMessage reply;
    pb::ChunkData* dataReply = reply.mutable_chunk_data();
    dataReply->set_file_id(message.file_id());
    dataReply->set_chunk_index(message.chunk_index());

    const std::optional<Hash> fileId = parseHash(message.file_id());
    const auto manifest = fileId ? ctx_.db.getManifest(*fileId) : std::nullopt;
    if (!manifest || message.chunk_index() >= manifest->chunkCount()) {
        dataReply->set_status(pb::STATUS_NOT_FOUND);
    } else if (auto bytes = ctx_.store.get(*fileId, message.chunk_index());
               bytes && manifest->verify(message.chunk_index(), *bytes)) {
        dataReply->set_status(pb::STATUS_OK);
        dataReply->set_data(reinterpret_cast<const char*>(bytes->data()), bytes->size());
    } else {
        dataReply->set_status(pb::STATUS_NOT_FOUND);
    }
    ctx_.send(from, reply);
}

void ChunkServer::onManifestRequest(const PeerID& from) {
    pb::StorageMessage response;
    pb::ManifestResponse* manifests = response.mutable_manifest_response();
    for (const Hash& fileId : ctx_.db.listFiles(FileState::Available)) {
        if (const auto manifest = ctx_.db.getManifest(fileId)) {
            toProto(*manifest, *manifests->add_manifests());
        }
    }
    ctx_.send(from, response);

    for (const Hash& fileId : ctx_.db.listFiles(FileState::Available)) {
        const auto manifest = ctx_.db.getManifest(fileId);
        if (!manifest) { continue; }
        Bitfield empty(manifest->chunkCount());
        const Bitfield* local = std::as_const(ctx_.inventory).local(fileId);
        const Bitfield& bits = local ? *local : empty;
        pb::StorageMessage inventory;
        auto* body = inventory.mutable_inventory();
        body->set_file_id(rawHash(fileId));
        body->set_chunk_count(manifest->chunkCount());
        body->set_bits(bits.toBytes());
        ctx_.send(from, inventory);
    }
}

} // namespace peyvand::storage
