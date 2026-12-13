#include "Context.hpp"

#include "Manifest.hpp"

namespace peyvand::storage {

Context::Context(PeerID peerId, Network& network, MetadataDb& metadata, ChunkStore& chunks,
                 std::function<Millis()> now, StorageConfig settings) :
    self(std::move(peerId)),
    net(network),
    db(metadata),
    store(chunks),
    clock(std::move(now)),
    config(settings),
    inventory(self) {}

bool Context::send(const PeerID& to, pb::StorageMessage& message) {
    message.set_version(kProtocolVersion);
    std::vector<uint8_t> bytes(message.ByteSizeLong());
    if (!message.SerializeToArray(bytes.data(), static_cast<int>(bytes.size()))) { return false; }
    return net.send(to, std::move(bytes));
}

void Context::sendInventory(const PeerID& to, const Hash& file) {
    const auto manifest = db.getManifest(file);
    if (!manifest) { return; }
    Bitfield empty(manifest->chunkCount());
    const Bitfield* localBits = std::as_const(inventory).local(file);
    pb::StorageMessage message;
    auto* body = message.mutable_inventory();
    body->set_file_id(std::string(reinterpret_cast<const char*>(file.data()), file.size()));
    body->set_chunk_count(manifest->chunkCount());
    body->set_bits((localBits ? *localBits : empty).toBytes());
    send(to, message);
}

void Context::broadcast(pb::StorageMessage& message) {
    for (const PeerID& peer : net.alivePeers()) {
        if (peer != self) { send(peer, message); }
    }
}

bool Context::storeChunk(const FileManifest& manifest, uint32_t index,
                         std::span<const uint8_t> data) {
    if (!manifest.isConsistent() || index >= manifest.chunkCount() ||
        !manifest.verify(index, data)) {
        return false;
    }
    if (store.put(manifest.fileId, index, manifest.chunkHashes[index], data) != PutResult::Stored) {
        return false;
    }
    db.markLocal(manifest.fileId, index);
    inventory.ensureFile(manifest.fileId, manifest.chunkCount());
    inventory.markHave(self, manifest.fileId, index);
    events.chunkStored.emit(manifest.fileId, index);
    return true;
}

} // namespace peyvand::storage
