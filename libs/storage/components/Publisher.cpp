#include "Publisher.hpp"
#include "WireCodec.hpp"

#include <algorithm>
#include <cstring>

namespace peyvand::storage {

namespace {

std::string rawBytes(const Hash& hash) {
    return {reinterpret_cast<const char*>(hash.data()), hash.size()};
}

} // namespace

Publisher::Publisher(Context& context) : ctx_(context) {}

void Publisher::attach() {
    ctx_.router.on(pb::StorageMessage::kStorageAck,
                   [this](const PeerID& from, const pb::StorageMessage& message) {
                       onAck(from, message.storage_ack());
                   });
    ctx_.net.peerDown().connect([this](const PeerID& peer) {
        for (auto& [_, job] : jobs_) {
            if (job.status != PublishStatus::InProgress) { continue; }
            for (uint32_t index = 0; index < job.chunks.size(); ++index) {
                if (job.chunks[index].pending.contains(peer) ||
                    job.chunks[index].confirmed.contains(peer)) {
                    failPeer(job, index, peer);
                }
            }
        }
    });
}

PublishResult Publisher::publishFile(const std::filesystem::path& path) {
    PublishResult result;
    FileManifest manifest;
    try {
        manifest = FileManifest::build(path);
    } catch (const std::exception& error) {
        result.error = error.what();
        return result;
    }
    result.fileId = manifest.fileId;
    if (manifest.chunkSize > ctx_.config.maxChunkBytes ||
        manifest.chunkCount() > ctx_.config.maxChunkCount) {
        result.error = "file is too large for the configured limits";
        return result;
    }
    if (const auto it = jobs_.find(manifest.fileId); it != jobs_.end()) {
        if (it->second.status != PublishStatus::Failed) {
            result.error = "this peer already has a publish job for this file";
            return result;
        }
        jobs_.erase(it);
    }
    if (const auto known = ctx_.db.getManifest(manifest.fileId);
        known && (known->contentHash != manifest.contentHash ||
                  known->chunkHashes != manifest.chunkHashes)) {
        result.error = "the local file does not match the known manifest";
        return result;
    }

    FilePlacement plan;
    try {
        plan = planFile(manifest, ctx_.net.alivePeers(), ctx_.config.replicas);
    } catch (const std::invalid_argument& error) {
        result.error = error.what();
        return result;
    }

    ctx_.db.addFile(manifest, FileState::Publishing);
    ctx_.db.setState(manifest.fileId, FileState::Publishing);
    Job job;
    job.manifest = manifest;
    job.path = path;
    job.chunks.resize(manifest.chunkCount());
    Job& stored = jobs_.emplace(manifest.fileId, std::move(job)).first->second;
    for (uint32_t index = 0; index < manifest.chunkCount(); ++index) {
        for (const PeerID& peer : plan.holders[index]) {
            if (stored.status != PublishStatus::InProgress) { break; }
            assign(stored, index, peer);
        }
    }
    check(stored);
    result.started = true;
    return result;
}

PublishStatus Publisher::status(const Hash& fileId) const {
    const auto it = jobs_.find(fileId);
    return it == jobs_.end() ? PublishStatus::Unknown : it->second.status;
}

void Publisher::assign(Job& job, uint32_t index, const PeerID& peer) {
    ChunkJob& chunk = job.chunks[index];
    chunk.tried.insert(peer);
    std::vector<uint8_t> data;
    try {
        data = job.manifest.readChunk(job.path, index);
    } catch (const std::exception&) {
        job.status = PublishStatus::Failed;
        return;
    }
    if (!job.manifest.verify(index, data)) {
        job.status = PublishStatus::Failed;
        return;
    }

    if (peer == ctx_.self) {
        if (!ctx_.storeChunk(job.manifest, index, data)) {
            refill(job, index);
            return;
        }
        chunk.confirmed.insert(peer);
        return;
    }

    pb::StorageMessage packet;
    pb::StoreChunk* store = packet.mutable_store_chunk();
    store->set_file_id(rawBytes(job.manifest.fileId));
    store->set_chunk_index(index);
    store->set_chunk_hash(rawBytes(job.manifest.chunkHashes[index]));
    store->set_data(reinterpret_cast<const char*>(data.data()), data.size());
    toProto(job.manifest, *store->mutable_manifest());
    if (ctx_.send(peer, packet)) {
        chunk.pending[peer] = ctx_.clock() + ctx_.config.requestTimeout;
    } else {
        refill(job, index);
    }
}

void Publisher::refill(Job& job, uint32_t index) {
    ChunkJob& chunk = job.chunks[index];
    while (job.status == PublishStatus::InProgress &&
           chunk.confirmed.size() + chunk.pending.size() < ctx_.config.replicas) {
        const auto candidate = replacement(job, index);
        if (!candidate) {
            job.status = PublishStatus::Failed;
            ctx_.events.publishFinished.emit(job.manifest.fileId, job.status);
            return;
        }
        assign(job, index, *candidate);
    }
    check(job);
}

void Publisher::failPeer(Job& job, uint32_t index, const PeerID& peer) {
    ChunkJob& chunk = job.chunks[index];
    chunk.pending.erase(peer);
    chunk.confirmed.erase(peer);
    chunk.tried.insert(peer);
    refill(job, index);
}

void Publisher::onAck(const PeerID& from, const pb::StorageAck& message) {
    if (message.file_id().size() != Hash{}.size()) { return; }
    Hash fileId{};
    std::memcpy(fileId.data(), message.file_id().data(), fileId.size());
    auto it = jobs_.find(fileId);
    if (it == jobs_.end() || it->second.status != PublishStatus::InProgress ||
        message.chunk_index() >= it->second.chunks.size()) {
        return;
    }
    Job& job = it->second;
    ChunkJob& chunk = job.chunks[message.chunk_index()];
    if (chunk.pending.erase(from) == 0) { return; }
    if (message.status() == pb::STATUS_OK) {
        chunk.confirmed.insert(from);
        ctx_.inventory.markHave(from, fileId, message.chunk_index());
    } else {
        failPeer(job, message.chunk_index(), from);
    }
    check(job);
}

std::optional<PeerID> Publisher::replacement(const Job& job, uint32_t index) const {
    const ChunkJob& chunk = job.chunks[index];
    const std::vector<PeerID> alive = ctx_.net.alivePeers();
    for (const PeerID& peer : rankPeers(job.manifest.fileId, index, alive)) {
        if (chunk.tried.contains(peer)) { continue; }
        if (assignedTo(job, peer) + 1 >= job.manifest.chunkCount()) { continue; }
        return peer;
    }
    return std::nullopt;
}

uint32_t Publisher::assignedTo(const Job& job, const PeerID& peer) const {
    uint32_t count = 0;
    for (const ChunkJob& chunk : job.chunks) {
        if (chunk.confirmed.contains(peer) || chunk.pending.contains(peer)) { ++count; }
    }
    return count;
}

void Publisher::check(Job& job) {
    if (job.status != PublishStatus::InProgress) { return; }
    for (const ChunkJob& chunk : job.chunks) {
        if (chunk.confirmed.size() < ctx_.config.replicas) { return; }
    }
    job.status = PublishStatus::Complete;
    ctx_.db.setState(job.manifest.fileId, FileState::Available);
    pb::StorageMessage announcement;
    toProto(job.manifest, *announcement.mutable_file_announcement()->mutable_manifest());
    ctx_.broadcast(announcement);
    for (const PeerID& peer : ctx_.net.alivePeers()) {
        if (peer != ctx_.self) { ctx_.sendInventory(peer, job.manifest.fileId); }
    }
    ctx_.events.publishFinished.emit(job.manifest.fileId, job.status);
}

void Publisher::expire(Millis now) {
    for (auto& [_, job] : jobs_) {
        if (job.status != PublishStatus::InProgress) { continue; }
        for (uint32_t index = 0; index < job.chunks.size(); ++index) {
            std::vector<PeerID> expired;
            for (const auto& [peer, deadline] : job.chunks[index].pending) {
                if (deadline <= now) { expired.push_back(peer); }
            }
            for (const PeerID& peer : expired) {
                failPeer(job, index, peer);
            }
        }
    }
}

void Publisher::tick() {
    expire(ctx_.clock());
}

} // namespace peyvand::storage
