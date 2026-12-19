#include "StorageService.hpp"

#include "peyvand/storage.pb.h"

#include <algorithm>
#include <cstring>
#include <exception>
#include <stdexcept>

namespace peyvand::storage {

namespace {

template <size_t N> std::string rawBytes(const std::array<uint8_t, N>& bytes) {
    return std::string(reinterpret_cast<const char*>(bytes.data()), N);
}

template <size_t N> std::optional<std::array<uint8_t, N>> fromRaw(const std::string& text) {
    if (text.size() != N) { return std::nullopt; }
    std::array<uint8_t, N> bytes{};
    std::memcpy(bytes.data(), text.data(), N);
    return bytes;
}

std::span<const uint8_t> asSpan(const std::string& text) {
    return {reinterpret_cast<const uint8_t*>(text.data()), text.size()};
}

bool contains(const std::vector<PeerId>& list, const PeerId& peer) {
    return std::find(list.begin(), list.end(), peer) != list.end();
}

} //namespace

StorageService::StorageService(PeerId self, Network& network, MetadataDb& db, ChunkStore& store,
                               std::function<Millis()> clock, StorageConfig config) :
    self_(self), net_(network), db_(db), store_(store), clock_(std::move(clock)), config_(config) {
    if (config_.replicas < 2) { throw std::invalid_argument("need at least 2 replicas per chunk"); }
}

void StorageService::sendMessage(const PeerId& to, pb::StorageMessage& message) {
    message.set_version(kProtocolVersion);
    std::vector<uint8_t> bytes(message.ByteSizeLong());
    if (!message.SerializeToArray(bytes.data(), static_cast<int>(bytes.size()))) { return; }
    net_.send(to, std::move(bytes));
}

void StorageService::broadcast(pb::StorageMessage& message) {
    for (const PeerId& peer : net_.alivePeers()) {
        if (peer != self_) { sendMessage(peer, message); }
    }
}

void StorageService::recover() {
    //forget database entries for missing chunks
    for (const Hash& fileId : db_.localFiles()) {
        for (uint32_t index : db_.localChunks(fileId)) {
            if (!store_.has(fileId, index)) {
                db_.unmarkLocal(fileId, index);
                db_.removeLocation(fileId, index, self_);
            }
        }
    }
    //adopt disk chunks missing from the database
    for (const Hash& fileId : store_.listFiles()) {
        std::optional<FileManifest> manifest = db_.getManifest(fileId);
        for (uint32_t index : store_.list(fileId)) {
            if (db_.hasLocal(fileId, index)) { continue; }
            if (manifest) {
                auto data = store_.get(fileId, index);
                if (!data || !verifyChunk(*manifest, index, *data)) {
                    store_.remove(fileId, index);
                    continue;
                }
            }
            noteLocalHold(fileId, index);
        }
    }
    //record this peer as a holder for each local chunk
    for (const Hash& fileId : db_.localFiles()) {
        if (db_.hasFile(fileId)) {
            for (uint32_t index : db_.localChunks(fileId)) {
                db_.addLocation(fileId, index, self_);
            }
        }
    }
}

PublishResult StorageService::publishFile(const std::filesystem::path& path) {
    PublishResult result;
    FileManifest manifest;
    try {
        manifest = buildManifest(path);
    } catch (const std::exception& e) {
        result.error = e.what();
        return result;
    }
    result.fileId = manifest.fileId;

    if (manifest.chunkSize > config_.maxChunkBytes ||
        manifest.chunkCount() > config_.maxChunkCount) {
        result.error = "file is too large for the configured limits";
        return result;
    }
    auto existingJob = jobs_.find(manifest.fileId);
    if (existingJob != jobs_.end()) {
        if (existingJob->second.status != PublishStatus::Failed) {
            result.error = "this peer already has a publish job for this file";
            return result;
        }
        jobs_.erase(existingJob);
    }

    if (std::optional<FileManifest> knownManifest = db_.getManifest(manifest.fileId)) {
        if (knownManifest->fileSize != manifest.fileSize ||
            knownManifest->chunkSize != manifest.chunkSize ||
            knownManifest->chunkHashes != manifest.chunkHashes) {
            result.error = "the local file does not match the known manifest";
            return result;
        }
    } else if (db_.hasFile(manifest.fileId)) {
        result.error = "the known file has no manifest";
        return result;
    }
    FilePlacement plan;
    try {
        plan = planFile(manifest, net_.alivePeers(), config_.replicas);
    } catch (const std::invalid_argument& e) {
        result.error = e.what();
        return result;
    }

    db_.addFile(manifest, FileState::Publishing);

    PublishJob job;
    job.manifest = manifest;
    job.path = path;
    job.chunks.resize(manifest.chunkCount());
    PublishJob& stored = jobs_.emplace(manifest.fileId, std::move(job)).first->second;

    for (uint32_t i = 0; i < manifest.chunkCount(); ++i) {
        for (const PeerId& peer : plan.holders[i]) {
            stored.chunks[i].queued.push_back(peer);
            stored.chunks[i].tried.insert(peer);
        }
    }
    pumpJob(stored);
    checkJob(stored);

    result.started = true;
    return result;
}

PublishStatus StorageService::publishStatus(const Hash& fileId) const {
    auto it = jobs_.find(fileId);
    return it == jobs_.end() ? PublishStatus::Unknown : it->second.status;
}

std::optional<std::vector<uint8_t>> StorageService::loadChunkForSend(PublishJob& job,
                                                                     uint32_t index) {
    try {
        std::vector<uint8_t> data = readChunk(job.path, job.manifest, index);
        if (verifyChunk(job.manifest, index, data)) { return data; }
    } catch (const std::exception&) {}
    job.status = PublishStatus::Failed; //file changed or became unreadable
    return std::nullopt;
}

void StorageService::assignSlot(PublishJob& job, uint32_t index, const PeerId& peer) {
    ChunkJob& chunk = job.chunks[index];
    chunk.tried.insert(peer);

    std::optional<std::vector<uint8_t>> data = loadChunkForSend(job, index);
    if (!data) { return; }

    if (peer == self_) {
        bool stored = false;
        try {
            stored = store_.put(job.manifest.fileId, index, job.manifest.chunkHashes[index],
                                *data) == PutResult::Stored;
        } catch (const std::exception&) {}
        if (!stored) {
            slotFailed(job, index, peer);
            return;
        }
        noteLocalHold(job.manifest.fileId, index);
        chunk.confirmed.insert(self_);
        return;
    }

    chunk.pending[peer] = clock_() + config_.requestTimeout;
    pb::StorageMessage message;
    pb::StoreChunk* store = message.mutable_store_chunk();
    store->set_file_id(rawBytes(job.manifest.fileId));
    store->set_chunk_index(index);
    store->set_chunk_hash(rawBytes(job.manifest.chunkHashes[index]));
    store->set_data(data->data(), data->size());
    sendMessage(peer, message);
}

void StorageService::slotFailed(PublishJob& job, uint32_t index, const PeerId& peer) {
    ChunkJob& chunk = job.chunks[index];
    chunk.pending.erase(peer);
    auto queuedIt = std::find(chunk.queued.begin(), chunk.queued.end(), peer);
    if (queuedIt != chunk.queued.end()) { chunk.queued.erase(queuedIt); }
    if (chunk.confirmed.erase(peer) > 0) { db_.removeLocation(job.manifest.fileId, index, peer); }
    refill(job, index);
}

void StorageService::refill(PublishJob& job, uint32_t index) {
    while (job.status == PublishStatus::InProgress) {
        ChunkJob& chunk = job.chunks[index];
        if (chunk.confirmed.size() + chunk.pending.size() + chunk.queued.size() >=
            config_.replicas) {
            return;
        }
        std::optional<PeerId> peer = pickReplacement(job, index);
        if (!peer) {
            job.status = PublishStatus::Failed;
            return;
        }
        chunk.queued.push_back(*peer);
        chunk.tried.insert(*peer);
    }
}

void StorageService::pumpJob(PublishJob& job) {
    if (job.status != PublishStatus::InProgress) { return; }

    std::map<PeerId, uint32_t> inFlight;
    for (const ChunkJob& chunk : job.chunks) {
        for (const auto& [peer, _] : chunk.pending) {
            ++inFlight[peer];
        }
    }

    // Store local slots first so disk fsyncs finish before remote timeout clocks start.
    for (uint32_t i = 0; i < job.chunks.size() && job.status == PublishStatus::InProgress; ++i) {
        auto& queued = job.chunks[i].queued;
        auto it = std::find(queued.begin(), queued.end(), self_);
        if (it != queued.end()) {
            queued.erase(it);
            assignSlot(job, i, self_);
        }
    }

    // Send at most maxInFlightPerPeer remote StoreChunk requests per peer so chunks don't expire
    // while sitting behind a large backlog in ReliableTransport's outbox.
    bool progress = true;
    while (progress && job.status == PublishStatus::InProgress) {
        progress = false;
        for (uint32_t i = 0; i < job.chunks.size() && job.status == PublishStatus::InProgress;
             ++i) {
            auto& queued = job.chunks[i].queued;
            for (size_t q = 0; q < queued.size(); ++q) {
                const PeerId peer = queued[q];
                if (peer != self_ && config_.maxInFlightPerPeer > 0 &&
                    inFlight[peer] >= config_.maxInFlightPerPeer) {
                    continue;
                }
                queued.erase(queued.begin() + static_cast<std::ptrdiff_t>(q));
                assignSlot(job, i, peer);
                if (peer != self_) { ++inFlight[peer]; }
                progress = true;
                break;
            }
            if (progress) { break; }
        }
    }
}

uint32_t StorageService::chunksAssignedTo(const PublishJob& job, const PeerId& peer) const {
    uint32_t count = 0;
    for (const ChunkJob& chunk : job.chunks) {
        if (chunk.confirmed.count(peer) > 0 || chunk.pending.count(peer) > 0 ||
            std::find(chunk.queued.begin(), chunk.queued.end(), peer) != chunk.queued.end()) {
            ++count;
        }
    }
    return count;
}

std::optional<PeerId> StorageService::pickReplacement(const PublishJob& job, uint32_t index) const {
    const ChunkJob& chunk = job.chunks[index];
    for (const PeerId& peer : rankPeers(job.manifest.fileId, index, net_.alivePeers())) {
        if (chunk.tried.count(peer) > 0) { continue; }
        //keep at least one chunk off each peer
        if (chunksAssignedTo(job, peer) + 1 >= job.manifest.chunkCount()) { continue; }
        return peer;
    }
    return std::nullopt;
}

void StorageService::checkJob(PublishJob& job) {
    if (job.status == PublishStatus::InProgress) {
        for (const ChunkJob& chunk : job.chunks) {
            if (chunk.confirmed.size() < config_.replicas) { return; }
        }
        job.status = PublishStatus::Complete;
        db_.setState(job.manifest.fileId, FileState::Available);

        pb::StorageMessage message;
        fillInfo(*message.mutable_file_announcement()->mutable_info(), job.manifest.fileId);
        broadcast(message);
    }
    if (job.status != PublishStatus::InProgress) { job.chunks.clear(); }
}

void StorageService::expireJobs(Millis now) {
    for (auto& entry : jobs_) {
        PublishJob& job = entry.second;
        if (job.status != PublishStatus::InProgress) { continue; }
        for (uint32_t i = 0;
             i < job.manifest.chunkCount() && job.status == PublishStatus::InProgress; ++i) {
            std::vector<PeerId> expired;
            for (const auto& [peer, deadline] : job.chunks[i].pending) {
                if (deadline <= now) { expired.push_back(peer); }
            }
            for (const PeerId& peer : expired) {
                if (job.status == PublishStatus::InProgress) { slotFailed(job, i, peer); }
            }
        }
        pumpJob(job);
        checkJob(job);
    }
}

void StorageService::onMessage(const PeerId& from, std::span<const uint8_t> bytes) {
    if (from == self_) { return; }
    pb::StorageMessage message;
    if (!message.ParseFromArray(bytes.data(), static_cast<int>(bytes.size())) ||
        message.version() != kProtocolVersion) {
        ++rejected_;
        return;
    }
    try {
        switch (message.body_case()) {
        case pb::StorageMessage::kStoreChunk:
            onStoreChunk(from, message.store_chunk());
            break;
        case pb::StorageMessage::kStorageAck:
            onStorageAck(from, message.storage_ack());
            break;
        case pb::StorageMessage::kFileAnnouncement:
            onFileAnnouncement(from, message.file_announcement());
            break;
        case pb::StorageMessage::kManifestRequest:
            onManifestRequest(from);
            break;
        case pb::StorageMessage::kManifestResponse:
            onManifestResponse(from, message.manifest_response());
            break;
        case pb::StorageMessage::kChunkRequest:
            onChunkRequest(from, message.chunk_request());
            break;
        case pb::StorageMessage::kChunkData:
            onChunkData(from, message.chunk_data());
            break;
        case pb::StorageMessage::kChunkHeld:
            onChunkHeld(from, message.chunk_held());
            break;
        case pb::StorageMessage::kChunkReleased:
            onChunkReleased(from, message.chunk_released());
            break;
        case pb::StorageMessage::BODY_NOT_SET:
            ++rejected_;
            break;
        }
    } catch (const std::exception&) {
        ++rejected_; //drop the message and keep the service running
    }
}

void StorageService::onPeerJoined(const PeerId& peer) {
    if (peer == self_) { return; }
    rebalance();
}

void StorageService::onPeerLeft(const PeerId& peer) {
    if (peer == self_) { return; }
    db_.removePeerLocations(peer);

    for (auto& entry : jobs_) {
        PublishJob& job = entry.second;
        if (job.status != PublishStatus::InProgress) { continue; }
        for (uint32_t i = 0;
             i < job.manifest.chunkCount() && job.status == PublishStatus::InProgress; ++i) {
            if (job.chunks[i].pending.count(peer) > 0 || job.chunks[i].confirmed.count(peer) > 0 ||
                std::find(job.chunks[i].queued.begin(), job.chunks[i].queued.end(), peer) !=
                    job.chunks[i].queued.end()) {
                slotFailed(job, i, peer);
            }
        }
        pumpJob(job);
        checkJob(job);
    }

    std::vector<std::pair<FetchKey, std::set<PeerId>>> restart;
    for (const auto& [key, fetch] : fetches_) {
        if (fetch.source == peer) { restart.emplace_back(key, fetch.tried); }
    }
    for (auto& [key, tried] : restart) {
        fetches_.erase(key);
        startFetch(key.first, key.second, std::move(tried));
    }

    if (sync_.active && sync_.source == peer) { trySyncFromNextPeer(); }
    rebalance();
}

void StorageService::tick() {
    Millis now = clock_();
    expireJobs(now);

    std::vector<std::pair<FetchKey, std::set<PeerId>>> expired;
    for (const auto& [key, fetch] : fetches_) {
        if (fetch.deadline <= now) { expired.emplace_back(key, fetch.tried); }
    }
    for (auto& [key, tried] : expired) {
        fetches_.erase(key);
        startFetch(key.first, key.second, std::move(tried));
    }

    if (sync_.active && sync_.deadline <= now) { trySyncFromNextPeer(); }
    if (now - lastRebalance_ >= config_.rebalanceInterval) {
        lastRebalance_ = now;
        rebalance();
    }
}

std::vector<FileManifest> StorageService::availableFiles() const {
    std::vector<FileManifest> files;
    for (const Hash& fileId : db_.listFiles(FileState::Available)) {
        if (auto manifest = db_.getManifest(fileId)) { files.push_back(std::move(*manifest)); }
    }
    return files;
}

std::optional<FileManifest> StorageService::manifestOf(const Hash& fileId) const {
    return db_.getManifest(fileId);
}

std::vector<PeerId> StorageService::locationsOf(const Hash& fileId, uint32_t index) const {
    return db_.locations(fileId, index);
}

std::optional<std::vector<uint8_t>> StorageService::readLocalChunk(const Hash& fileId,
                                                                   uint32_t index) {
    std::optional<std::vector<uint8_t>> data = store_.get(fileId, index);
    if (!data) { return std::nullopt; }
    if (std::optional<FileManifest> manifest = db_.getManifest(fileId)) {
        if (!verifyChunk(*manifest, index, *data)) {
            dropLocal(fileId, index); //remove damaged data and its location claim
            return std::nullopt;
        }
    }
    return data;
}

void StorageService::noteLocalHold(const Hash& fileId, uint32_t index) {
    db_.markLocal(fileId, index);
    if (db_.hasFile(fileId)) { db_.addLocation(fileId, index, self_); }
}

void StorageService::dropLocal(const Hash& fileId, uint32_t index) {
    store_.remove(fileId, index);
    db_.unmarkLocal(fileId, index);
    db_.removeLocation(fileId, index, self_);
}

void StorageService::fillInfo(pb::FileInfo& info, const Hash& fileId) const {
    std::optional<FileManifest> manifest = db_.getManifest(fileId);
    if (!manifest) { return; }
    pb::Manifest* out = info.mutable_manifest();
    out->set_file_id(rawBytes(manifest->fileId));
    out->set_name(manifest->name);
    out->set_file_size(manifest->fileSize);
    out->set_chunk_size(manifest->chunkSize);
    for (const Hash& hash : manifest->chunkHashes) {
        out->add_chunk_hashes(rawBytes(hash));
    }
    for (const auto& [index, peers] : db_.allLocations(fileId)) {
        pb::ChunkLocations* location = info.add_locations();
        location->set_chunk_index(index);
        for (const PeerId& peer : peers) {
            location->add_peers(rawBytes(peer));
        }
    }
}

bool StorageService::ingest(const pb::FileInfo& info) {
    const pb::Manifest& wire = info.manifest();
    std::optional<Hash> fileId = fromRaw<32>(wire.file_id());
    if (!fileId || wire.name().size() > 255 || wire.chunk_size() == 0 ||
        wire.chunk_size() > config_.maxChunkBytes ||
        static_cast<size_t>(wire.chunk_hashes_size()) > config_.maxChunkCount) {
        return false;
    }
    FileManifest manifest;
    manifest.fileId = *fileId;
    manifest.name = wire.name();
    manifest.fileSize = wire.file_size();
    manifest.chunkSize = wire.chunk_size();
    for (const std::string& text : wire.chunk_hashes()) {
        std::optional<Hash> hash = fromRaw<32>(text);
        if (!hash) { return false; }
        manifest.chunkHashes.push_back(*hash);
    }
    if (!manifest.isConsistent()) { return false; }

    db_.addFile(manifest, FileState::Available); //ignore duplicate manifests
    for (const pb::ChunkLocations& location : info.locations()) {
        if (location.chunk_index() >= manifest.chunkCount()) { continue; }
        for (const std::string& text : location.peers()) {
            if (std::optional<PeerId> peer = fromRaw<16>(text)) {
                db_.addLocation(manifest.fileId, location.chunk_index(), *peer);
            }
        }
    }
    adoptLocalChunks(manifest);
    return true;
}

//check chunks saved before their manifest arrived
void StorageService::adoptLocalChunks(const FileManifest& manifest) {
    for (uint32_t index : db_.localChunks(manifest.fileId)) {
        std::optional<std::vector<uint8_t>> data;
        if (index < manifest.chunkCount()) { data = store_.get(manifest.fileId, index); }
        if (data && verifyChunk(manifest, index, *data)) {
            db_.addLocation(manifest.fileId, index, self_);
        } else {
            dropLocal(manifest.fileId, index);
        }
    }
}

void StorageService::onStoreChunk(const PeerId& from, const pb::StoreChunk& message) {
    pb::StorageMessage reply;
    pb::StorageAck* ack = reply.mutable_storage_ack();
    ack->set_file_id(message.file_id());
    ack->set_chunk_index(message.chunk_index());

    std::optional<Hash> fileId = fromRaw<32>(message.file_id());
    std::optional<Hash> hash = fromRaw<32>(message.chunk_hash());
    bool valid = fileId && hash && message.data().size() <= config_.maxChunkBytes &&
                 message.chunk_index() < config_.maxChunkCount;
    if (valid) {
        //check the expected hash when the manifest is known
        if (std::optional<FileManifest> manifest = db_.getManifest(*fileId)) {
            valid = message.chunk_index() < manifest->chunkCount() &&
                    manifest->chunkHashes[message.chunk_index()] == *hash;
        }
    }
    if (!valid) {
        ack->set_status(pb::STATUS_BAD_REQUEST);
        sendMessage(from, reply);
        return;
    }

    try {
        PutResult result =
            store_.put(*fileId, message.chunk_index(), *hash, asSpan(message.data()));
        if (result == PutResult::Stored) {
            noteLocalHold(*fileId, message.chunk_index()); //save bytes before metadata
            ack->set_status(pb::STATUS_OK);                //ack after the save succeeds
        } else {
            ack->set_status(pb::STATUS_HASH_MISMATCH);
        }
    } catch (const std::exception&) { ack->set_status(pb::STATUS_STORAGE_ERROR); }
    sendMessage(from, reply);
}

void StorageService::onStorageAck(const PeerId& from, const pb::StorageAck& message) {
    std::optional<Hash> fileId = fromRaw<32>(message.file_id());
    if (!fileId) {
        ++rejected_;
        return;
    }
    auto it = jobs_.find(*fileId);
    if (it == jobs_.end()) { return; }
    PublishJob& job = it->second;
    if (job.status != PublishStatus::InProgress || message.chunk_index() >= job.chunks.size()) {
        return;
    }
    uint32_t index = message.chunk_index();
    ChunkJob& chunk = job.chunks[index];

    bool wasPending = chunk.pending.erase(from) > 0;
    if (!wasPending && chunk.tried.count(from) == 0) {
        return; //ignore claims we did not request
    }
    if (message.status() == pb::STATUS_OK) {
        chunk.confirmed.insert(from);
        db_.addLocation(*fileId, index, from);
    } else if (wasPending) {
        refill(job, index);
    }
    pumpJob(job);
    checkJob(job);
}

void StorageService::onFileAnnouncement(const PeerId&, const pb::FileAnnouncement& message) {
    if (!ingest(message.info())) {
        ++rejected_;
        return;
    }
    if (std::optional<Hash> fileId = fromRaw<32>(message.info().manifest().file_id())) {
        rebalanceFile(*fileId, std::nullopt);
    }
}

void StorageService::onManifestRequest(const PeerId& from) {
    pb::StorageMessage reply;
    pb::ManifestResponse* response = reply.mutable_manifest_response();
    for (const Hash& fileId : db_.listFiles(FileState::Available)) {
        fillInfo(*response->add_files(), fileId);
    }
    sendMessage(from, reply);
}

void StorageService::onManifestResponse(const PeerId& from, const pb::ManifestResponse& message) {
    if (!sync_.active || sync_.source != from) {
        return; //ignore unrequested responses
    }
    sync_.active = false;
    for (const pb::FileInfo& info : message.files()) {
        if (!ingest(info)) { ++rejected_; }
    }
    rebalance();
}

void StorageService::onChunkRequest(const PeerId& from, const pb::ChunkRequest& message) {
    pb::StorageMessage reply;
    pb::ChunkData* out = reply.mutable_chunk_data();
    out->set_file_id(message.file_id());
    out->set_chunk_index(message.chunk_index());

    std::optional<Hash> fileId = fromRaw<32>(message.file_id());
    if (!fileId) {
        out->set_status(pb::STATUS_BAD_REQUEST);
    } else if (auto data = readLocalChunk(*fileId, message.chunk_index())) {
        out->set_status(pb::STATUS_OK);
        out->set_data(data->data(), data->size());
    } else {
        out->set_status(pb::STATUS_NOT_FOUND);
    }
    sendMessage(from, reply);
}

void StorageService::onChunkData(const PeerId& from, const pb::ChunkData& message) {
    std::optional<Hash> fileId = fromRaw<32>(message.file_id());
    if (!fileId) {
        ++rejected_;
        return;
    }
    uint32_t index = message.chunk_index();
    auto it = fetches_.find({*fileId, index});
    if (it == fetches_.end() || it->second.source != from) {
        return; //ignore data we did not request
    }
    std::set<PeerId> tried = it->second.tried;
    fetches_.erase(it);

    std::optional<FileManifest> manifest = db_.getManifest(*fileId);
    if (!manifest) { return; }
    bool good = false;
    if (message.status() == pb::STATUS_OK && index < manifest->chunkCount() &&
        verifyChunk(*manifest, index, asSpan(message.data()))) {
        try {
            if (store_.put(*fileId, index, manifest->chunkHashes[index], asSpan(message.data())) ==
                PutResult::Stored) {
                noteLocalHold(*fileId, index);
                pb::StorageMessage held;
                held.mutable_chunk_held()->set_file_id(message.file_id());
                held.mutable_chunk_held()->set_chunk_index(index);
                broadcast(held); //announce only verified saved chunks
                good = true;
            }
        } catch (const std::exception&) {
            return; //retry during a later rebalance
        }
    }
    if (!good) {
        startFetch(*fileId, index, std::move(tried)); //try another replica
    }
}

void StorageService::onChunkHeld(const PeerId& from, const pb::ChunkHeld& message) {
    std::optional<Hash> fileId = fromRaw<32>(message.file_id());
    if (!fileId) {
        ++rejected_;
        return;
    }
    std::optional<uint32_t> count = db_.chunkCount(*fileId);
    if (!count || message.chunk_index() >= *count) { return; }
    db_.addLocation(*fileId, message.chunk_index(), from);
    rebalanceFile(*fileId, message.chunk_index());
}

void StorageService::onChunkReleased(const PeerId& from, const pb::ChunkReleased& message) {
    std::optional<Hash> fileId = fromRaw<32>(message.file_id());
    if (!fileId) {
        ++rejected_;
        return;
    }
    db_.removeLocation(*fileId, message.chunk_index(), from);
    rebalanceFile(*fileId, message.chunk_index());
}

void StorageService::startFetch(const Hash& fileId, uint32_t index, std::set<PeerId> tried) {
    FetchKey key{fileId, index};
    std::vector<PeerId> alive = net_.alivePeers();
    std::optional<PeerId> source;
    for (const PeerId& peer : db_.locations(fileId, index)) {
        if (peer != self_ && tried.count(peer) == 0 && contains(alive, peer)) {
            source = peer;
            break;
        }
    }
    if (!source) {
        fetches_.erase(key); //retry during a later rebalance
        return;
    }
    tried.insert(*source);
    fetches_[key] = Fetch{*source, clock_() + config_.requestTimeout, std::move(tried)};

    pb::StorageMessage message;
    message.mutable_chunk_request()->set_file_id(rawBytes(fileId));
    message.mutable_chunk_request()->set_chunk_index(index);
    sendMessage(*source, message);
}

void StorageService::startSync() {
    sync_ = SyncState{};
    trySyncFromNextPeer();
}

void StorageService::trySyncFromNextPeer() {
    for (const PeerId& peer : net_.alivePeers()) {
        if (peer == self_ || sync_.tried.count(peer) > 0) { continue; }
        sync_.active = true;
        sync_.source = peer;
        sync_.deadline = clock_() + config_.requestTimeout;
        sync_.tried.insert(peer);
        pb::StorageMessage message;
        message.mutable_manifest_request();
        sendMessage(peer, message);
        return;
    }
    sync_.active = false; //no other peer is available
}

void StorageService::rebalance() {
    for (const Hash& fileId : db_.listFiles(FileState::Available)) {
        rebalanceFile(fileId, std::nullopt);
    }
}

//match local chunks to the current placement plan
void StorageService::rebalanceFile(const Hash& fileId, std::optional<uint32_t> onlyIndex) {
    std::optional<FileManifest> manifest = db_.getManifest(fileId);
    if (!manifest || db_.getState(fileId) != FileState::Available) { return; }
    if (onlyIndex && *onlyIndex >= manifest->chunkCount()) { return; }
    std::vector<PeerId> alive = net_.alivePeers();
    FilePlacement plan;
    try {
        plan = planFile(*manifest, alive, config_.replicas);
    } catch (const std::invalid_argument&) {
        return; //wait until enough peers are available
    }

    uint32_t begin = onlyIndex ? *onlyIndex : 0;
    uint32_t end = onlyIndex ? *onlyIndex + 1 : manifest->chunkCount();
    for (uint32_t index = begin; index < end; ++index) {
        const std::vector<PeerId>& holders = plan.holders[index];
        if (contains(holders, self_)) {
            if (!db_.hasLocal(fileId, index) && fetches_.count({fileId, index}) == 0) {
                startFetch(fileId, index, {});
            }
        } else if (db_.hasLocal(fileId, index)) {
            std::vector<PeerId> confirmed = db_.locations(fileId, index);
            bool safe = true;
            for (const PeerId& holder : holders) {
                if (!contains(confirmed, holder) || !contains(alive, holder)) {
                    safe = false;
                    break;
                }
            }
            if (safe) {
                dropLocal(fileId, index);
                pb::StorageMessage released;
                released.mutable_chunk_released()->set_file_id(rawBytes(fileId));
                released.mutable_chunk_released()->set_chunk_index(index);
                broadcast(released);
            }
        }
    }
}

} //namespace peyvand::storage
