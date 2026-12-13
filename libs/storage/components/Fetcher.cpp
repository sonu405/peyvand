#include "Fetcher.hpp"

#include <algorithm>
#include <cstring>

namespace peyvand::storage {

namespace {

std::optional<Hash> parseHash(const std::string& bytes) {
    if (bytes.size() != Hash{}.size()) { return std::nullopt; }
    Hash hash{};
    std::memcpy(hash.data(), bytes.data(), hash.size());
    return hash;
}

} // namespace

Fetcher::Fetcher(Context& context) : ctx_(context) {}

void Fetcher::attach() {
    ctx_.router.on(pb::StorageMessage::kChunkData,
                   [this](const PeerID& from, const pb::StorageMessage& message) {
                       onData(from, message.chunk_data());
                   });
    ctx_.net.peerDown().connect([this](const PeerID& peer) { onPeerDown(peer); });
}

bool Fetcher::request(const Hash& file, uint32_t index, Sink sink, std::vector<PeerID> candidates,
                      SourceChange changed, Completion completed) {
    const Key key{file, index};
    if (pending_.contains(key)) { return false; }
    const auto manifest = ctx_.db.getManifest(file);
    if (!manifest || index >= manifest->chunkCount()) { return false; }
    if (candidates.empty()) { candidates = ctx_.inventory.holders(file, index); }
    const std::vector<PeerID> alive = ctx_.net.alivePeers();
    candidates.erase(std::remove_if(candidates.begin(), candidates.end(),
                                    [&](const PeerID& peer) {
                                        return peer == ctx_.self ||
                                               std::find(alive.begin(), alive.end(), peer) ==
                                                   alive.end();
                                    }),
                     candidates.end());
    std::set<PeerID> seen;
    candidates.erase(std::remove_if(candidates.begin(), candidates.end(),
                                    [&](const PeerID& peer) { return !seen.insert(peer).second; }),
                     candidates.end());
    Pending pending;
    pending.candidates = std::move(candidates);
    pending.sink = std::move(sink);
    pending.changed = std::move(changed);
    pending.completed = std::move(completed);
    pending_.emplace(key, std::move(pending));
    tryNext(key);
    return true;
}

bool Fetcher::pending(const Hash& file, uint32_t index) const {
    return pending_.contains({file, index});
}

void Fetcher::tryNext(const Key& key) {
    auto it = pending_.find(key);
    if (it == pending_.end()) { return; }
    Pending& job = it->second;
    const std::optional<PeerID> previous = job.source;
    job.source.reset();
    while (job.next < job.candidates.size()) {
        const PeerID candidate = job.candidates[job.next++];
        const std::vector<PeerID> alive = ctx_.net.alivePeers();
        if (std::find(alive.begin(), alive.end(), candidate) == alive.end()) { continue; }

        pb::StorageMessage request;
        request.mutable_chunk_request()->set_file_id(
            std::string(reinterpret_cast<const char*>(key.first.data()), key.first.size()));
        request.mutable_chunk_request()->set_chunk_index(key.second);
        if (!ctx_.send(candidate, request)) { continue; }
        job.source = candidate;
        job.deadline = ctx_.clock() + ctx_.config.requestTimeout;
        if (job.changed) { job.changed(previous, job.source); }
        return;
    }
    if (job.changed && previous) { job.changed(previous, std::nullopt); }
    finish(key, false);
}

void Fetcher::finish(const Key& key, bool success) {
    auto it = pending_.find(key);
    if (it == pending_.end()) { return; }
    Pending job = std::move(it->second);
    pending_.erase(it);
    if (job.source && job.changed) { job.changed(job.source, std::nullopt); }
    if (job.completed) { job.completed(success); }
}

void Fetcher::onData(const PeerID& from, const pb::ChunkData& message) {
    const auto file = parseHash(message.file_id());
    if (!file) { return; }
    const Key key{*file, message.chunk_index()};
    auto it = pending_.find(key);
    if (it == pending_.end() || it->second.source != from) { return; }

    const auto manifest = ctx_.db.getManifest(*file);
    bool accepted = false;
    if (message.status() == pb::STATUS_OK && manifest &&
        manifest->verify(
            message.chunk_index(),
            std::span<const uint8_t>(reinterpret_cast<const uint8_t*>(message.data().data()),
                                     message.data().size()))) {
        accepted = it->second.sink(
            *file, message.chunk_index(),
            std::span<const uint8_t>(reinterpret_cast<const uint8_t*>(message.data().data()),
                                     message.data().size()));
    }
    if (accepted) {
        finish(key, true);
    } else {
        tryNext(key);
    }
}

void Fetcher::onPeerDown(const PeerID& peer) {
    std::vector<Key> retry;
    for (const auto& [key, pending] : pending_) {
        if (pending.source == peer) { retry.push_back(key); }
    }
    for (const Key& key : retry) {
        tryNext(key);
    }
}

void Fetcher::tick() {
    const Millis now = ctx_.clock();
    std::vector<Key> expired;
    for (const auto& [key, pending] : pending_) {
        if (pending.source && pending.deadline <= now) { expired.push_back(key); }
    }
    for (const Key& key : expired) {
        tryNext(key);
    }
}

} // namespace peyvand::storage
