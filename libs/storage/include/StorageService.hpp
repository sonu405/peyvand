#pragma once

#include "ChunkStore.hpp"
#include "Chunker.hpp"
#include "MetadataDb.hpp"
#include "Placement.hpp"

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

namespace peyvand::storage::pb {
class StorageMessage;
class StoreChunk;
class StorageAck;
class FileAnnouncement;
class ManifestResponse;
class ChunkRequest;
class ChunkData;
class ChunkHeld;
class ChunkReleased;
class FileInfo;
} // namespace peyvand::storage::pb

namespace peyvand::storage {

using Millis = std::chrono::milliseconds;

constexpr uint32_t kProtocolVersion = 1;

// Everything the storage service needs from the outside world. The real application will
// implement this on top of the membership and reliable-UDP layers. Tests use a fake.
class Network {
  public:
    virtual ~Network() = default;
    // Peers currently considered alive, INCLUDING this peer itself.
    virtual std::vector<PeerId> alivePeers() const = 0;
    // Sends one storage message (opaque bytes) to one peer. Delivery is the network's job.
    virtual void send(const PeerId& to, std::vector<uint8_t> message) = 0;
};

struct StorageConfig {
    uint32_t replicas = kDefaultReplicas; // copies of every chunk
    Millis requestTimeout{3000};          // wait this long for an ACK / chunk / manifest
    Millis rebalanceInterval{5000};       // how often tick() re-checks chunk assignments
    uint32_t maxChunkBytes = 1024 * 1024; // largest chunk accepted from the network
    uint32_t maxChunkCount = 65536;       // most chunks accepted in one manifest
};

enum class PublishStatus {
    Unknown,    // no such publish job
    InProgress, // still placing chunks
    Complete,   // every chunk confirmed on enough peers, file announced
    Failed,     // could not place the chunks
};

struct PublishResult {
    bool started = false;
    Hash fileId{};
    std::string error; // set when started is false
};

// One peer's storage logic: publishing files, storing chunks for others, answering requests,
// syncing when joining, and re-balancing when peers come and go.
//
// It is single threaded and never blocks on the network: the caller feeds it events
// (onMessage, onPeerJoined, onPeerLeft, tick) from one thread, and it reacts by calling
// Network::send. Time comes from the injected clock, so tests can control it.
class StorageService {
  public:
    StorageService(PeerId self, Network& network, MetadataDb& db, ChunkStore& store,
                   std::function<Millis()> clock, StorageConfig config = {});

    // Call once at startup: makes the database and the chunk folder agree after a crash.
    void recover();

    // ---- things the local user does ----
    PublishResult publishFile(const std::filesystem::path& path);
    PublishStatus publishStatus(const Hash& fileId) const;
    // Asks one other peer for its file list (used when this peer has just joined).
    void startSync();

    // ---- events from outside ----
    void onMessage(const PeerId& from, std::span<const uint8_t> bytes);
    void onPeerJoined(const PeerId& peer);
    void onPeerLeft(const PeerId& peer);
    void tick();

    // ---- read side (for the download code of a teammate) ----
    std::vector<FileManifest> availableFiles() const;
    std::optional<FileManifest> manifestOf(const Hash& fileId) const;
    std::vector<PeerId> locationsOf(const Hash& fileId, uint32_t index) const;
    // Returns the chunk only if it is present and matches the manifest (when known).
    std::optional<std::vector<uint8_t>> readLocalChunk(const Hash& fileId, uint32_t index);

    // ---- status, mostly for tests ----
    bool syncing() const {
        return sync_.active;
    }
    size_t pendingFetches() const {
        return fetches_.size();
    }
    uint64_t rejectedMessages() const {
        return rejected_;
    }
    const PeerId& self() const {
        return self_;
    }

  private:
    struct ChunkJob {
        std::set<PeerId> confirmed;       // peers that ACKed
        std::map<PeerId, Millis> pending; // peers we asked, with their deadline
        std::set<PeerId> tried;           // everyone we ever asked for this chunk
    };
    struct PublishJob {
        FileManifest manifest;
        std::filesystem::path path;
        PublishStatus status = PublishStatus::InProgress;
        std::vector<ChunkJob> chunks;
    };
    struct Fetch {
        PeerId source{};
        Millis deadline{};
        std::set<PeerId> tried;
    };
    struct SyncState {
        bool active = false;
        PeerId source{};
        Millis deadline{};
        std::set<PeerId> tried;
    };
    using FetchKey = std::pair<Hash, uint32_t>;

    // publishing
    void assignSlot(PublishJob& job, uint32_t index, const PeerId& peer);
    void slotFailed(PublishJob& job, uint32_t index, const PeerId& peer);
    void refill(PublishJob& job, uint32_t index);
    std::optional<PeerId> pickReplacement(const PublishJob& job, uint32_t index) const;
    uint32_t chunksAssignedTo(const PublishJob& job, const PeerId& peer) const;
    std::optional<std::vector<uint8_t>> loadChunkForSend(PublishJob& job, uint32_t index);
    void checkJob(PublishJob& job);
    void expireJobs(Millis now);

    // incoming messages
    void onStoreChunk(const PeerId& from, const pb::StoreChunk& message);
    void onStorageAck(const PeerId& from, const pb::StorageAck& message);
    void onFileAnnouncement(const PeerId& from, const pb::FileAnnouncement& message);
    void onManifestRequest(const PeerId& from);
    void onManifestResponse(const PeerId& from, const pb::ManifestResponse& message);
    void onChunkRequest(const PeerId& from, const pb::ChunkRequest& message);
    void onChunkData(const PeerId& from, const pb::ChunkData& message);
    void onChunkHeld(const PeerId& from, const pb::ChunkHeld& message);
    void onChunkReleased(const PeerId& from, const pb::ChunkReleased& message);

    // helpers shared by the handlers
    bool ingest(const pb::FileInfo& info);
    void fillInfo(pb::FileInfo& info, const Hash& fileId) const;
    void adoptLocalChunks(const FileManifest& manifest);
    void noteLocalHold(const Hash& fileId, uint32_t index);
    void dropLocal(const Hash& fileId, uint32_t index);
    void startFetch(const Hash& fileId, uint32_t index, std::set<PeerId> tried);
    void trySyncFromNextPeer();
    void rebalance();
    void rebalanceFile(const Hash& fileId, std::optional<uint32_t> onlyIndex);
    void sendMessage(const PeerId& to, pb::StorageMessage& message);
    void broadcast(pb::StorageMessage& message);

    PeerId self_;
    Network& net_;
    MetadataDb& db_;
    ChunkStore& store_;
    std::function<Millis()> clock_;
    StorageConfig config_;

    std::map<Hash, PublishJob> jobs_;
    std::map<FetchKey, Fetch> fetches_;
    SyncState sync_;
    Millis lastRebalance_{0};
    uint64_t rejected_ = 0;
};

} // namespace peyvand::storage
