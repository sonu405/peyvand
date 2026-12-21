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
} //namespace peyvand::storage::pb

namespace peyvand::storage {

using Millis = std::chrono::milliseconds;

constexpr uint32_t kProtocolVersion = 1;

//network operations required by storage
class Network {
  public:
    virtual ~Network() = default;
    //return live peers including this peer
    virtual std::vector<PeerId> alivePeers() const = 0;
    //send one message to a peer
    virtual void send(const PeerId& to, std::vector<uint8_t> message) = 0;
};

struct StorageConfig {
    uint32_t replicas = kDefaultReplicas; //copies of each chunk
    Millis requestTimeout{3000};          //request timeout
    Millis rebalanceInterval{5000};       //rebalance interval
    uint32_t maxChunkBytes = 1024 * 1024; //maximum chunk size
    uint32_t maxChunkCount = 65536;       //maximum chunks in a manifest
    uint32_t maxInFlightPerPeer = 1;      //concurrent remote StoreChunk sends per peer per job
};

enum class PublishStatus {
    Unknown,    //no publish job exists
    InProgress, //chunks are being placed
    Complete,   //all chunks have enough copies
    Failed,     //chunk placement failed
};

struct PublishResult {
    bool started = false;
    Hash fileId{};
    std::string error; //set when publishing does not start
};

//storage state and operations for one peer
class StorageService {
  public:
    StorageService(PeerId self, Network& network, MetadataDb& db, ChunkStore& store,
                   std::function<Millis()> clock, StorageConfig config = {});

    //restore consistent metadata and chunk files
    void recover();

    //local operations
    PublishResult publishFile(const std::filesystem::path& path);
    PublishStatus publishStatus(const Hash& fileId) const;
    //request the file list after joining
    void startSync();

    //network and membership events
    void onMessage(const PeerId& from, std::span<const uint8_t> bytes);
    void onPeerJoined(const PeerId& peer);
    void onPeerLeft(const PeerId& peer);
    void tick();

    //read access for downloads and commands
    std::vector<FileManifest> availableFiles() const;
    std::optional<FileManifest> manifestOf(const Hash& fileId) const;
    std::vector<PeerId> locationsOf(const Hash& fileId, uint32_t index) const;
    //return a verified local chunk
    std::optional<std::vector<uint8_t>> readLocalChunk(const Hash& fileId, uint32_t index);

    //status information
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
        std::set<PeerId> confirmed;       //peers that confirmed storage
        std::map<PeerId, Millis> pending; //peers waiting to respond
        std::vector<PeerId> queued;       //planned peers waiting for an in-flight slot
        std::set<PeerId> tried;           //peers already asked or queued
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

    //publishing helpers
    void assignSlot(PublishJob& job, uint32_t index, const PeerId& peer);
    void slotFailed(PublishJob& job, uint32_t index, const PeerId& peer);
    void refill(PublishJob& job, uint32_t index);
    void pumpJob(PublishJob& job);
    std::optional<PeerId> pickReplacement(const PublishJob& job, uint32_t index) const;
    uint32_t chunksAssignedTo(const PublishJob& job, const PeerId& peer) const;
    std::optional<std::vector<uint8_t>> loadChunkForSend(PublishJob& job, uint32_t index);
    void checkJob(PublishJob& job);
    void expireJobs(Millis now);

    //message handlers
    void onStoreChunk(const PeerId& from, const pb::StoreChunk& message);
    void onStorageAck(const PeerId& from, const pb::StorageAck& message);
    void onFileAnnouncement(const PeerId& from, const pb::FileAnnouncement& message);
    void onManifestRequest(const PeerId& from);
    void onManifestResponse(const PeerId& from, const pb::ManifestResponse& message);
    void onChunkRequest(const PeerId& from, const pb::ChunkRequest& message);
    void onChunkData(const PeerId& from, const pb::ChunkData& message);
    void onChunkHeld(const PeerId& from, const pb::ChunkHeld& message);
    void onChunkReleased(const PeerId& from, const pb::ChunkReleased& message);

    //shared message helpers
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

} //namespace peyvand::storage
