#pragma once

#include "Chunker.hpp"
#include "Placement.hpp"
#include "Sha256.hpp"

#include <SQLiteCpp/SQLiteCpp.h>

#include <cstdint>
#include <filesystem>
#include <map>
#include <optional>
#include <vector>

namespace peyvand::storage {

enum class FileState : int {
    Publishing = 0, //chunks are still being placed
    Available = 1,  //all chunks have enough copies
};

//stores manifests and chunk locations for this peer
class MetadataDb {
  public:
    //open the database and update its schema
    explicit MetadataDb(const std::filesystem::path& file);

    int schemaVersion() const;

    //save a consistent manifest and its chunk hashes
    bool addFile(const FileManifest& manifest, FileState state);
    bool hasFile(const Hash& fileId) const;
    std::optional<FileManifest> getManifest(const Hash& fileId) const;
    std::optional<uint32_t> chunkCount(const Hash& fileId) const;
    std::optional<FileState> getState(const Hash& fileId) const;
    void setState(const Hash& fileId, FileState state);
    std::vector<Hash> listFiles(std::optional<FileState> state = std::nullopt) const;
    void removeFile(const Hash& fileId);

    //save confirmed chunk locations
    void addLocation(const Hash& fileId, uint32_t index, const PeerId& peer);
    void removeLocation(const Hash& fileId, uint32_t index, const PeerId& peer);
    //remove every location reported for a peer
    size_t removePeerLocations(const PeerId& peer);
    std::vector<PeerId> locations(const Hash& fileId, uint32_t index) const;
    std::map<uint32_t, std::vector<PeerId>> allLocations(const Hash& fileId) const;

    //track chunks stored on this peer
    void markLocal(const Hash& fileId, uint32_t index);
    void unmarkLocal(const Hash& fileId, uint32_t index);
    bool hasLocal(const Hash& fileId, uint32_t index) const;
    std::vector<uint32_t> localChunks(const Hash& fileId) const;
    std::vector<Hash> localFiles() const;

  private:
    void migrate();

    mutable SQLite::Database db_;
};

} //namespace peyvand::storage
