#pragma once

#include "Manifest.hpp"
#include "Sha256.hpp"

#include <SQLiteCpp/SQLiteCpp.h>

#include <cstdint>
#include <filesystem>
#include <optional>
#include <vector>

namespace peyvand::storage {

enum class FileState : int {
    Publishing = 0, // chunks are still being placed
    Available = 1,  // all chunks have enough copies
};

class MetadataDb {
  public:
    explicit MetadataDb(const std::filesystem::path& file);

    int schemaVersion() const;

    bool addFile(const FileManifest& manifest, FileState state);
    bool hasFile(const Hash& fileId) const;
    std::optional<FileManifest> getManifest(const Hash& fileId) const;
    std::optional<uint32_t> chunkCount(const Hash& fileId) const;
    std::optional<FileState> getState(const Hash& fileId) const;
    void setState(const Hash& fileId, FileState state);
    std::vector<Hash> listFiles(std::optional<FileState> state = std::nullopt) const;
    void removeFile(const Hash& fileId);

    void markLocal(const Hash& fileId, uint32_t index);
    void unmarkLocal(const Hash& fileId, uint32_t index);
    bool hasLocal(const Hash& fileId, uint32_t index) const;
    std::vector<uint32_t> localChunks(const Hash& fileId) const;
    std::vector<Hash> localFiles() const;

  private:
    void migrate();

    mutable SQLite::Database db_;
};

} // namespace peyvand::storage
