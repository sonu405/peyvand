#pragma once

#include "Sha256.hpp"

#include <cstdint>
#include <filesystem>
#include <optional>
#include <span>
#include <vector>

namespace peyvand::storage {

enum class PutResult {
    Stored,
    HashMismatch,
};

// stores verified chunks under the storage root
class ChunkStore {
  public:
    // create storage folders and clear old temporary files
    explicit ChunkStore(std::filesystem::path root);

    // verify the hash and write the chunk durably
    PutResult put(const Hash& fileId, uint32_t index, const Hash& expectedHash,
                  std::span<const uint8_t> data);

    std::optional<std::vector<uint8_t>> get(const Hash& fileId, uint32_t index) const;
    bool has(const Hash& fileId, uint32_t index) const;

    // return true when a chunk was removed
    bool remove(const Hash& fileId, uint32_t index);
    void removeFile(const Hash& fileId);

    // list stored chunk indexes in order
    std::vector<uint32_t> list(const Hash& fileId) const;
    // list files with chunk folders
    std::vector<Hash> listFiles() const;

    // remove old temporary files
    size_t cleanTmp();

    std::filesystem::path pathOf(const Hash& fileId, uint32_t index) const;

  private:
    std::filesystem::path root_;
    uint64_t counter_ = 0;
};

} // namespace peyvand::storage
