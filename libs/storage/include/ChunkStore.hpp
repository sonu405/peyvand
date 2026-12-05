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

// Keeps chunk bytes on disk. Layout under the root folder:
//   chunks/<fileId hex>/<chunk index>.chunk   finished, verified chunks
//   tmp/                                      chunks still being written
// A chunk file only ever appears in chunks/ after its bytes are verified and fsynced.
class ChunkStore {
  public:
    // Creates the folders if needed and deletes leftover temporary files from an earlier crash.
    explicit ChunkStore(std::filesystem::path root);

    // Verifies sha256(data) == expectedHash, then writes durably (temp file, fsync, rename,
    // fsync of the folder). Returns HashMismatch and writes nothing if the hash is wrong.
    // Storing the same chunk twice is fine. Throws std::runtime_error on disk errors.
    PutResult put(const Hash& fileId, uint32_t index, const Hash& expectedHash,
                  std::span<const uint8_t> data);

    std::optional<std::vector<uint8_t>> get(const Hash& fileId, uint32_t index) const;
    bool has(const Hash& fileId, uint32_t index) const;

    // Returns true if a chunk was deleted.
    bool remove(const Hash& fileId, uint32_t index);
    void removeFile(const Hash& fileId);

    // Chunk indexes stored for a file, ascending.
    std::vector<uint32_t> list(const Hash& fileId) const;
    // Files that have at least a folder here.
    std::vector<Hash> listFiles() const;

    // Deletes unfinished temporary files. Returns how many were removed.
    size_t cleanTmp();

    std::filesystem::path pathOf(const Hash& fileId, uint32_t index) const;

  private:
    std::filesystem::path root_;
    uint64_t counter_ = 0;
};

} // namespace peyvand::storage
