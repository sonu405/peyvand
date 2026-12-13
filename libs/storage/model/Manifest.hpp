#pragma once

#include "Sha256.hpp"
#include <cstdint>
#include <filesystem>
#include <span>
#include <string>
#include <vector>

namespace peyvand::storage {

constexpr uint32_t kDefaultChunkSize = 1024 * 1024;

struct FileManifest {
    Hash fileId{};
    Hash contentHash{};
    std::string name;
    uint64_t fileSize = 0;
    uint32_t chunkSize = 0;
    std::vector<Hash> chunkHashes;

    static FileManifest build(const std::filesystem::path& path,
                              uint32_t chunkSize = kDefaultChunkSize);
    Hash computeId() const;
    bool isConsistent() const;

    uint32_t chunkCount() const {
        return static_cast<uint32_t>(chunkHashes.size());
    }

    uint32_t chunkLength(uint32_t index) const;
    bool verify(uint32_t index, std::span<const uint8_t> data) const;
    std::vector<uint8_t> readChunk(const std::filesystem::path& path, uint32_t index) const;
};

} // namespace peyvand::storage
