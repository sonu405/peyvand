#pragma once

#include "Sha256.hpp"
#include <cstdint>
#include <filesystem>
#include <functional>
#include <span>
#include <string>
#include <vector>

namespace peyvand::storage {

constexpr uint32_t kDefaultChunkSize = 64 * 1024;

// file metadata and chunk hashes
struct FileManifest {
    Hash fileId{}; // whole file hash
    std::string name;
    uint64_t fileSize = 0;
    uint32_t chunkSize = 0;
    std::vector<Hash> chunkHashes; // one hash per chunk in order

    uint32_t chunkCount() const {
        return static_cast<uint32_t>(chunkHashes.size());
    }

    // return the size of one chunk
    uint32_t chunkLength(uint32_t index) const;

    // check that the file and chunk sizes agree
    bool isConsistent() const;
};

// build the manifest from a file
FileManifest buildManifest(const std::filesystem::path& path,
                           uint32_t chunkSize = kDefaultChunkSize);

// read one chunk from disk
std::vector<uint8_t> readChunk(const std::filesystem::path& path, const FileManifest& manifest,
                               uint32_t index);

// check the chunk size and hash
bool verifyChunk(const FileManifest& manifest, uint32_t index, std::span<const uint8_t> data);

// read a chunk by index
using ChunkSource = std::function<std::vector<uint8_t>(uint32_t index)>;

// rebuild and verify a file before replacing the output
void assembleFile(const FileManifest& manifest, const ChunkSource& getChunk,
                  const std::filesystem::path& outPath);

} // namespace peyvand::storage
