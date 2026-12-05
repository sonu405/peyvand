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

// The "recipe card" of a file: what it is, how many chunks, and the fingerprint of each.
struct FileManifest {
    Hash fileId{}; // fingerprint of the whole file
    std::string name;
    uint64_t fileSize = 0;
    uint32_t chunkSize = 0;
    std::vector<Hash> chunkHashes; // one fingerprint per chunk, in order

    uint32_t chunkCount() const {
        return static_cast<uint32_t>(chunkHashes.size());
    }

    // Bytes in chunk `index`. Every chunk is chunkSize except the last, which may be shorter.
    uint32_t chunkLength(uint32_t index) const;

    // False if the numbers do not add up (a bad or tampered manifest).
    bool isConsistent() const;
};

// Reads the file once and builds its manifest.
FileManifest buildManifest(const std::filesystem::path& path,
                           uint32_t chunkSize = kDefaultChunkSize);

// Reads chunk `index` of the file straight from disk.
std::vector<uint8_t> readChunk(const std::filesystem::path& path, const FileManifest& manifest,
                               uint32_t index);

// True only if the bytes are the right length and match the fingerprint in the manifest.
bool verifyChunk(const FileManifest& manifest, uint32_t index, std::span<const uint8_t> data);

// Gives back the bytes of chunk `index`. Later this will fetch from disk or from a peer.
using ChunkSource = std::function<std::vector<uint8_t>(uint32_t index)>;

// Rebuilds the file from its chunks. Every chunk is verified, then the whole file is verified.
// Throws on any failure, and leaves no half-written output file behind.
void assembleFile(const FileManifest& manifest, const ChunkSource& getChunk,
                  const std::filesystem::path& outPath);

} // namespace peyvand::storage
