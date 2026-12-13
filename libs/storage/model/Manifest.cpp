#include "Manifest.hpp"
#include "Sha256.hpp"

#include <algorithm>
#include <fstream>
#include <stdexcept>

namespace peyvand::storage {

namespace {

uint64_t expectedChunkCount(uint64_t fileSize, uint32_t chunkSize) {
    // this avoids overflow for large files
    return fileSize / chunkSize + (fileSize % chunkSize != 0 ? 1 : 0);
}

} // namespace

bool FileManifest::isConsistent() const {
    return chunkSize > 0 && chunkHashes.size() == expectedChunkCount(fileSize, chunkSize) &&
           fileId == computeId();
}

Hash FileManifest::computeId() const {
    std::vector<uint8_t> bytes;
    bytes.reserve(12 + chunkHashes.size() * Hash{}.size());
    for (int shift = 24; shift >= 0; shift -= 8) {
        bytes.push_back(static_cast<uint8_t>(chunkSize >> shift));
    }
    for (int shift = 56; shift >= 0; shift -= 8) {
        bytes.push_back(static_cast<uint8_t>(fileSize >> shift));
    }
    for (const Hash& hash : chunkHashes) {
        bytes.insert(bytes.end(), hash.begin(), hash.end());
    }
    return Sha256::hash(bytes);
}

uint32_t FileManifest::chunkLength(uint32_t index) const {
    if (index >= chunkCount()) { throw std::out_of_range("chunk index out of range"); }
    uint64_t offset = static_cast<uint64_t>(index) * chunkSize;
    return static_cast<uint32_t>(std::min<uint64_t>(chunkSize, fileSize - offset));
}

FileManifest FileManifest::build(const std::filesystem::path& path, uint32_t chunkSize) {
    if (chunkSize == 0) { throw std::invalid_argument("chunk size must be greater than zero"); }
    std::ifstream in(path, std::ios::binary);
    if (!in) { throw std::runtime_error("cannot open file: " + path.string()); }

    FileManifest manifest;
    manifest.name = path.filename().string();
    manifest.chunkSize = chunkSize;
    manifest.fileSize = std::filesystem::file_size(path);

    Sha256 wholeFile;
    std::vector<uint8_t> buffer(chunkSize);
    while (in) {
        in.read(reinterpret_cast<char*>(buffer.data()),
                static_cast<std::streamsize>(buffer.size()));
        std::streamsize got = in.gcount();
        if (got <= 0) { break; }
        std::span<const uint8_t> piece(buffer.data(), static_cast<size_t>(got));
        wholeFile.update(piece);
        manifest.chunkHashes.push_back(Sha256::hash(piece));
    }
    if (in.bad()) { throw std::runtime_error("read error: " + path.string()); }
    manifest.contentHash = wholeFile.finish();
    manifest.fileId = manifest.computeId();

    if (!manifest.isConsistent()) {
        throw std::runtime_error("file changed while it was being read: " + path.string());
    }
    return manifest;
}

std::vector<uint8_t> FileManifest::readChunk(const std::filesystem::path& path,
                                             uint32_t index) const {
    const FileManifest& manifest = *this;
    if (!manifest.isConsistent()) { throw std::invalid_argument("manifest is not consistent"); }
    uint32_t length = manifest.chunkLength(index);
    uint64_t offset = static_cast<uint64_t>(index) * manifest.chunkSize;

    std::ifstream in(path, std::ios::binary);
    if (!in) { throw std::runtime_error("cannot open file: " + path.string()); }
    in.seekg(static_cast<std::streamoff>(offset));

    std::vector<uint8_t> data(length);
    in.read(reinterpret_cast<char*>(data.data()), static_cast<std::streamsize>(length));
    if (static_cast<uint32_t>(in.gcount()) != length) {
        throw std::runtime_error("short read on chunk " + std::to_string(index));
    }
    return data;
}

bool FileManifest::verify(uint32_t index, std::span<const uint8_t> data) const {
    if (index >= chunkCount() || data.size() != chunkLength(index)) { return false; }
    return Sha256::hash(data) == chunkHashes[index];
}

} // namespace peyvand::storage
