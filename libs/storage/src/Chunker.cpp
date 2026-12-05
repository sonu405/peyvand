#include "Chunker.hpp"

#include <algorithm>
#include <fstream>
#include <stdexcept>

namespace peyvand::storage {

namespace {

uint64_t expectedChunkCount(uint64_t fileSize, uint32_t chunkSize) {
    // Written this way (not (size + chunk - 1) / chunk) so huge sizes cannot overflow.
    return fileSize / chunkSize + (fileSize % chunkSize != 0 ? 1 : 0);
}

} // namespace

bool FileManifest::isConsistent() const {
    return chunkSize > 0 && chunkHashes.size() == expectedChunkCount(fileSize, chunkSize);
}

uint32_t FileManifest::chunkLength(uint32_t index) const {
    if (index >= chunkCount()) {
        throw std::out_of_range("chunk index out of range");
    }
    uint64_t offset = static_cast<uint64_t>(index) * chunkSize;
    return static_cast<uint32_t>(std::min<uint64_t>(chunkSize, fileSize - offset));
}

FileManifest buildManifest(const std::filesystem::path& path, uint32_t chunkSize) {
    if (chunkSize == 0) {
        throw std::invalid_argument("chunk size must be greater than zero");
    }
    std::ifstream in(path, std::ios::binary);
    if (!in) {
        throw std::runtime_error("cannot open file: " + path.string());
    }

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
        if (got <= 0) {
            break;
        }
        std::span<const uint8_t> piece(buffer.data(), static_cast<size_t>(got));
        wholeFile.update(piece);
        manifest.chunkHashes.push_back(sha256(piece));
    }
    if (in.bad()) {
        throw std::runtime_error("read error: " + path.string());
    }
    manifest.fileId = wholeFile.finish();

    if (!manifest.isConsistent()) {
        throw std::runtime_error("file changed while it was being read: " + path.string());
    }
    return manifest;
}

std::vector<uint8_t> readChunk(const std::filesystem::path& path, const FileManifest& manifest,
                               uint32_t index) {
    if (!manifest.isConsistent()) {
        throw std::invalid_argument("manifest is not consistent");
    }
    uint32_t length = manifest.chunkLength(index);
    uint64_t offset = static_cast<uint64_t>(index) * manifest.chunkSize;

    std::ifstream in(path, std::ios::binary);
    if (!in) {
        throw std::runtime_error("cannot open file: " + path.string());
    }
    in.seekg(static_cast<std::streamoff>(offset));

    std::vector<uint8_t> data(length);
    in.read(reinterpret_cast<char*>(data.data()), static_cast<std::streamsize>(length));
    if (static_cast<uint32_t>(in.gcount()) != length) {
        throw std::runtime_error("short read on chunk " + std::to_string(index));
    }
    return data;
}

bool verifyChunk(const FileManifest& manifest, uint32_t index, std::span<const uint8_t> data) {
    if (index >= manifest.chunkCount()) {
        return false;
    }
    if (data.size() != manifest.chunkLength(index)) {
        return false;
    }
    return sha256(data) == manifest.chunkHashes[index];
}

void assembleFile(const FileManifest& manifest, const ChunkSource& getChunk,
                  const std::filesystem::path& outPath) {
    if (!manifest.isConsistent()) {
        throw std::invalid_argument("manifest is not consistent");
    }

    // Write to a temporary name first, rename only when everything checked out.
    std::filesystem::path partPath = outPath;
    partPath += ".part";

    try {
        std::ofstream out(partPath, std::ios::binary | std::ios::trunc);
        if (!out) {
            throw std::runtime_error("cannot create file: " + partPath.string());
        }

        Sha256 wholeFile;
        for (uint32_t i = 0; i < manifest.chunkCount(); ++i) {
            std::vector<uint8_t> data = getChunk(i);
            if (!verifyChunk(manifest, i, data)) {
                throw std::runtime_error("chunk " + std::to_string(i) + " failed verification");
            }
            wholeFile.update(data);
            out.write(reinterpret_cast<const char*>(data.data()),
                      static_cast<std::streamsize>(data.size()));
        }
        out.close();
        if (!out) {
            throw std::runtime_error("write error: " + partPath.string());
        }
        if (wholeFile.finish() != manifest.fileId) {
            throw std::runtime_error("assembled file does not match the file fingerprint");
        }
        std::filesystem::rename(partPath, outPath);
    } catch (...) {
        std::error_code ignored;
        std::filesystem::remove(partPath, ignored);
        throw;
    }
}

} // namespace peyvand::storage
