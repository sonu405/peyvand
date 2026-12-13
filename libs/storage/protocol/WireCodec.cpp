#include "WireCodec.hpp"

#include <cstring>

namespace peyvand::storage {

void toProto(const FileManifest& manifest, pb::Manifest& output) {
    output.set_file_id(reinterpret_cast<const char*>(manifest.fileId.data()),
                       manifest.fileId.size());
    output.set_content_hash(reinterpret_cast<const char*>(manifest.contentHash.data()),
                            manifest.contentHash.size());
    output.set_name(manifest.name);
    output.set_file_size(manifest.fileSize);
    output.set_chunk_size(manifest.chunkSize);
    for (const Hash& hash : manifest.chunkHashes) {
        output.add_chunk_hashes(reinterpret_cast<const char*>(hash.data()), hash.size());
    }
}

std::optional<FileManifest> fromProto(const pb::Manifest& input, const StorageConfig& config) {
    if (input.file_id().size() != Hash{}.size() || input.content_hash().size() != Hash{}.size() ||
        input.name().size() > 255 || input.chunk_size() == 0 ||
        input.chunk_size() > config.maxChunkBytes || input.chunk_hashes_size() < 0 ||
        static_cast<uint32_t>(input.chunk_hashes_size()) > config.maxChunkCount) {
        return std::nullopt;
    }

    FileManifest manifest;
    std::memcpy(manifest.fileId.data(), input.file_id().data(), manifest.fileId.size());
    std::memcpy(manifest.contentHash.data(), input.content_hash().data(),
                manifest.contentHash.size());
    manifest.name = input.name();
    manifest.fileSize = input.file_size();
    manifest.chunkSize = input.chunk_size();
    manifest.chunkHashes.reserve(static_cast<size_t>(input.chunk_hashes_size()));
    for (const std::string& value : input.chunk_hashes()) {
        if (value.size() != Hash{}.size()) { return std::nullopt; }
        Hash hash{};
        std::memcpy(hash.data(), value.data(), hash.size());
        manifest.chunkHashes.push_back(hash);
    }
    if (!manifest.isConsistent()) { return std::nullopt; }
    return manifest;
}

} // namespace peyvand::storage
