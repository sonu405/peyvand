#pragma once
#include <cstdint>
#include <string>
#include <vector>
#include "fileManifest.hpp"

inline std::vector<uint8_t> make_chunk_data(uint32_t chunk, uint32_t length) {
    std::vector<uint8_t> data(length);
    for (uint32_t i = 0; i < length; ++i)
        data[i] = (uint8_t)((chunk * 31 + i * 7) & 0xFF);
    return data;
}

// Placeholder hash (FNV-1a). Fine for catching accidental corruption in
// tests; swap in SHA-256 later behind this same function.
inline std::string hash_bytes(const std::vector<uint8_t>& d) {
    uint64_t h = 1469598103934665603ULL;
    for (uint8_t b : d) { h ^= b; h *= 1099511628211ULL; }
    return std::to_string(h);
}

inline FileManifest make_manifest(uint64_t filesize, uint32_t chunksize) {
    FileManifest m;
    m.name = "test.bin";
    m.filesize = filesize;
    m.chunksize = chunksize;
    m.num_chunk = (filesize + chunksize - 1) / chunksize;
    for (uint32_t i = 0; i < m.num_chunk; ++i)
        m.chunkhashes.push_back(hash_bytes(make_chunk_data(i, m.chunklength(i))));
    return m;
}