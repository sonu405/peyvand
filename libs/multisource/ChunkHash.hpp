#pragma once

#include<cstdint>
#include<string>
#include<vector>

// FNV-1a placeholder. Must give the same result as hash_bytes in test.h
// until both are replaced by SHA-256.
inline std::string hashChunk(const std::vector<uint8_t>& data) {
    uint64_t h = 1469598103934665603ULL;
    for (uint8_t b : data) {
        h ^= b; //xor
        h *= 1099511628211ULL;  
    }
    return std::to_string(h);
}