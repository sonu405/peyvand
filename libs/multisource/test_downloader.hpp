#pragma once
// we need to create chunk holders for test.
#include <cstdint>
#include <vector>

// Chunk i is held by peers i%4 and (i+1)%4.
inline std::vector<std::vector<int>> make_holders(uint32_t num_chunks) {
    std::vector<std::vector<int>> holders;
    for (uint32_t i = 0; i < num_chunks; ++i) {
        holders.push_back({ (int)(i % 4), (int)((i + 1) % 4) });
    }
    return holders;
}