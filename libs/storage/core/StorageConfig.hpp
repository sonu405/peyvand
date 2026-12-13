#pragma once

#include <chrono>
#include <cstdint>

namespace peyvand::storage {

using Millis = std::chrono::milliseconds;

struct StorageConfig {
    uint32_t replicas = 2;
    Millis requestTimeout{3000};
    Millis rebalanceInterval{5000};
    uint32_t maxChunkBytes = 1024 * 1024;
    uint32_t maxChunkCount = 65536;
};

} // namespace peyvand::storage
