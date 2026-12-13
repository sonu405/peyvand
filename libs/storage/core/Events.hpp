#pragma once

#include "Sha256.hpp"
#include "Signal.hpp"

#include <cstdint>
#include <string>

namespace peyvand::storage {

enum class PublishStatus { Unknown, InProgress, Complete, Failed };
enum class DownloadStatus { Unknown, InProgress, Complete, Failed };

struct PublishResult {
    bool started = false;
    Hash fileId{};
    std::string error;
};

struct Events {
    Signal<Hash> fileKnown;
    Signal<Hash> inventoryChanged;
    Signal<Hash, uint32_t> chunkStored;
    Signal<Hash, PublishStatus> publishFinished;
    Signal<Hash, DownloadStatus> downloadFinished;
};

} // namespace peyvand::storage
