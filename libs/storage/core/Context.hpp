#pragma once

#include "Events.hpp"
#include "HandlerTable.hpp"
#include "Inventory.hpp"
#include "Network.hpp"
#include "StorageConfig.hpp"
#include "persistence/ChunkStore.hpp"
#include "persistence/MetadataDb.hpp"
#include "peyvand/storage.pb.h"

#include <functional>
#include <span>

namespace peyvand::storage {

constexpr uint32_t kProtocolVersion = 1;

using StorageRouter =
    HandlerTable<pb::StorageMessage::BodyCase, const PeerID&, const pb::StorageMessage&>;

struct Context {
    Context(PeerID self, Network& network, MetadataDb& db, ChunkStore& store,
            std::function<Millis()> clock, StorageConfig config);

    bool send(const PeerID& to, pb::StorageMessage& message);
    void broadcast(pb::StorageMessage& message);
    void sendInventory(const PeerID& to, const Hash& file);
    bool storeChunk(const FileManifest& manifest, uint32_t index, std::span<const uint8_t> data);

    PeerID self;
    Network& net;
    MetadataDb& db;
    ChunkStore& store;
    std::function<Millis()> clock;
    StorageConfig config;
    Inventory inventory;
    Events events;
    StorageRouter router;
};

} // namespace peyvand::storage
