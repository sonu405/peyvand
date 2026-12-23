#include "ChunkStore.hpp"
#include "Chunker.hpp"
#include "MetadataDb.hpp"
#include "Placement.hpp"
#include "Sha256.hpp"
#include "StorageService.hpp"

#include <catch2/catch_test_macros.hpp>

#include <algorithm>
#include <array>
#include <cstdint>
#include <deque>
#include <filesystem>
#include <fstream>
#include <map>
#include <memory>
#include <stdexcept>
#include <string>
#include <vector>

namespace {

using namespace peyvand::storage;
namespace fs = std::filesystem;

struct TempDir {
    fs::path path;

    explicit TempDir(const std::string& tag) :
        path(fs::temp_directory_path() /
             ("peyvand_catch2_" + tag + "_" + std::to_string(std::uintptr_t(this)))) {
        fs::remove_all(path);
        fs::create_directories(path);
    }
    ~TempDir() {
        std::error_code ec;
        fs::remove_all(path, ec);
    }

    TempDir(const TempDir&) = delete;
    TempDir& operator=(const TempDir&) = delete;
};

PeerId makeStoragePeer(uint8_t value) {
    PeerId id{};
    id.fill(value);
    return id;
}

void writeFile(const fs::path& path, const std::vector<uint8_t>& data) {
    std::ofstream out(path, std::ios::binary | std::ios::trunc);
    REQUIRE(out.good());
    out.write(reinterpret_cast<const char*>(data.data()),
              static_cast<std::streamsize>(data.size()));
    out.close();
    REQUIRE(out.good());
}

std::vector<uint8_t> makePatternData(size_t size) {
    std::vector<uint8_t> data(size);
    for (size_t i = 0; i < size; ++i) {
        data[i] = static_cast<uint8_t>((i * 37 + 13) & 0xFF);
    }
    return data;
}

struct FakePacket {
    PeerId from;
    PeerId to;
    std::vector<uint8_t> bytes;
};

struct FakeCluster {
    struct Node : Network {
        FakeCluster& cluster;
        PeerId id;
        std::unique_ptr<ChunkStore> store;
        std::unique_ptr<MetadataDb> db;
        std::unique_ptr<StorageService> service;

        Node(FakeCluster& c, PeerId peerId, const fs::path& root, StorageConfig cfg) :
            cluster(c),
            id(peerId),
            store(std::make_unique<ChunkStore>(root)),
            db(std::make_unique<MetadataDb>(root / "storage.sqlite")),
            service(std::make_unique<StorageService>(
                id, *this, *db, *store, [&] { return cluster.now; }, cfg)) {}

        std::vector<PeerId> alivePeers() const override {
            return cluster.alive;
        }
        void send(const PeerId& to, std::vector<uint8_t> message) override {
            cluster.queue.push_back(FakePacket{id, to, std::move(message)});
        }
    };

    Millis now{0};
    std::vector<PeerId> alive;
    std::deque<FakePacket> queue;
    std::map<PeerId, std::unique_ptr<Node>> nodes;

    Node& addNode(const fs::path& root, PeerId id, StorageConfig cfg = {}) {
        alive.push_back(id);
        auto node = std::make_unique<Node>(*this, id, root, cfg);
        Node& ref = *node;
        nodes.emplace(id, std::move(node));
        return ref;
    }

    void drain() {
        while (!queue.empty()) {
            FakePacket pkt = std::move(queue.front());
            queue.pop_front();
            auto it = nodes.find(pkt.to);
            if (it != nodes.end()) { it->second->service->onMessage(pkt.from, pkt.bytes); }
        }
    }
};

} //namespace

TEST_CASE("Sha256 matches known test vectors and hex conversion", "[storage][sha256]") {
    const std::string empty;
    const std::string abc = "abc";

    CHECK(toHex(sha256({reinterpret_cast<const uint8_t*>(empty.data()), empty.size()})) ==
          "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855");

    const Hash abcHash = sha256({reinterpret_cast<const uint8_t*>(abc.data()), abc.size()});
    CHECK(toHex(abcHash) == "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad");

    Sha256 streaming;
    streaming.update({reinterpret_cast<const uint8_t*>("a"), 1});
    streaming.update({reinterpret_cast<const uint8_t*>("bc"), 2});
    CHECK(streaming.finish() == abcHash);

    const auto parsed = hashFromHex(toHex(abcHash));
    REQUIRE(parsed.has_value());
    CHECK(*parsed == abcHash);
    CHECK_FALSE(hashFromHex("not-a-hash").has_value());
}

TEST_CASE("Chunker builds, verifies, and reassembles files", "[storage][chunker]") {
    TempDir tmp("chunker");
    const fs::path src = tmp.path / "input.bin";
    const fs::path out = tmp.path / "output.bin";
    const auto data = makePatternData(10000);
    writeFile(src, data);

    const FileManifest manifest = buildManifest(src, 4096);
    CHECK(manifest.name == "input.bin");
    CHECK(manifest.fileSize == data.size());
    CHECK(manifest.chunkCount() == 3);
    CHECK(manifest.chunkLength(0) == 4096);
    CHECK(manifest.chunkLength(2) == 10000 - 8192);
    CHECK(manifest.isConsistent());

    auto chunk0 = readChunk(src, manifest, 0);
    CHECK(verifyChunk(manifest, 0, chunk0));
    chunk0[0] ^= 0xFF;
    CHECK_FALSE(verifyChunk(manifest, 0, chunk0));

    assembleFile(manifest, [&](uint32_t i) { return readChunk(src, manifest, i); }, out);
    REQUIRE(fs::exists(out));
    CHECK(buildManifest(out, 4096).fileId == manifest.fileId);

    const fs::path badOut = tmp.path / "bad.bin";
    CHECK_THROWS_AS(assembleFile(
                        manifest,
                        [&](uint32_t i) {
                            auto bytes = readChunk(src, manifest, i);
                            if (i == 1) bytes[0] ^= 0x01;
                            return bytes;
                        },
                        badOut),
                    std::runtime_error);
    CHECK_FALSE(fs::exists(badOut));
}

TEST_CASE("Placement is deterministic and keeps whole file off every peer",
          "[storage][placement]") {
    TempDir tmp("placement");
    const fs::path src = tmp.path / "file.bin";
    writeFile(src, makePatternData(12000));
    const FileManifest manifest = buildManifest(src, 4096);

    const PeerId p1 = makeStoragePeer(1);
    const PeerId p2 = makeStoragePeer(2);
    const PeerId p3 = makeStoragePeer(3);
    const PeerId p4 = makeStoragePeer(4);

    CHECK(rankPeers(manifest.fileId, 0, {p1, p2, p3, p4}) ==
          rankPeers(manifest.fileId, 0, {p4, p2, p1, p3}));

    const FilePlacement plan = planFile(manifest, {p1, p2, p3, p4}, 2);
    REQUIRE(plan.holders.size() == manifest.chunkCount());
    for (const auto& holders : plan.holders) {
        CHECK(holders.size() == 2);
        CHECK(holders[0] != holders[1]);
    }
    for (const PeerId& p : {p1, p2, p3, p4}) {
        CHECK_FALSE(holdsWholeFile(plan, p));
    }

    CHECK_THROWS_AS(planFile(manifest, {p1, p2}, 2), std::invalid_argument);
}

TEST_CASE("ChunkStore verifies hashes and cleans temp files", "[storage][chunkstore]") {
    TempDir tmp("chunkstore");
    ChunkStore store(tmp.path / "store");

    const std::vector<uint8_t> good = {1, 2, 3, 4};
    const std::vector<uint8_t> bad = {1, 2, 3, 5};
    const Hash fileId = sha256(good);
    const Hash expected = sha256(good);

    CHECK(store.put(fileId, 0, expected, bad) == PutResult::HashMismatch);
    CHECK_FALSE(store.has(fileId, 0));

    CHECK(store.put(fileId, 0, expected, good) == PutResult::Stored);
    CHECK(store.has(fileId, 0));
    REQUIRE(store.get(fileId, 0).value() == good);
    CHECK(store.list(fileId) == std::vector<uint32_t>{0});
    CHECK(store.listFiles() == std::vector<Hash>{fileId});

    const fs::path staleTmp = tmp.path / "store" / "tmp" / "stale.part";
    writeFile(staleTmp, {9, 9});
    CHECK(store.cleanTmp() == 1);
    CHECK_FALSE(fs::exists(staleTmp));

    CHECK(store.remove(fileId, 0));
    CHECK_FALSE(store.has(fileId, 0));
}

TEST_CASE("MetadataDb tracks manifests, locations, and local chunks", "[storage][db]") {
    TempDir tmp("db");
    const fs::path src = tmp.path / "data.bin";
    writeFile(src, makePatternData(9000));
    const FileManifest manifest = buildManifest(src, 4096);
    const PeerId p1 = makeStoragePeer(1);
    const PeerId p2 = makeStoragePeer(2);

    MetadataDb db(tmp.path / "storage.sqlite");
    CHECK(db.schemaVersion() >= 1);
    REQUIRE(db.addFile(manifest, FileState::Publishing));
    CHECK_FALSE(db.addFile(manifest, FileState::Publishing));
    CHECK(db.hasFile(manifest.fileId));
    CHECK(db.getState(manifest.fileId) == FileState::Publishing);

    db.setState(manifest.fileId, FileState::Available);
    CHECK(db.getState(manifest.fileId) == FileState::Available);

    const auto loaded = db.getManifest(manifest.fileId);
    REQUIRE(loaded.has_value());
    CHECK(loaded->chunkHashes == manifest.chunkHashes);

    db.addLocation(manifest.fileId, 0, p1);
    db.addLocation(manifest.fileId, 0, p2);
    CHECK(db.locations(manifest.fileId, 0).size() == 2);
    CHECK(db.removePeerLocations(p1) == 1);
    CHECK(db.locations(manifest.fileId, 0) == std::vector<PeerId>{p2});

    db.markLocal(manifest.fileId, 1);
    CHECK(db.hasLocal(manifest.fileId, 1));
    CHECK(db.localChunks(manifest.fileId) == std::vector<uint32_t>{1});
    CHECK(db.localFiles() == std::vector<Hash>{manifest.fileId});
    db.unmarkLocal(manifest.fileId, 1);
    CHECK_FALSE(db.hasLocal(manifest.fileId, 1));

    db.removeFile(manifest.fileId);
    CHECK_FALSE(db.hasFile(manifest.fileId));
}

TEST_CASE("StorageService publishes with in-flight pacing and recovers missing chunks",
          "[storage][service]") {
    TempDir tmp("service");
    const fs::path src = tmp.path / "big.bin";
    //5 chunks at default 64 KiB chunk size.
    writeFile(src, makePatternData(5 * kDefaultChunkSize));

    FakeCluster cluster;
    StorageConfig cfg;
    cfg.replicas = 2;
    cfg.maxInFlightPerPeer = 1;

    auto& n1 = cluster.addNode(tmp.path / "n1", makeStoragePeer(1), cfg);
    auto& n2 = cluster.addNode(tmp.path / "n2", makeStoragePeer(2), cfg);
    auto& n3 = cluster.addNode(tmp.path / "n3", makeStoragePeer(3), cfg);
    auto& n4 = cluster.addNode(tmp.path / "n4", makeStoragePeer(4), cfg);

    const PublishResult res = n1.service->publishFile(src);
    REQUIRE(res.started);

    //Respects maxInFlightPerPeer = 1: at most 1 queued StoreChunk per remote peer initially.
    std::map<PeerId, size_t> initialPerPeer;
    for (const auto& pkt : cluster.queue) {
        ++initialPerPeer[pkt.to];
    }
    for (const auto& [peer, count] : initialPerPeer) {
        CHECK(count <= cfg.maxInFlightPerPeer);
    }

    cluster.drain();
    CHECK(n1.service->publishStatus(res.fileId) == PublishStatus::Complete);
    CHECK(n2.service->availableFiles().size() == 1);
    CHECK(n3.service->availableFiles().size() == 1);
    CHECK(n4.service->availableFiles().size() == 1);

    //Removing a chunk file on disk and running recover() cleans up stale DB metadata.
    const auto localBefore = n1.db->localChunks(res.fileId);
    if (!localBefore.empty()) {
        const uint32_t idx = localBefore.front();
        REQUIRE(n1.store->remove(res.fileId, idx));
        n1.service->recover();
        CHECK_FALSE(n1.db->hasLocal(res.fileId, idx));
    }
}
