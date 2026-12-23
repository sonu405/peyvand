#include "Downloader.hpp"

#include <catch2/catch_test_macros.hpp>

#include <cstdint>
#include <vector>

namespace {

constexpr uint32_t kChunks = 8;

std::vector<uint8_t> expected(uint32_t chunk) {
    return std::vector<uint8_t>(16, static_cast<uint8_t>(chunk + 1));
}

bool verify(uint32_t chunk, const std::vector<uint8_t>& data) {
    return data == expected(chunk);
}

enum class Behaviour { Good, Corrupt, Timeout, Missing };

//In-memory IChunkSource: each peer has one fixed behaviour.
class FakeSource : public IChunkSource {
  public:
    explicit FakeSource(std::vector<Behaviour> peers) : peers_(std::move(peers)) {}

    FetchResult fetch(int peer, uint32_t chunk, std::chrono::milliseconds) override {
        switch (peers_[static_cast<size_t>(peer)]) {
        case Behaviour::Good:
            return {FetchStatus::Ok, expected(chunk)};
        case Behaviour::Corrupt:
            return {FetchStatus::Ok, {0}};
        case Behaviour::Timeout:
            return {FetchStatus::Timeout, {}};
        case Behaviour::Missing:
            break;
        }
        return {FetchStatus::NotFound, {}};
    }

  private:
    const std::vector<Behaviour> peers_;
};

//every chunk is held by both peers
const std::vector<std::vector<int>> kBothHold(kChunks, std::vector<int>{0, 1});

void checkRecoversFrom(Behaviour bad) {
    FakeSource source({bad, Behaviour::Good});
    Downloader downloader(kChunks, kBothHold, source, 2, verify);

    REQUIRE(downloader.run());
    CHECK(downloader.lost_chunks() == 0);
    CHECK(downloader.served_by(0) == 0);
    CHECK(downloader.served_by(1) == kChunks);
    for (uint32_t i = 0; i < kChunks; ++i) {
        CHECK(downloader.chunk(i) == expected(i));
    }
}

} //namespace

TEST_CASE("Downloader fetches every chunk from healthy peers", "[download]") {
    FakeSource source({Behaviour::Good, Behaviour::Good});
    Downloader downloader(kChunks, kBothHold, source, 2, verify);

    REQUIRE(downloader.run());
    CHECK(downloader.served_by(0) + downloader.served_by(1) == kChunks);
}

TEST_CASE("Downloader recovers from a corrupt peer", "[download]") {
    checkRecoversFrom(Behaviour::Corrupt);
}

TEST_CASE("Downloader recovers from a peer that times out", "[download]") {
    checkRecoversFrom(Behaviour::Timeout);
}

TEST_CASE("Downloader recovers from a peer missing its chunks", "[download]") {
    checkRecoversFrom(Behaviour::Missing);
}

TEST_CASE("Downloader reports lost chunks when no holder can serve", "[download]") {
    FakeSource source({Behaviour::Missing, Behaviour::Missing});
    Downloader downloader(kChunks, kBothHold, source, 2, verify);

    CHECK_FALSE(downloader.run());
    CHECK(downloader.lost_chunks() == kChunks);
}