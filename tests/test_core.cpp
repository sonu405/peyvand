#include "ChannelMux.hpp"
#include "Dispatcher.hpp"
#include "Migrations.hpp"
#include "PeerBook.hpp"
#include "PeerID.hpp"
#include "ReliableTransport.hpp"

#include <SQLiteCpp/SQLiteCpp.h>
#include <asio.hpp>
#include <catch2/catch_test_macros.hpp>

#include <array>
#include <chrono>
#include <cstdint>
#include <deque>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

namespace {

PeerID makeId(uint8_t fill) {
    std::array<uint8_t, PeerID::size> bytes{};
    bytes.fill(fill);
    return *PeerID::from_bytes(bytes);
}

PeerBook::Endpoint makeEp(const char* ip, uint16_t port) {
    return PeerBook::Endpoint(asio::ip::make_address_v4(ip), port);
}

peyvand::Packet makePacket(const PeerID& sender, peyvand::MessageType type, uint32_t sessionId,
                           const google::protobuf::Message& body) {
    peyvand::Packet pkt;
    pkt.set_sender_id(sender.bytes().data(), sender.bytes().size());
    pkt.set_type(type);
    pkt.set_session_id(sessionId);
    REQUIRE(body.SerializeToString(pkt.mutable_payload()));
    return pkt;
}

} //namespace

TEST_CASE("PeerID generation and formatting", "[core][peerid]") {
    const PeerID a = PeerID::generate();
    const PeerID b = PeerID::generate();

    CHECK(a != b);
    CHECK((a <=> b) != 0);

    const std::string text = a.to_string();
    REQUIRE(text.size() == 36);
    CHECK(text[8] == '-');
    CHECK(text[13] == '-');
    CHECK(text[18] == '-');
    CHECK(text[23] == '-');
    CHECK(a.short_tag().size() == 4);
    CHECK(a.short_tag() == text.substr(0, 4));

    const auto roundTrip = PeerID::from_bytes(a.bytes());
    REQUIRE(roundTrip.has_value());
    CHECK(*roundTrip == a);

    const std::array<uint8_t, 5> tooShort{};
    CHECK_FALSE(PeerID::from_bytes(tooShort).has_value());

    std::unordered_map<PeerID, int> map;
    map[a] = 1;
    map[b] = 2;
    CHECK(map[a] == 1);
    CHECK(map[b] == 2);
}

TEST_CASE("PeerBook candidate lifecycle and session validation", "[core][peerbook]") {
    PeerBook::Book book;
    const auto ep = makeEp("127.0.0.1", 9001);
    const PeerID id = makeId(0x11);
    const PeerID wrongId = makeId(0x22);
    const auto t0 = PeerBook::Clock::now();

    CHECK(book.addCandidate(ep));
    CHECK_FALSE(book.addCandidate(ep, id)); //duplicate endpoint pins PeerID
    CHECK_FALSE(book.hasSynSentCandidate(ep));

    const auto firstProbes = book.dueCandidates(t0, std::chrono::seconds(2), 2);
    REQUIRE(firstProbes.size() == 1);
    CHECK(firstProbes[0].endpoint == ep);
    CHECK(firstProbes[0].session_id != 0);
    CHECK(book.hasSynSentCandidate(ep));

    //Not due again before retry window expires.
    CHECK(book.dueCandidates(t0 + std::chrono::seconds(1), std::chrono::seconds(2), 2).empty());

    //Wrong session_id or pinned PeerID must fail completion.
    CHECK_FALSE(book.completeCandidate(ep, id, firstProbes[0].session_id + 1));
    CHECK_FALSE(book.completeCandidate(ep, wrongId, firstProbes[0].session_id));

    REQUIRE(book.completeCandidate(ep, id, firstProbes[0].session_id));
    CHECK_FALSE(book.hasSynSentCandidate(ep));

    book.updateToKnown(id, ep, t0);
    book.updateToEstablished(id, ep, t0, firstProbes[0].session_id);
    CHECK(book.isEstablished(id));
    CHECK(book.isEstablished(ep));
    CHECK_FALSE(book.addCandidate(ep, id));

    CHECK(book.touch(id, ep, firstProbes[0].session_id));
    CHECK_FALSE(book.touch(id, ep, 0));
    CHECK_FALSE(book.touch(id, ep, firstProbes[0].session_id + 1));
    CHECK_FALSE(book.touch(id, makeEp("127.0.0.1", 9002), firstProbes[0].session_id));
}

TEST_CASE("PeerBook evicts exhausted candidates and persists known peers", "[core][peerbook]") {
    PeerBook::Book book;
    const auto ep = makeEp("127.0.0.1", 9003);
    const PeerID id = makeId(0x33);
    const auto t0 = PeerBook::Clock::now();

    REQUIRE(book.addCandidate(ep, id));
    CHECK(book.dueCandidates(t0, std::chrono::seconds(1), 2).size() == 1);
    CHECK(book.dueCandidates(t0 + std::chrono::seconds(1), std::chrono::seconds(1), 2).size() == 1);
    CHECK(book.dueCandidates(t0 + std::chrono::seconds(2), std::chrono::seconds(1), 2).empty());

    SQLite::Database db(":memory:", SQLite::OPEN_READWRITE | SQLite::OPEN_CREATE);
    migrate(db);
    book.updateToKnown(id, ep, t0);
    book.flushKnown(db);

    PeerBook::Book reloaded;
    CHECK(reloaded.loadKnownAsCandidates(db, 16) == 1);
    const auto probes = reloaded.dueCandidates(t0, std::chrono::seconds(1), 2);
    REQUIRE(probes.size() == 1);
    CHECK(probes[0].endpoint == ep);
}

TEST_CASE("Dispatcher validates sender_id and applies gate", "[core][dispatcher]") {
    Dispatcher dispatcher;
    const PeerID sender = makeId(0x44);
    const auto ep = makeEp("127.0.0.1", 9010);

    bool allow = false;
    int calls = 0;
    dispatcher.setGate([&](const auto&, const PeerID&, const peyvand::Packet&) { return allow; });
    dispatcher.on(peyvand::MESSAGE_TYPE_PING, [&](const auto&, const PeerID& id, const auto&) {
        CHECK(id == sender);
        ++calls;
    });

    peyvand::Packet bad;
    bad.set_sender_id("short");
    bad.set_type(peyvand::MESSAGE_TYPE_PING);
    allow = true;
    dispatcher.dispatch(ep, bad);
    CHECK(calls == 0);

    const peyvand::Packet good = makePacket(sender, peyvand::MESSAGE_TYPE_PING, 1, peyvand::Ping{});
    allow = false;
    dispatcher.dispatch(ep, good);
    CHECK(calls == 0);

    allow = true;
    dispatcher.dispatch(ep, good);
    CHECK(calls == 1);
}

TEST_CASE("ReliableTransport reorders packets, queues past window, and resets on forget",
          "[core][transport]") {
    const PeerID a = makeId(0x01);
    const PeerID b = makeId(0x02);

    std::deque<std::pair<PeerID, peyvand::Data>> wireData;
    std::vector<std::string> deliveredB;

    ReliableTransport* txA = nullptr;
    ReliableTransport rxB([](const PeerID&, const peyvand::Data&) {},
                          [&](const PeerID&, const peyvand::Ack& ack) { txA->onAck(b, ack); },
                          [&](const PeerID& from, const std::string& payload) {
                              CHECK(from == a);
                              deliveredB.push_back(payload);
                          });
    ReliableTransport sender(
        [&](const PeerID& to, const peyvand::Data& data) { wireData.emplace_back(to, data); },
        [](const PeerID&, const peyvand::Ack&) {}, [](const PeerID&, const std::string&) {});
    txA = &sender;

    //Queue more messages than WINDOW_SIZE (4).
    for (int i = 0; i < 6; ++i) {
        sender.send(b, "msg-" + std::to_string(i));
    }
    REQUIRE(wireData.size() == static_cast<size_t>(ReliableTransport::WINDOW_SIZE));

    //Deliver seq 1 before seq 0 to verify Selective Repeat reordering.
    const auto d0 = wireData[0];
    const auto d1 = wireData[1];
    const auto d2 = wireData[2];
    const auto d3 = wireData[3];
    wireData.clear();

    rxB.onData(a, d1.second);
    CHECK(deliveredB.empty());
    rxB.onData(a, d0.second);
    REQUIRE(deliveredB.size() == 2);
    CHECK(deliveredB[0] == "msg-0");
    CHECK(deliveredB[1] == "msg-1");

    //Duplicate packet is ignored (still ACKed).
    rxB.onData(a, d0.second);
    CHECK(deliveredB.size() == 2);

    //Draining the rest delivers queued msgs 4 and 5 too.
    rxB.onData(a, d2.second);
    rxB.onData(a, d3.second);
    while (!wireData.empty()) {
        const auto next = wireData.front();
        wireData.pop_front();
        rxB.onData(a, next.second);
    }
    REQUIRE(deliveredB.size() == 6);
    CHECK(deliveredB[5] == "msg-5");

    //forget() resets sequence state so a restarted sender at seq 0 delivers cleanly.
    sender.forget(b);
    rxB.forget(a);
    deliveredB.clear();
    wireData.clear();
    sender.send(b, "after-restart");
    REQUIRE(wireData.size() == 1);
    CHECK(wireData[0].second.seq() == 0);
    rxB.onData(a, wireData[0].second);
    REQUIRE(deliveredB.size() == 1);
    CHECK(deliveredB[0] == "after-restart");
}

TEST_CASE("ChannelMux fragments, reassembles, and drops incomplete messages on forget",
          "[core][mux]") {
    const PeerID a = makeId(0x0a);
    const PeerID b = makeId(0x0b);

    std::vector<std::string> frames;
    std::vector<std::string> received;

    ChannelMux mux([&](const PeerID&, const std::string& frame) { frames.push_back(frame); });
    mux.onChannel(ChannelMux::kStorage, [&](const PeerID& from, std::string msg) {
        CHECK(from == a);
        received.push_back(std::move(msg));
    });

    CHECK_FALSE(mux.send(b, 0, "reserved"));
    CHECK_FALSE(mux.send(b, ChannelMux::kChat, "unregistered"));

    //Multi-frame round trip (~64 KiB payload).
    const std::string big(65536, 'x');
    REQUIRE(mux.send(b, ChannelMux::kStorage, big));
    CHECK(frames.size() > 1);
    for (const auto& frame : frames) {
        mux.onFrame(a, frame);
    }
    REQUIRE(received.size() == 1);
    CHECK(received[0] == big);

    //Partial message followed by forget() discards buffered fragments.
    received.clear();
    mux.onFrame(a, frames.front());
    mux.forget(a);
    mux.onFrame(a, frames.back());
    CHECK(received.empty());
    CHECK(mux.droppedFrames() >= 1);
}
