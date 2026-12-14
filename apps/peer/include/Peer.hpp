#pragma once

#include "ChannelMux.hpp"
#include "Dispatcher.hpp"
#include "PeerID.hpp"
#include "ReliableTransport.hpp"
#include "peyvand/packet.pb.h"
#include <PeerBook.hpp>
#include <asio.hpp>
#include <asio/awaitable.hpp>
#include <chrono>
#include <functional>
#include <optional>
#include <spdlog/spdlog.h>
#include <string_view>
#include <vector>

using asio::awaitable;
using asio::ip::udp;

using asio::awaitable;

class Peer {
  public:
    using PeerListener = std::function<void(const PeerID&)>;

    static constexpr auto kTick = std::chrono::milliseconds(500);
    static constexpr auto kRetryDelay = std::chrono::seconds(2);
    static constexpr int kMaxAttempts = 5;
    static constexpr auto kHeartbeatInterval = std::chrono::seconds(2);
    static constexpr auto kSessionTimeout = std::chrono::seconds(10);
    //maximum Peers in each response to Peer Exchange Request (PEX)
    static constexpr int kPexMax = 20;
    static constexpr auto kPexInterval = std::chrono::seconds(30);

    Peer(asio::io_context& ctx, uint16_t port, SQLite::Database& db);
    awaitable<void> handleReq();
    awaitable<void> probeLoop();
    awaitable<void> heartBeatsLoop();
    awaitable<void> pexLoop();

    //Stage 2 -- reliable transport
    awaitable<void> reliableLoop(); //periodically tick() -> timeouts/retransmit
    void reliableSend(const PeerID& to, const std::string& msg);

    //Listeners observe future established-peer membership transitions.
    void addPeerUpListener(PeerListener listener);
    void addPeerDownListener(PeerListener listener);

    void onChannel(ChannelMux::Channel channel, ChannelMux::MessageHandler handler);
    bool sendChannel(const PeerID& to, ChannelMux::Channel channel, std::string_view message);

    template <std::derived_from<google::protobuf::Message> Msg>
    void sendPacket(const asio::ip::udp::endpoint& to, peyvand::MessageType type, const Msg& body,
                    uint32_t session_id) {
        peyvand::Packet pkt;
        pkt.set_id(nextId_++);
        pkt.set_sender_id(std::string(reinterpret_cast<const char*>(peerId_.bytes().data()),
                                      peerId_.bytes().size()));
        pkt.set_type(type);
        pkt.set_session_id(session_id);

        if (!body.SerializeToString(pkt.mutable_payload())) {
            spdlog::error("failed to serialize payload");
            return;
        }

        auto wire = std::make_shared<std::string>();
        if (!pkt.SerializeToString(wire.get())) {
            spdlog::error("failed to serialize packet");
            return;
        }

        socket_.async_send_to(asio::buffer(*wire), to,
                              [wire](const asio::error_code& ec, std::size_t) {
                                  if (ec) spdlog::warn("send failed: {}", ec.message());
                              });
    }

    template <std::derived_from<google::protobuf::Message> Msg>
    bool sendPacketSync(const asio::ip::udp::endpoint& to, peyvand::MessageType type,
                        const Msg& body, uint32_t session_id)  { //added session id
        peyvand::Packet pkt;
        pkt.set_id(nextId_++);
        pkt.set_sender_id(std::string(reinterpret_cast<const char*>(peerId_.bytes().data()),
                                      peerId_.bytes().size()));
        pkt.set_type(type);
        pkt.set_session_id(session_id);

        if (!body.SerializeToString(pkt.mutable_payload())) {
            spdlog::error("failed to serialize payload");
            return false;
        }

        std::string wire;
        if (!pkt.SerializeToString(&wire)) {
            spdlog::error("failed to serialize packet");
            return false;
        }

        asio::error_code ec;
        socket_.send_to(asio::buffer(wire), to, 0, ec);
        if (ec) {
            spdlog::warn("send to {}:{} failed: {}", to.address().to_string(), to.port(),
                         ec.message());
            return false;
        }
        return true;
    }

    std::vector<asio::ip::udp::endpoint> load_bootstrap_file(const std::filesystem::path& path);
    std::optional<asio::ip::udp::endpoint> parse_bootstrap_line(std::string_view line);
    void GoodbyeAll();
    void loadKnownPeers();
    void saveKnownPeers();

    //Getters
    SQLite::Database& db();
    const PeerID& peerId() const {
        return peerId_;
    }
    uint16_t port() const {
        return socket_.local_endpoint().port();
    }

    //Attributes
    PeerBook::Book peerBook;

  private:
    void notifyPeerUp(const PeerID& id);
    void notifyPeerDown(const PeerID& id);
    void removeEstablishedPeer(const PeerID& id);

    SQLite::Database& db_;
    PeerID peerId_;
    udp::socket socket_;
    Dispatcher dispatcher_;
    ChannelMux mux_;
    std::optional<ReliableTransport> reliable_; //Stage 2 (constructor mein emplace hota)

    std::vector<PeerListener> peerUpListeners_;
    std::vector<PeerListener> peerDownListeners_;

    //Packet id's
    uint64_t nextId_ = 1;

    PeerID load_or_create_identity(SQLite::Database& db);
};
