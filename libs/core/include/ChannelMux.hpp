#pragma once

#include "PeerID.hpp"

#include <compare>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <map>
#include <string>
#include <string_view>
#include <unordered_map>

// Splits application messages into frames that fit inside the reliable UDP payload.
// All methods are intended to run on the peer's single event-loop thread.
class ChannelMux {
  public:
    using Channel = uint8_t;
    using SendFrame = std::function<void(const PeerID& to, const std::string& frame)>;
    using MessageHandler = std::function<void(const PeerID& from, std::string message)>;

    static constexpr Channel kChat = 1;
    static constexpr Channel kStorage = 2;
    static constexpr std::size_t kFragmentPayloadBytes = 1100;
    static constexpr std::size_t kFrameHeaderBytes = 2;
    static constexpr std::size_t kMaxMessageBytes = 16 * 1024 * 1024;
    static constexpr std::size_t kMaxBufferedBytes = 64 * 1024 * 1024;
    static constexpr std::size_t kMaxConcurrentMessages = 256;

    explicit ChannelMux(SendFrame sendFrame);

    // Register or replace the handler for one application channel. Channel zero is reserved.
    void onChannel(Channel channel, MessageHandler handler);

    // Queue one whole application message as ordered frames. Returns false for an invalid
    // channel, unregistered channel, missing sender, or a message above the size limit.
    bool send(const PeerID& to, Channel channel, std::string_view message);

    // Feed one already reliably-delivered frame. Complete messages are sent to their handler.
    void onFrame(const PeerID& from, std::string_view frame);

    // Drop incomplete messages from a peer, for example after membership reports it left.
    void forget(const PeerID& peer);

    std::size_t droppedFrames() const {
        return droppedFrames_;
    }

  private:
    struct MessageKey {
        PeerID peer;
        Channel channel = 0;

        friend auto operator<=>(const MessageKey&, const MessageKey&) = default;
    };

    struct Reassembly {
        std::string bytes;
    };

    static constexpr uint8_t kFirst = 0x01;
    static constexpr uint8_t kLast = 0x02;
    static constexpr uint8_t kKnownFlags = kFirst | kLast;

    void drop(const MessageKey& key);

    SendFrame sendFrame_;
    std::unordered_map<Channel, MessageHandler> handlers_;
    std::map<MessageKey, Reassembly> reassembly_;
    std::size_t bufferedBytes_ = 0;
    std::size_t droppedFrames_ = 0;
};
