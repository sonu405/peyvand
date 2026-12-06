#include "ChannelMux.hpp"

#include <algorithm>
#include <stdexcept>
#include <utility>

ChannelMux::ChannelMux(SendFrame sendFrame) : sendFrame_(std::move(sendFrame)) {
    if (!sendFrame_) { throw std::invalid_argument("ChannelMux requires a frame sender"); }
}

void ChannelMux::onChannel(Channel channel, MessageHandler handler) {
    if (channel == 0) { throw std::invalid_argument("channel zero is reserved"); }
    if (!handler) { throw std::invalid_argument("channel handler cannot be empty"); }
    handlers_.insert_or_assign(channel, std::move(handler));
}

bool ChannelMux::send(const PeerID& to, Channel channel, std::string_view message) {
    if (channel == 0 || !handlers_.contains(channel) || !sendFrame_ ||
        message.size() > kMaxMessageBytes) {
        return false;
    }

    std::size_t offset = 0;
    do {
        const std::size_t remaining = message.size() - offset;
        const std::size_t fragmentSize = std::min(kFragmentPayloadBytes, remaining);
        const bool first = offset == 0;
        const bool last = fragmentSize == remaining;

        uint8_t flags = 0;
        if (first) flags |= kFirst;
        if (last) flags |= kLast;

        std::string frame;
        frame.reserve(kFrameHeaderBytes + fragmentSize);
        frame.push_back(static_cast<char>(channel));
        frame.push_back(static_cast<char>(flags));
        if (fragmentSize > 0) { frame.append(message.data() + offset, fragmentSize); }
        sendFrame_(to, frame);

        offset += fragmentSize;
    } while (offset < message.size());

    return true;
}

void ChannelMux::onFrame(const PeerID& from, std::string_view frame) {
    if (frame.size() < kFrameHeaderBytes) {
        ++droppedFrames_;
        return;
    }

    const Channel channel = static_cast<uint8_t>(frame[0]);
    const uint8_t flags = static_cast<uint8_t>(frame[1]);
    const bool first = (flags & kFirst) != 0;
    const bool last = (flags & kLast) != 0;
    const MessageKey key{from, channel};

    if (frame.size() > kFrameHeaderBytes + kFragmentPayloadBytes) {
        drop(key);
        return;
    }

    const auto handlerIt = handlers_.find(channel);
    if (channel == 0 || handlerIt == handlers_.end() || (flags & ~kKnownFlags) != 0) {
        drop(key);
        return;
    }

    auto messageIt = reassembly_.find(key);
    if (first) {
        if (messageIt != reassembly_.end()) { drop(key); }

        const std::string_view fragment = frame.substr(kFrameHeaderBytes);
        if (fragment.size() > kMaxMessageBytes ||
            fragment.size() > kMaxBufferedBytes - bufferedBytes_) {
            ++droppedFrames_;
            return;
        }
        if (last) {
            MessageHandler handler = handlerIt->second;
            handler(from, std::string(fragment));
            return;
        }
        if (reassembly_.size() >= kMaxConcurrentMessages) {
            ++droppedFrames_;
            return;
        }

        reassembly_.emplace(key, Reassembly{std::string(fragment)});
        bufferedBytes_ += fragment.size();
        return;
    }

    if (messageIt == reassembly_.end()) {
        ++droppedFrames_;
        return;
    }

    const std::string_view fragment = frame.substr(kFrameHeaderBytes);
    if (fragment.size() > kMaxMessageBytes - messageIt->second.bytes.size() ||
        fragment.size() > kMaxBufferedBytes - bufferedBytes_) {
        drop(key);
        return;
    }

    messageIt->second.bytes.append(fragment);
    bufferedBytes_ += fragment.size();
    if (last) {
        std::string message = std::move(messageIt->second.bytes);
        bufferedBytes_ -= message.size();
        reassembly_.erase(messageIt);
        MessageHandler handler = handlerIt->second;
        handler(from, std::move(message));
    }
}

void ChannelMux::forget(const PeerID& peer) {
    auto it = reassembly_.begin();
    while (it != reassembly_.end()) {
        if (it->first.peer == peer) {
            bufferedBytes_ -= it->second.bytes.size();
            it = reassembly_.erase(it);
        } else {
            ++it;
        }
    }
}

void ChannelMux::drop(const MessageKey& key) {
    const auto it = reassembly_.find(key);
    if (it != reassembly_.end()) {
        bufferedBytes_ -= it->second.bytes.size();
        reassembly_.erase(it);
    }
    ++droppedFrames_;
}
