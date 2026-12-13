#include "PeerNetwork.hpp"

#include <ChannelMux.hpp>
#include <Peer.hpp>
#include <string>

PeerNetwork::PeerNetwork(Peer& peer) : peer_(peer), self_(peer.peerId()) {}

std::vector<PeerID> PeerNetwork::alivePeers() const {
    std::vector<PeerID> alive{self_};
    alive.reserve(peer_.peerBook.established().size() + 1);
    for (const auto& [id, _] : peer_.peerBook.established()) {
        alive.push_back(id);
    }
    return alive;
}

bool PeerNetwork::send(const PeerID& to, std::vector<uint8_t> message) {
    std::string bytes;
    if (!message.empty()) {
        bytes.assign(reinterpret_cast<const char*>(message.data()), message.size());
    }
    return peer_.sendChannel(to, ChannelMux::kStorage, bytes);
}

Signal<PeerID>& PeerNetwork::peerUp() {
    return peer_.peerUpSignal();
}

Signal<PeerID>& PeerNetwork::peerDown() {
    return peer_.peerDownSignal();
}
