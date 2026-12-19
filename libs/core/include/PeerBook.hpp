#pragma once
#include "PeerID.hpp"
#include <asio.hpp>
#include <asio/detail/chrono.hpp>
#include <chrono>
#include <optional>
#include <vector>

namespace PeerBook {

using asio::chrono::duration;
using Endpoint = asio::ip::udp::endpoint;
using std::vector;
using Clock = std::chrono::steady_clock;
using TimePoint = Clock::time_point;
using Duration = Clock::duration;

struct Candidate {
    Endpoint endpoint;
    std::optional<PeerID> peerID;
    enum class State { Idle, SynSent } state = State::Idle;
    std::chrono::steady_clock::time_point nextRetry{};
    int attempts;
    uint32_t session_id;
};

struct Known {
    Endpoint endpoint;
    TimePoint last_success;
    int fail_count;
};

struct Established {
    Endpoint endpoint;
    TimePoint last_seen;
    uint32_t session_id;
};

struct Probe {
    Endpoint endpoint;
    uint32_t session_id;
};

class Book {
  public:
    bool addCandidate(const Endpoint& ep, std::optional<PeerID> id = std::nullopt);
    bool isEstablished(const PeerID& id) const;
    bool isEstablished(const Endpoint& ep) const;

    // Returns the session if present, so the dispatcher can also check the endpoint.
    const Established* session(const PeerID& id) const;

    void updateToEstablished(const PeerID& id, const Endpoint& ep, TimePoint now,
                             uint32_t session_id);

    void updateToKnown(const PeerID& id, const Endpoint& ep, TimePoint now);
    std::vector<Probe> dueCandidates(TimePoint now, Duration retry, int maxAttempts);

    bool completeCandidate(const Endpoint& ep, const PeerID& id, uint32_t session_id);
    bool hasSynSentCandidate(const Endpoint& ep) const;
    void removeCandidate(const Endpoint& ep);
    void removeEstablished(const PeerID& id);
    std::vector<PeerID> expireEstablished(Duration timeout);

    void flushKnown(SQLite::Database& db) const;
    size_t loadKnownAsCandidates(SQLite::Database& db, size_t maxRows);
    bool touch(const PeerID& id, const Endpoint& ep, uint32_t session_id);

    // Getters
    std::unordered_map<PeerID, Established>& established();
    // uint32_t session_id();

  private:
    vector<Candidate> candidates_;
    std::unordered_map<PeerID, Known> known_;
    std::unordered_map<PeerID, Established> established_;
};

} // namespace PeerBook
