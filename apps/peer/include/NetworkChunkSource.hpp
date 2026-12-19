#pragma once
#include "ChunkSource.hpp"
#include "Peer.hpp"
#include "StorageNode.hpp"
#include "peyvand/storage.pb.h"

#include <algorithm>
#include <asio/post.hpp>
#include <future>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

//Adapts the UDP peer to IChunkSource. fetch() is called from Downloader worker threads and
//blocks on a future; the io thread fulfils it when the ChunkData reply arrives.
class NetworkChunkSource : public IChunkSource {
  public:
    using Promise = std::promise<FetchResult>;

    //Construct and detach() on the io thread only.
    NetworkChunkSource(asio::io_context& ctx, Peer& peer, StorageNode& node,
                       peyvand::storage::Hash fileId, std::vector<PeerID> peers, int selfIdx,
                       std::map<uint32_t, std::vector<uint8_t>> local) :
        ctx_(ctx),
        peer_(peer),
        node_(node),
        fileId_(fileId),
        peers_(std::move(peers)),
        selfIdx_(selfIdx),
        local_(std::move(local)) {
        node_.chunkInterceptor = [this](const PeerID& from, const std::string& bytes) {
            return deliver(from, bytes);
        };
    }
    void detach() {
        node_.chunkInterceptor = nullptr;
    }

    FetchResult fetch(int peer, uint32_t chunk, std::chrono::milliseconds timeout) override {
        if (peer == selfIdx_) { //chunks this peer holds were preloaded on the io thread
            auto it = local_.find(chunk);
            if (it == local_.end()) return {FetchStatus::NotFound, {}};
            return {FetchStatus::Ok, it->second};
        }
        auto prom = std::make_shared<Promise>();
        auto fut = prom->get_future();
        {
            std::lock_guard<std::mutex> l(m_);
            pending_[{peer, chunk}] = prom;
        }
        asio::post(ctx_, [this, peer, chunk] { sendRequest(peer, chunk); });

        if (fut.wait_for(timeout) == std::future_status::ready) return fut.get();
        {
            std::lock_guard<std::mutex> l(m_);
            if (pending_.erase({peer, chunk}) == 0) return fut.get(); //delivered just now
        }
        return {FetchStatus::Timeout, {}};
    }

    //io thread: a peer left, so end its waits now instead of paying the full timeout
    void peerLeft(const PeerID& id) {
        int peer = indexOf(id);
        std::vector<std::shared_ptr<Promise>> ps;
        {
            std::lock_guard<std::mutex> l(m_);
            for (auto it = pending_.begin(); it != pending_.end();) {
                if (it->first.first == peer) {
                    ps.push_back(it->second);
                    it = pending_.erase(it);
                } else {
                    ++it;
                }
            }
        }
        for (auto& p : ps)
            p->set_value({FetchStatus::Timeout, {}});
    }

    int indexOf(const PeerID& id) const {
        auto it = std::find(peers_.begin(), peers_.end(), id);
        return it == peers_.end() ? -1 : static_cast<int>(it - peers_.begin());
    }

  private:
    void sendRequest(int peer, uint32_t chunk) { //io thread
        peyvand::storage::pb::StorageMessage m;
        m.set_version(peyvand::storage::kProtocolVersion);
        auto* r = m.mutable_chunk_request();
        r->set_file_id(std::string(reinterpret_cast<const char*>(fileId_.data()), fileId_.size()));
        r->set_chunk_index(chunk);
        peer_.sendChannel(peers_[peer], ChannelMux::kStorage, m.SerializeAsString());
    }

    //io thread: true = this reply was ours and has been consumed
    bool deliver(const PeerID& from, const std::string& bytes) {
        peyvand::storage::pb::StorageMessage m;
        if (!m.ParseFromString(bytes) || !m.has_chunk_data()) return false;
        const auto& c = m.chunk_data();
        if (c.file_id().size() != fileId_.size() ||
            !std::equal(c.file_id().begin(), c.file_id().end(), fileId_.begin(),
                        [](char a, uint8_t b) { return static_cast<uint8_t>(a) == b; }))
            return false;
        int peer = indexOf(from);
        std::shared_ptr<Promise> p;
        {
            std::lock_guard<std::mutex> l(m_);
            auto it = pending_.find({peer, c.chunk_index()});
            if (peer < 0 || it == pending_.end()) return false; //unsolicited
            p = it->second;
            pending_.erase(it);
        }
        if (c.status() == peyvand::storage::pb::STATUS_OK)
            p->set_value({FetchStatus::Ok, std::vector<uint8_t>(c.data().begin(), c.data().end())});
        else
            p->set_value({FetchStatus::NotFound, {}});
        return true;
    }

    asio::io_context& ctx_;
    Peer& peer_;
    StorageNode& node_;
    peyvand::storage::Hash fileId_;
    std::vector<PeerID> peers_;
    int selfIdx_;
    std::map<uint32_t, std::vector<uint8_t>> local_;
    std::mutex m_;
    std::map<std::pair<int, uint32_t>, std::shared_ptr<Promise>> pending_;
};