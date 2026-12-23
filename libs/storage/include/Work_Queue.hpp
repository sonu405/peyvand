#pragma once

#include <algorithm>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <mutex>
#include <optional>
#include <set>
#include <vector>

class ChunkQueue {
  private:
    mutable std::mutex mutex_; //mutable so the const lostCount() can lock it
    std::condition_variable cv_;
    std::deque<uint32_t> queue_;
    const std::vector<std::vector<int>>& holders_;
    std::vector<std::vector<int>>
        failedBy_; //which peer failed the chunk. to know if all holders failed it.
    //if yes then lost_++
    std::set<int> deadPeers_; //how many peers are dead (may not be dead but sending corrupt dataa
                              //so cant trust).
    uint32_t inFlight_ = 0;   //chunks taken but not yet done or failed
    uint32_t lost_ = 0;       //chunks that every holder has failed
    //Both are called with the lock already held.
    bool canServe(uint32_t chunk, int peer) const {
        const auto& h = holders_[chunk];
        const auto& f = failedBy_[chunk];
        return std::find(h.begin(), h.end(), peer) != h.end() &&
               std::find(f.begin(), f.end(), peer) == f.end() && deadPeers_.count(peer) == 0;
    }

    bool isLost(uint32_t chunk) const {
        const auto& f = failedBy_[chunk];
        for (int h : holders_[chunk]) {
            bool failed = std::find(f.begin(), f.end(), h) != f.end();
            if (!failed && deadPeers_.count(h) == 0) return false; //someone can still serve it
        }
        return true;
    }

  public:
    ChunkQueue(uint32_t num_chunks, const std::vector<std::vector<int>>& holders) :
        holders_(holders), failedBy_(num_chunks) {
        for (uint32_t i = 0; i < num_chunks; ++i) {
            queue_.push_back(i);
        }
    }

    //return chunk i that peer holds
    //this has a edge case where if one thread takes the chubnk out and another
    //peer thread searches for that chunk it will return nullopt.
    //which will cause it to exit before file is even downlaoded.
    std::optional<uint32_t> take(int peer) {
        std::lock_guard<std::mutex> lock(mutex_);
        for (auto it = queue_.begin(); it != queue_.end(); ++it) {
            const auto& h = holders_[*it];
            if (std::find(h.begin(), h.end(), peer) != h.end()) {
                uint32_t chunk = *it;
                queue_.erase(it);
                ++inFlight_;
                return chunk;
            }
        }
        return std::nullopt;
    }

    void put_back(uint32_t chunk) {
        std::lock_guard<std::mutex> lock(mutex_);
        if (inFlight_ > 0) --inFlight_;
        queue_.push_back(chunk);
        cv_.notify_all();
    }

    //Gives the peer a pending chunk it holds, hasn't failed, and isn't dead for.
    //if there's none but some chunk is in flight, it waits, because that chunk might come back.
    //It returns nullopt only when there's nothing for this peer and nothing in flight
    std::optional<uint32_t> takeWait(int peer) {
        std::unique_lock<std::mutex> lock(
            mutex_); //not using lockgaurd bczneed to unlock and relock
        for (;;) {
            if (deadPeers_.count(peer) > 0) return std::nullopt;

            for (auto it = queue_.begin(); it != queue_.end(); ++it) {
                if (canServe(*it, peer)) {
                    uint32_t chunk = *it;
                    queue_.erase(it);
                    ++inFlight_;
                    return chunk;
                }
            }
            if (inFlight_ == 0) return std::nullopt; //nothing for me, and nothing can come back

            cv_.wait(lock); //sleep until fail / markDone / markPeerDead / put_back wakes us
        }
    }

    //The peer failed the chunk. Remember it, then put the chunk back for another replica,
    //or count it as lost if no holder is left
    void fail(uint32_t chunk, int peer) {
        std::lock_guard<std::mutex> lock(mutex_);
        failedBy_[chunk].push_back(peer);
        --inFlight_;
        if (isLost(chunk)) {
            ++lost_;
        } else {
            queue_.push_back(chunk);
        }
        cv_.notify_all();
    }

    //The chunk arrived and verified. Frees the in-flight slot and wakes waiters, since someone may
    //now be able to exit
    void markDone(uint32_t) {
        std::lock_guard<std::mutex> lock(mutex_);
        --inFlight_;
        cv_.notify_all();
        //notifying is important bcz its the only way another thread knows to stop waiting
        //if we comment notify then at test #5 it will stop bcz thread wouldnt get notification
        //tstop
    }

    //Stop using this peer
    void markPeerDead(int peer) {
        std::lock_guard<std::mutex> lock(mutex_);
        deadPeers_.insert(peer);
        for (auto it = queue_.begin(); it != queue_.end();) {
            if (isLost(*it)) { //every holder is now failed or dead
                ++lost_;
                it = queue_.erase(it);
            } else {
                ++it;
            }
        }
        cv_.notify_all();
    }
    //How many chunks no peer could provide
    uint32_t lostCount() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return lost_;
    }
};

//Chunk 1-10

//1. Find manifest
//2. manifesta map {ip: chunk, ip: chunk2}
//3. connect to every chunk ip
//4. CHUNKREQUEST Har peer ko ek hi waqt hai
//5. CHUNKRESPONSE: hash ka sath
//7. vector<>
//8. downloaded file

//ip port chucnk1 hash FILEIDENTITY
//A 5000 2 fjsadkfjslaf IPTNTNT