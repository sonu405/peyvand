#pragma once
#include "ChunkSource.hpp"
#include "Work_Queue.hpp"
#include <chrono>
#include <cstdint>
#include <functional>
#include <thread>
#include <utility> //used move()
#include <vector>

using VerifyFn = std::function<bool(uint32_t, const std::vector<uint8_t>&)>;
class Downloader {
  private:
    VerifyFn verify; //replaced by manifest
    IChunkSource& source;
    //it holds reference to chunk source because downloader isnt the owner of the network alone.
    int num_peers;
    std::chrono::milliseconds timeout;
    ChunkQueue queue;
    std::vector<std::vector<uint8_t>> chunks; //chunks[i] = bytes of chunk i
    //Member order matters. C++ initializes members in the order they are declared in the class,
    //not the order in the constructor's initializer list.
    //queue_ is declared before chunks_, and the list matches, so there are no surprises. -Wall
    //warns if they don't match.
    std::vector<char> done;
    std::vector<uint32_t> served; //for testing
    std::vector<uint32_t> rejected;
    std::vector<int> misses; //consecutive timeouts per peer (each worker only touches its own slot)

    void worker(int peer) {
        while (auto c = queue.takeWait(peer)) {
            uint32_t idx = *c;
            FetchResult r = source.fetch(peer, idx, timeout);

            if (r.status != FetchStatus::Ok) {
                if (r.status == FetchStatus::Timeout && ++misses[peer] >= 2)
                    queue.markPeerDead(peer); //crashed peer: stop paying a full timeout per chunk
                queue.fail(idx, peer); //put it back for another replica, or count it as lost if no
                                       //holder is left now.
                //contniue to check curropt chunk.
                continue;
            }
            misses[peer] = 0;
            //now hashing check is also done to check for curroption. no hardcoding curroption now.
            if (!verify(idx, r.data)) { //was: hashChunk(r.data) != manifest.chunkhashes[idx]
                ++rejected[peer];
                queue.markPeerDead(peer); //dont trust peer anymore
                queue.fail(idx, peer);
                continue;
            }
            ++served[peer];
            chunks[idx] = std::move(r.data);
            done[idx] = 1;
            queue.markDone(idx);
            //if fethc returns timeout or notfound the chunk already left.
        }
    }

  public:
    uint32_t lost_chunks() const {
        return queue.lostCount();
    }
    static constexpr auto kDefaultTimeout = std::chrono::milliseconds(200);

    Downloader(uint32_t numChunks, const std::vector<std::vector<int>>& holders, IChunkSource& src,
               int n_peers, VerifyFn verify, std::chrono::milliseconds timeout = kDefaultTimeout) :
        verify(std::move(verify)),
        source(src),
        num_peers(n_peers),
        timeout(timeout),
        queue(numChunks, holders),
        chunks(numChunks),
        done(numChunks, 0),
        served(n_peers, 0),
        rejected(n_peers, 0),
        misses(n_peers, 0) {} //all flags start at 0
    //why do we not need thread for chunks here? because take() gives each chunk to each worker so
    //nocollision will never happen.

    bool run() {

        std::vector<std::thread> threads;
        for (int peer = 0; peer < num_peers; ++peer) {
            threads.emplace_back(&Downloader::worker, this, peer);
        }
        for (auto& t : threads) {
            t.join();
        }
        for (char d : done) {
            if (!d) return false;
        }
        return true;
    }
    //called when peerBook reports the peer gone; ChunkQueue is mutex-protected so any thread may
    //call it
    void peerLeft(int peer) {
        if (peer >= 0) queue.markPeerDead(peer);
    }

    const std::vector<uint8_t>& chunk(uint32_t i) const {
        return chunks[i];
    }
    uint32_t served_by(int peer) const {
        return served[peer];
    }
    uint32_t rejected_by(int peer) const {
        return rejected[peer];
    }
};
/* in the Fake Network we introduced corruption int peer1 to csee if checksum works
Now that peer 1 data is corrupt we have to rely on someone else that has same chunks as peer 1 since
each chunk is held by at least 2 peers so those chunks must be on some other peer too. now we need
to tackle this problem: to make worker put failed chunk back so another peer gives it to it BUT WHAT
IF THE OTHER PEER ALSO FAILS? THEN HOW DO WE TELL THE run() TO STOP AND THROW ERROR INSTEAD OF
REQUESTING AGAIN AND AGAIN? SO we must not keep requesting it after failure we need to add failure
limit. after how many tries should it stop. Answer: the num peers that hold the chunk. gievn each
request should cater a new peer. */