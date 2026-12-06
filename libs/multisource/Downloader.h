#pragma once
#include<chrono>
#include<cstdint>
#include<thread>
#include<vector>
#include<utility> //used move()
#include"ChunkSource.h"
#include"fileManifest.h"
#include"Work_Queue.h"

class Downloader {
private:
    const FileManifest& manifest;
    IChunkSource& source;
    // it holds reference to chunk source because downloader isnt the owner of the network alone.
    int num_peers;
    ChunkQueue queue;
    std::vector<std::vector<uint8_t>> chunks;   // chunks[i] = bytes of chunk i
    //Member order matters. C++ initializes members in the order they are declared in the class,
    //not the order in the constructor's initializer list. 
    //queue_ is declared before chunks_, and the list matches, so there are no surprises. -Wall warns if they don't match.
    std::vector<char> done; 
    std::vector<uint32_t> served;  // for testing
    
    void worker(int peer) {
        const std::chrono::milliseconds kTimeout(200);

        while (auto c = queue.take(peer)) {
            uint32_t idx = *c;
            FetchResult r = source.fetch(peer, idx, kTimeout);

            if (r.status == FetchStatus::Ok) {
                ++served[peer]; //for testing   
                chunks[idx] = std::move(r.data); //gives data to chunk wihtout copying 64KB. 
                done[idx] = 1;
            }
            // if fethc returns timeout or notfound the chunk already left.
        }
    }
public:
    uint32_t served_by(int peer) const { return served[peer]; }
    Downloader(const FileManifest& m,
           const std::vector<std::vector<int>>& holders,
           IChunkSource& src, int n_peers)
    : manifest(m),source(src),num_peers(n_peers),queue(m.num_chunk, holders),chunks(m.num_chunk),done(m.num_chunk, 0),served(n_peers, 0) {}           // all flags start at 0
    //why do we not need thread for chunks here? because take() gives each chunk to each worker so nocollision will
    //never happen.
    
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
    const std::vector<uint8_t>& chunk(uint32_t i) const { return chunks[i]; }


};
