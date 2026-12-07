#pragma once
#include<cstdint>
#include<vector>
#include<atomic>
#include<chrono>
#include<cassert>
#include<thread>
#include<algorithm>
#include"fileManifest.hpp"
#include"test.hpp"
#include"ChunkSource.hpp"

//here we define the states of peer we mentioned in ChunkSOurce.h
struct PeerState {
    std::atomic<bool> dead{false}; 
    std::atomic<bool> corrupt{false}; 
    std::atomic<int> delay_ms{5}; //slow
};

class FakeNetwork : public IChunkSource {
private:
    const FileManifest& manifest;
    const std::vector<std::vector<int>>& chunk_holders;
    std::vector<PeerState> peers;
public:
    FakeNetwork(const FileManifest &m, const std::vector<std::vector<int>>& chunk_holders, int n_peers)
        : manifest(m), chunk_holders(chunk_holders), peers(n_peers) {}
        PeerState& peer(int id) { return peers[id]; }
        
        //fetch function is the main function that will be called by the downloader to get the chunk from the peer.
        FetchResult fetch(int peer, uint32_t chunk,std::chrono::milliseconds timeout) override {
            
            assert(peer >= 0 && (size_t)peer < peers.size());
            assert(chunk < chunk_holders.size());

            //dead or alive
            if(peers[peer].dead) {
                //wait full timeout.
                std::this_thread::sleep_for(timeout);
                return {FetchStatus::Timeout, {}};
            }
            // if chunk exists
            if(std::find(chunk_holders[chunk].begin(), chunk_holders[chunk].end(), peer) == chunk_holders[chunk].end()) {
                return {FetchStatus::NotFound, {}};
            }
            // if chunk is slow
            if(peers[peer].delay_ms > timeout.count()) {
                std::this_thread::sleep_for(timeout);
                return {FetchStatus::Timeout, {}};
            }
            else {
                std::this_thread::sleep_for(std::chrono::milliseconds(peers[peer].delay_ms));
            }
            //if chunk is corrupt
            // flipped bits of curropt chunk so checksum detects it.
            if(peers[peer].corrupt) {
                auto data = make_chunk_data(chunk, manifest.chunklength(chunk));
                data[0] ^= 0xFF; //corrupt first byte
                return {FetchStatus::Ok, data};
            }
            else {
                auto data = make_chunk_data(chunk, manifest.chunklength(chunk));
                return {FetchStatus::Ok, data};
            }
    }
};

