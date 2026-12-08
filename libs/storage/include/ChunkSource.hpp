// there are 4 failure conditions over the UDP network.
// we need to add relaiblity.
// peer is dead. TIMEOUT
// peer is slow  TIMEOUT
// peer doesnt have that chunk  NOT FOUND
// curropt data OK

#pragma once
#include<chrono> //to calc time between two evets. prevents accidental type mismatch (by period() which tells it tick interval in seconds)
#include<cstdint>
#include<vector>
//using namespace std;  not a good pracitce as it can cause name collisions. why? 
// because we are bringing all std names into our code can cause a collision with our own names.

enum class FetchStatus {Ok , Timeout, NotFound};

struct FetchResult {
    FetchStatus status;
    std::vector<uint8_t> data; // empty if not Ok
};

// Fake UDP
class IChunkSource {
public:
// = 0 means pure virtual function, must be implemented by derived classes
    virtual ~IChunkSource() = default;
    virtual FetchResult fetch(int peer, uint32_t chunk, std::chrono::milliseconds timeout) = 0;
};


