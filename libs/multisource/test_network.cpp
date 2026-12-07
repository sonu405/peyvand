#include <cassert>
#include <chrono>
#include <iostream>
#include <vector>
#include "fakeNetwork.hpp"

using namespace std;
using namespace std::chrono;

// Chunk i is held by peers i%4 and (i+1)%4.
vector<vector<int>> make_holders(uint32_t num_chunks) {
    vector<vector<int>> holders;
    for (uint32_t i = 0; i < num_chunks; ++i) {
        holders.push_back({ (int)(i % 4), (int)((i + 1) % 4) });
    }
    return holders;
}

// Chunk 0 is held by peers 0 and 1. Peers 2 and 3 do not hold it.

void test_alive_peer_ok() {
    auto m = make_manifest(2000000, 65536);
    auto holders = make_holders(m.num_chunk);
    FakeNetwork net(m, holders, 4);

    auto r = net.fetch(0, 0, milliseconds(100));
    assert(r.status == FetchStatus::Ok);
    assert(r.data.size() == m.chunklength(0));
    assert(hash_bytes(r.data) == m.chunkhashes[0]);   // data matches the manifest
    cout << "alive peer: passed\n";
}

void test_not_found() {
    auto m = make_manifest(2000000, 65536);
    auto holders = make_holders(m.num_chunk);
    FakeNetwork net(m, holders, 4);

    auto r = net.fetch(2, 0, milliseconds(100));      // peer 2 doesn't hold chunk 0
    assert(r.status == FetchStatus::NotFound);
    assert(r.data.empty());
    cout << "not found: passed\n";
}

void test_dead_peer_times_out() {
    auto m = make_manifest(2000000, 65536);
    auto holders = make_holders(m.num_chunk);
    FakeNetwork net(m, holders, 4);
    net.peer(0).dead = true;

    auto start = steady_clock::now();
    auto r = net.fetch(0, 0, milliseconds(100));
    auto elapsed = duration_cast<milliseconds>(steady_clock::now() - start);

    assert(r.status == FetchStatus::Timeout);
    assert(elapsed >= milliseconds(100));             // waited the full timeout
    assert(elapsed < milliseconds(300));              // but not forever
    cout << "dead peer: passed (waited " << elapsed.count() << " ms)\n";
}

void test_dead_beats_not_found() {
    auto m = make_manifest(2000000, 65536);
    auto holders = make_holders(m.num_chunk);
    FakeNetwork net(m, holders, 4);
    net.peer(2).dead = true;                          // peer 2 also lacks chunk 0

    auto r = net.fetch(2, 0, milliseconds(20));
    assert(r.status == FetchStatus::Timeout);         // a dead peer can't answer NotFound
    cout << "dead beats not-found: passed\n";
}

void test_slow_peer_times_out() {
    auto m = make_manifest(2000000, 65536);
    auto holders = make_holders(m.num_chunk);
    FakeNetwork net(m, holders, 4);
    net.peer(1).delay_ms = 50;

    auto r = net.fetch(1, 0, milliseconds(10));       // delay 50 ms > timeout 10 ms
    assert(r.status == FetchStatus::Timeout);
    cout << "slow peer: passed\n";
}

void test_corrupt_peer_detected_by_hash() {
    auto m = make_manifest(2000000, 65536);
    auto holders = make_holders(m.num_chunk);
    FakeNetwork net(m, holders, 4);
    net.peer(1).corrupt = true;

    auto r = net.fetch(1, 0, milliseconds(100));
    assert(r.status == FetchStatus::Ok);              // the peer thinks it succeeded
    assert(hash_bytes(r.data) != m.chunkhashes[0]);   // only the hash catches it
    cout << "corrupt peer: passed\n";
}

int main() {
    test_alive_peer_ok();
    test_not_found();
    test_dead_peer_times_out(); // timeout will take delay_ms + 100ms (time to check for dead peer) = 104ms
    test_dead_beats_not_found();
    test_slow_peer_times_out();
    test_corrupt_peer_detected_by_hash();
    cout << "all fake network tests passed\n";
    return 0;
}
