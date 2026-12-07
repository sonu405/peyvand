#include <cassert>
#include <chrono>
#include <future>
#include <iostream>
#include <thread>
#include "Downloader.hpp"
#include "fakeNetwork.hpp"
#include "test.hpp"
#include "test_downloader.hpp"   // make_holders

using namespace std;
using namespace std::chrono;

// Runs d.run() on another thread. If it takes more than 10 s the test fails
// instead of freezing the terminal.
static bool runLimited(Downloader& d) {
    auto fut = async(launch::async, [&] { return d.run(); });
    assert(fut.wait_for(seconds(10)) == future_status::ready && "run() hung");
    return fut.get();
}

// Every stored chunk must match its manifest hash. Returns how many are stored.
static uint32_t verifyStored(const Downloader& d, const FileManifest& m) {
    uint32_t stored = 0;
    for (uint32_t i = 0; i < m.num_chunk; ++i) {
        if (d.chunk(i).empty()) continue;           // never stored
        assert(hash_bytes(d.chunk(i)) == m.chunkhashes[i]);
        ++stored;
    }
    return stored;
}

static void report(const char* label, const Downloader& d, bool ok) {
    cout << "--- " << label << " ---\n";
    for (int p = 0; p < 4; ++p)
        cout << "peer " << p << ": good " << d.served_by(p) << ", rejected " << d.rejected_by(p) << "\n";
    cout << "run() = " << ok << ", lost chunks = " << d.lost_chunks() << "\n";
}

// 1. Regression: nothing goes wrong.
static void testHealthy() {
    auto m = make_manifest(2000000, 65536);
    auto holders = make_holders(m.num_chunk);
    FakeNetwork net(m, holders, 4);
    Downloader d(m, holders, net, 4);

    bool ok = runLimited(d);
    report("healthy", d, ok);

    assert(ok);
    assert(d.lost_chunks() == 0);
    assert(verifyStored(d, m) == m.num_chunk);
    cout << "healthy: passed\n\n";
}

// 2. Peer 1 sends corrupt data. Its chunks must come from the other replica.
static void testCorruptPeer() {
    auto m = make_manifest(2000000, 65536);
    auto holders = make_holders(m.num_chunk);
    FakeNetwork net(m, holders, 4);
    //corrupting peer1
    net.peer(1).corrupt = true;
    Downloader d(m, holders, net, 4);

    bool ok = runLimited(d);
    report("peer 1 corrupt", d, ok);

    assert(ok); // this failed in Step 5
    assert(d.lost_chunks() == 0);
    assert(d.served_by(1) == 0); // nothing from peer 1 was accepted
    assert(d.rejected_by(1) <= 1); // marked dead after its first bad chunk
    assert(verifyStored(d, m) == m.num_chunk);
    cout << "corrupt peer: passed\n\n";
}

// 3. Peer 1 crashes while the download is running. This is the assignment's
//    "source leaves during a download" requirement.
static void testPeerDiesMidDownload() {
    auto m = make_manifest(2000000, 65536);
    auto holders = make_holders(m.num_chunk);
    FakeNetwork net(m, holders, 4);
    Downloader d(m, holders, net, 4, milliseconds(50));   // short timeout keeps the test quick

    auto fut = async(launch::async, [&] { return d.run(); });
    this_thread::sleep_for(milliseconds(30));             // let the download get going
    net.peer(1).dead = true;                              // peer 1 stops answering

    assert(fut.wait_for(seconds(10)) == future_status::ready && "run() hung");
    bool ok = fut.get();
    report("peer 1 dies mid-download", d, ok);

    assert(ok);
    assert(d.lost_chunks() == 0);
    assert(verifyStored(d, m) == m.num_chunk);
    cout << "peer dies mid-download: passed\n\n";
}

// 4. Peers 0 and 1 are both corrupt. The 8 chunks held only by those two
//    (i % 4 == 0) cannot be fetched, so the download must fail cleanly.
static void testBothReplicasBad() {
    auto m = make_manifest(2000000, 65536);
    auto holders = make_holders(m.num_chunk);
    FakeNetwork net(m, holders, 4);
    net.peer(0).corrupt = true;
    net.peer(1).corrupt = true;
    Downloader d(m, holders, net, 4);

    bool ok = runLimited(d);
    report("peers 0 and 1 corrupt", d, ok);

    assert(!ok);
    assert(d.lost_chunks() == 8);                         // chunks 0,4,8,...,28
    assert(d.rejected_by(0) == 1 && d.rejected_by(1) == 1);
    assert(verifyStored(d, m) == m.num_chunk - 8);        // the other 23 arrived and are correct
    cout << "both replicas bad: passed\n\n";
}

// 5. The downloader's location table is out of date: it believes peer 1 holds
//    chunks it does not, so peer 1 answers NotFound. Other replicas must serve them.
static void testStaleLocationTable() {
    auto m = make_manifest(2000000, 65536);
    auto holders = make_holders(m.num_chunk);             // what the downloader believes
    auto actual = holders;                                // what the network really has
    for (auto& h : actual)
        for (int& p : h)
            if (p == 1) p = 0;                            // peer 1 holds nothing; peer 0 takes over
    FakeNetwork net(m, actual, 4);
    Downloader d(m, holders, net, 4);

    bool ok = runLimited(d);
    report("stale location table (peer 1 answers NotFound)", d, ok);

    assert(ok);
    assert(d.lost_chunks() == 0);
    assert(d.served_by(1) == 0);
    assert(verifyStored(d, m) == m.num_chunk);
    cout << "stale location table: passed\n\n";
}

int main() {
    testHealthy();
    testCorruptPeer();
    testPeerDiesMidDownload();
    testBothReplicasBad();
    testStaleLocationTable();
    cout << "all fault tolerance tests passed\n";
    return 0;
}