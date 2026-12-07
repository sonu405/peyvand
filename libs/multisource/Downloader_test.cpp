#include <cassert>
#include <chrono>
#include <iostream>
#include "Downloader.hpp"
#include "fakeNetwork.hpp"
#include "test.hpp"
#include "test_downloader.hpp"

// Runs one complete download on a fresh network and downloader.
// slow_ms is the delay of peer 1 (5 = normal).
void run_scenario(const char* label, int slow_ms) {
    auto m = make_manifest(2000000, 65536);
    auto holders = make_holders(m.num_chunk);   // must outlive the downloader
    FakeNetwork net(m, holders, 4);
    net.peer(1).delay_ms = slow_ms;
    Downloader d(m, holders, net, 4);

    auto start = std::chrono::steady_clock::now();
    bool ok = d.run();
    auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                  std::chrono::steady_clock::now() - start).count();
    assert(ok);

    std::cout << "--- " << label << " ---\n";
    uint32_t total = 0;
    for (int p = 0; p < 4; ++p) {
        std::cout << "peer " << p << " served " << d.served_by(p) << " chunks\n";
        total += d.served_by(p);
    }
    std::cout << "total chunks: " << total << " of " << m.num_chunk << "\n";
    std::cout << "time: " << ms << " ms\n";

    assert(total == m.num_chunk);
    for (uint32_t i = 0; i < m.num_chunk; ++i) {
        assert(hash_bytes(d.chunk(i)) == m.chunkhashes[i]);
    }
    std::cout << label << ": passed\n\n";
}
// checking hashing and curroption. 
// if the corrutpion flag is 1 then in FakeNetwork the first byte of the chunk is flipped so that the checksum detects it. 
void runCorruptScenario() {
    auto m = make_manifest(2000000, 65536);
    auto holders = make_holders(m.num_chunk);
    FakeNetwork net(m, holders, 4);
    net.peer(1).corrupt = true;
    Downloader d(m, holders, net, 4);

    bool ok = d.run();

    uint32_t good = 0, bad = 0;
    for (int p = 0; p < 4; ++p) {
        std::cout << "peer " << p << ": good " << d.served_by(p) << ", rejected "<< d.rejected_by(p) << "\n";
        good += d.served_by(p);
        bad += d.rejected_by(p);
    }
    std::cout << "good " << good << ", rejected " << bad << ", run() = " << ok << "\n";

    assert(d.rejected_by(0) == 0 && d.rejected_by(2) == 0 && d.rejected_by(3) == 0);
    assert(ok == (bad == 0));            // success only if nothing was rejected
    assert(good + bad <= m.num_chunk);   // no chunk was handled twice

    // Whatever was stored must be correct, whatever was rejected must not be stored.
    for (uint32_t i = 0; i < m.num_chunk; ++i) {
        if (!d.chunk(i).empty()) {
            assert(hash_bytes(d.chunk(i)) == m.chunkhashes[i]);
        }
    }
    std::cout << "corrupt peer scenario: passed\n";
}
int main() {
    run_scenario("all peers normal", 5);
    run_scenario("peer 1 slow (50 ms)", 50);
    runCorruptScenario();
    return 0;
}