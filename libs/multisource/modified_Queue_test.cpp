#include <cassert>
#include <chrono>
#include <future>
#include <iostream>
#include <thread>
#include <vector>
#include "Work_Queue.hpp"   

using namespace std;
using namespace std::chrono;

// Chunk i is held by peers i%4 and (i+1)%4.
static vector<vector<int>> makeHolders(uint32_t n) {
    vector<vector<int>> h;
    for (uint32_t i = 0; i < n; ++i) h.push_back({(int)(i % 4), (int)((i + 1) % 4)});
    return h;
}

// Runs fn on another thread and fails the test if it takes more than 3 s.
// Without it, a bug in the waiting logic would freeze the terminal.
template <class F>
static void mustFinish(const char* name, F&& fn) {
    auto fut = async(launch::async, forward<F>(fn));
    assert(fut.wait_for(seconds(3)) == future_status::ready && "test hung");
    fut.get();
    cout << name << ": passed\n";
}

// 1. takeWait hands out a chunk that the peer actually holds.
static void testReturnsHeldChunk() {
    auto holders = makeHolders(4);
    ChunkQueue q(4, holders);
    auto c = q.takeWait(0);
    assert(c.has_value() && *c == 0);            // chunk 0 is held by peers 0 and 1
    q.markDone(*c);
}

// 2. After a peer fails a chunk it never gets it again, but another holder can.
static void testFailedChunkGoesToOtherPeer() {
    auto holders = makeHolders(4); // c0{0,1} c1{1,2} c2{2,3} c3{3,0}
    ChunkQueue q(4, holders);

    auto c = q.takeWait(0);
    assert(c && *c == 0);
    q.fail(0, 0); // peer 0 failed chunk 0; peer 1 can still serve it

    auto d = q.takeWait(0);
    assert(d && *d == 3); // peer 0 is offered chunk 3, not chunk 0
    q.markDone(*d);

    assert(!q.takeWait(0).has_value()); // only the failed chunk 0 is left: peer 0 gets nothing

    bool gotZero = false;
    while (auto e = q.takeWait(1)) { // peer 1 drains its chunks
        if (*e == 0) gotZero = true;
        q.markDone(*e);
    }
    assert(gotZero);// the replica on peer 1 served chunk 0
    assert(q.lostCount() == 0);
}

// 3. When every holder has failed a chunk it is counted as lost, not requeued.
static void testLostChunk() {
    vector<vector<int>> holders = {{0, 1}};
    ChunkQueue q(1, holders);

    auto a = q.takeWait(0);
    assert(a && *a == 0);
    q.fail(0, 0);
    assert(q.lostCount() == 0);  // peer 1 can still serve it

    auto b = q.takeWait(1);
    assert(b && *b == 0);
    q.fail(0, 1);
    assert(q.lostCount() == 1); // both holders failed

    assert(!q.takeWait(0).has_value()); // nothing left, nothing in flight: no waiting
    assert(!q.takeWait(1).has_value());
}

// 4. Nothing for this peer and nothing in flight: returns nullopt immediately.
static void testNothingToDo() {
    vector<vector<int>> holders = {{0, 1}};
    ChunkQueue q(1, holders);
    assert(!q.takeWait(3).has_value()); // peer 3 holds nothing
}

// 5. A worker waits while a chunk is in flight, and picks it up if it fails.
static void testWaiterGetsFailedChunk() {
    vector<vector<int>> holders = {{0, 1}};
    ChunkQueue q(1, holders);

    auto a = q.takeWait(0); // peer 0 has the only chunk, in flight
    assert(a && *a == 0);

    auto waiter = async(launch::async, [&] { return q.takeWait(1); });
    this_thread::sleep_for(milliseconds(100));
    assert(waiter.wait_for(milliseconds(0)) == future_status::timeout); // peer 1 is blocked

    q.fail(0, 0); // peer 0 fails: chunk goes back
    assert(waiter.wait_for(seconds(2)) == future_status::ready);        // peer 1 wakes up
    auto got = waiter.get();
    assert(got && *got == 0);
    q.markDone(0);
}

// A waiting worker exits once the last in-flight chunk is done.
static void testWaiterExitsWhenDone() {
    vector<vector<int>> holders = {{0, 1}};
    ChunkQueue q(1, holders);

    auto a = q.takeWait(0);
    assert(a && *a == 0);

    auto waiter = async(launch::async, [&] { return q.takeWait(1); });
    this_thread::sleep_for(milliseconds(100));
    assert(waiter.wait_for(milliseconds(0)) == future_status::timeout);

    q.markDone(0);                               // nothing pending, nothing in flight
    assert(waiter.wait_for(seconds(2)) == future_status::ready);
    assert(!waiter.get().has_value());
}

// A waiting worker that is marked dead stops waiting.
static void testDeadWaiterLeaves() {
    vector<vector<int>> holders = {{0, 1}};
    ChunkQueue q(1, holders);

    auto a = q.takeWait(0);
    assert(a && *a == 0);

    auto waiter = async(launch::async, [&] { return q.takeWait(1); });
    this_thread::sleep_for(milliseconds(100));
    assert(waiter.wait_for(milliseconds(0)) == future_status::timeout);

    q.markPeerDead(1);
    assert(waiter.wait_for(seconds(2)) == future_status::ready);
    assert(!waiter.get().has_value());
    q.markDone(0);
}

// Four workers drain the queue together. every chunk is taken exactly once.
static void testConcurrentDrain() {
    const uint32_t N = 31;
    auto holders = makeHolders(N);
    ChunkQueue q(N, holders);

    vector<vector<uint32_t>> got(4);            
    vector<thread> threads;
    for (int p = 0; p < 4; ++p) {
        threads.emplace_back([&q, &got, p] {
            while (auto c = q.takeWait(p)) {
                got[p].push_back(*c);
                this_thread::sleep_for(milliseconds(2));
                q.markDone(*c);
            }
        });
    }
    for (auto& t : threads) t.join();

    vector<int> counts(N, 0);
    for (auto& g : got) for (uint32_t c : g) counts[c]++;
    for (uint32_t i = 0; i < N; ++i) assert(counts[i] == 1);
    assert(q.lostCount() == 0);
}

int main() {
    mustFinish("1 returns held chunk", testReturnsHeldChunk);
    mustFinish("2 failed chunk goes to other peer", testFailedChunkGoesToOtherPeer);
    mustFinish("3 lost chunk", testLostChunk);
    mustFinish("4 nothing to do", testNothingToDo);
    mustFinish("5 waiter gets failed chunk", testWaiterGetsFailedChunk);
    mustFinish("6 waiter exits when done", testWaiterExitsWhenDone);
    mustFinish("7 dead waiter leaves", testDeadWaiterLeaves);
    mustFinish("8 concurrent drain", testConcurrentDrain);
    cout << "all scheduler tests passed\n";
    return 0;
}