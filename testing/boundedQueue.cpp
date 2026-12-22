#include <cstddef>
#include <cstdint>
#include <deque>
#include <stdexcept>
#include <thread>
#include <vector>
#include <catch2/catch_test_macros.hpp>
#include "../src/boundedQueue.hpp"

using USEEDLinkToMQTTBridge::BoundedQueue;

TEST_CASE("USEEDLinkToMQTTBridge::BoundedQueue", "[boundedQueue]")
{
    REQUIRE_THROWS_AS(BoundedQueue<int> (0), std::invalid_argument);
    BoundedQueue<int> queue(3);
    REQUIRE(queue.getMaximumLength() == 3);
    std::deque<int> taken;
    uint64_t nPurged{99};
    SECTION("Purges the oldest when full")
    {
        for (int i = 1; i <= 5; ++i){queue.push(int {i});}
        REQUIRE(queue.size() == 3);
        REQUIRE(queue.waitAndTakeAll(taken, nPurged));
        REQUIRE(taken == std::deque<int> {3, 4, 5});
        REQUIRE(nPurged == 2);
        REQUIRE(queue.size() == 0);
    }
    SECTION("Close lets the consumer finish what is queued")
    {
        queue.push(1);
        queue.push(2);
        queue.close();
        queue.push(3); // Discarded
        REQUIRE(queue.waitAndTakeAll(taken, nPurged));
        REQUIRE(taken == std::deque<int> {1, 2});
        REQUIRE(nPurged == 0);
        REQUIRE_FALSE(queue.waitAndTakeAll(taken, nPurged));
        REQUIRE(taken.empty());
        // Reopen
        queue.open();
        queue.push(4);
        REQUIRE(queue.waitAndTakeAll(taken, nPurged));
        REQUIRE(taken == std::deque<int> {4});
    }
    SECTION("A purge is reported even if nothing else is new")
    {
        BoundedQueue<int> one(1);
        one.push(1);
        one.push(2);
        REQUIRE(one.waitAndTakeAll(taken, nPurged));
        REQUIRE(taken == std::deque<int> {2});
        REQUIRE(nPurged == 1);
    }
}

TEST_CASE("USEEDLinkToMQTTBridge::BoundedQueue across threads",
          "[boundedQueue]")
{
    constexpr int n{20000};
    BoundedQueue<int> queue(n);
    std::vector<int> received;
    uint64_t totalPurged{0};
    std::thread consumer([&]
    {
        std::deque<int> taken;
        uint64_t nPurged{0};
        while (queue.waitAndTakeAll(taken, nPurged))
        {
            totalPurged += nPurged;
            received.insert(received.end(), taken.begin(), taken.end());
        }
    });
    for (int i = 0; i < n; ++i){queue.push(int {i});}
    queue.close();
    consumer.join();
    REQUIRE(totalPurged == 0);
    std::vector<int> expected(n);
    for (int i = 0; i < n; ++i){expected[i] = i;}
    REQUIRE(received == expected);
}
