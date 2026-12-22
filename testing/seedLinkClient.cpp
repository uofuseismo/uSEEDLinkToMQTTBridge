#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <filesystem>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <sstream>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <vector>
#include <arpa/inet.h>
#include <netinet/in.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>
#include <spdlog/spdlog.h>
#include <spdlog/sinks/null_sink.h>
#include <spdlog/sinks/ostream_sink.h>
#include <catch2/catch_test_macros.hpp>
#include <catch2/generators/catch_generators.hpp>
#include "uSEEDLinkToMQTTBridge/miniSEEDRecord.hpp"
#include "uSEEDLinkToMQTTBridge/seedLinkClient.hpp"
#include "uSEEDLinkToMQTTBridge/seedLinkClientOptions.hpp"
#include "uSEEDLinkToMQTTBridge/streamSelector.hpp"
#include "testRecords.hpp"
#include "fakeSEEDLinkServer.hpp"

using namespace USEEDLinkToMQTTBridge;

namespace
{

/// Creates one miniSEED record
std::string createRecord(const int index, const int version,
                         const int nSamples = 50)
{
    return packMiniSEED(index, version, nSamples,
                        nSamples > 100 ? 65536 : 512);
}


std::shared_ptr<spdlog::logger> createLogger()
{
    return std::make_shared<spdlog::logger>
           ("test", std::make_shared<spdlog::sinks::null_sink_mt> ());
}

SEEDLinkClientOptions createOptions(const uint16_t port)
{
    SEEDLinkClientOptions options;
    options.setHost("127.0.0.1");
    options.setPort(port);
    options.setNetworkReconnectDelayInSeconds(std::chrono::seconds {1});
    return options;
}

/// Runs the client until nExpected callbacks happen (or a timeout) and then
/// performs a clean shut down.
std::vector<MiniSEEDRecord>
    collect(const SEEDLinkClientOptions &options, const size_t nExpected,
            const std::function<void (const MiniSEEDRecord &)> &hook = {})
{
    std::mutex mutex;
    std::vector<MiniSEEDRecord> records;
    std::atomic<size_t> nCalls{0};
    SEEDLinkClient client(
        [&](MiniSEEDRecord &&record)
        {
            ++nCalls;
            if (hook){hook(record);}
            const std::scoped_lock lock(mutex);
            records.push_back(std::move(record));
        },
        options, createLogger());
    auto future = client.start();
    const auto deadline
        = std::chrono::steady_clock::now() + std::chrono::seconds {10};
    while (nCalls < nExpected && std::chrono::steady_clock::now() < deadline)
    {
        std::this_thread::sleep_for(std::chrono::milliseconds {5});
    }
    client.stop();
    future.get();
    return records;
}

/// Unique state file that is cleaned up
struct TemporaryDirectory
{
    TemporaryDirectory()
    {
        auto name = (std::filesystem::temp_directory_path()
                   / "seedLinkClientXXXXXX").string();
        if (::mkdtemp(name.data()) == nullptr)
        {
            throw std::runtime_error("mkdtemp failed");
        }
        path = name;
    }
    ~TemporaryDirectory(){std::filesystem::remove_all(path);}
    TemporaryDirectory(const TemporaryDirectory &) = delete;
    TemporaryDirectory& operator=(const TemporaryDirectory &) = delete;
    std::filesystem::path path;
};

}

TEST_CASE("USEEDLinkToMQTTBridge::SEEDLinkClient records are unaltered",
          "[seedLinkClient]")
{
    const auto [protocol, version]
        = GENERATE(std::pair {3, 2}, std::pair {4, 2}, std::pair {4, 3});
    CAPTURE(protocol, version);
    std::vector<std::string> reference;
    for (int i = 0; i < 5; ++i){reference.push_back(createRecord(i, version));}
    const FakeServer server(protocol, version, reference);
    const auto records = collect(createOptions(server.getPort()),
                                 reference.size());
    REQUIRE(records.size() == reference.size());
    for (size_t i = 0; i < records.size(); ++i)
    {
        REQUIRE(std::string(records[i].getData().begin(), records[i].getData().end())
             == reference[i]);
        REQUIRE(records[i].getSequenceNumber() == i + 1);
        REQUIRE(records[i].getSourceIdentifier() == "FDSN:UU_FORK_01_H_H_Z");
        REQUIRE(records[i].getStationIdentifier() == "UU_FORK");
        REQUIRE(records[i].getServer()
             == "127.0.0.1:" + std::to_string(server.getPort()));
    }
}

TEST_CASE("USEEDLinkToMQTTBridge::SEEDLinkClient sends selectors",
          "[seedLinkClient]")
{
    const FakeServer server(3, 2, {createRecord(0, 2)});
    auto options = createOptions(server.getPort());
    REQUIRE(options.addStreamSelector(
        StreamSelector::fromString("UU FORK HHZ 01 D")));
    REQUIRE(collect(options, 1).size() == 1);
    REQUIRE(server.received("STATION FORK UU"));
    REQUIRE(server.received("SELECT 01HHZ.D"));
}

TEST_CASE("USEEDLinkToMQTTBridge::SEEDLinkClient grows its buffer",
          "[seedLinkClient]")
{
    // The default buffer is 16384 bytes
    const std::vector<std::string> reference{createRecord(0, 3, 10000),
                                             createRecord(1, 3)};
    REQUIRE(reference[0].size() > 16384);
    const FakeServer server(4, 3, reference);
    const auto records = collect(createOptions(server.getPort()), 2);
    REQUIRE(records.size() == 2);
    for (size_t i = 0; i < 2; ++i)
    {
        REQUIRE(std::string(records[i].getData().begin(), records[i].getData().end())
             == reference[i]);
    }
}

TEST_CASE("USEEDLinkToMQTTBridge::SEEDLinkClient survives a bad callback",
          "[seedLinkClient]")
{
    const FakeServer server(4, 2, {createRecord(0, 2), createRecord(1, 2),
                                   createRecord(2, 2)});
    const auto records
        = collect(createOptions(server.getPort()), 3,
                  [](const MiniSEEDRecord &record)
                  {
                      if (record.getSequenceNumber() == 2)
                      {
                          throw std::runtime_error("Callback failure");
                      }
                  });
    REQUIRE(records.size() == 2);
    REQUIRE(records[0].getSequenceNumber() == 1);
    REQUIRE(records[1].getSequenceNumber() == 3);
}

TEST_CASE("USEEDLinkToMQTTBridge::SEEDLinkClient state file",
          "[seedLinkClient]")
{
    const TemporaryDirectory directory;
    const auto stateFile = directory.path / "seedlink.state";
    std::vector<std::string> reference;
    for (int i = 0; i < 3; ++i){reference.push_back(createRecord(i, 2));}
    SECTION("Resumes")
    {
        {
        const FakeServer server(4, 2, reference);
        auto options = createOptions(server.getPort());
        options.setStateFile(stateFile);
        REQUIRE(collect(options, 3).size() == 3);
        }
        REQUIRE(std::filesystem::exists(stateFile));
        // Two packets arrive while we're down
        reference.push_back(createRecord(3, 2));
        reference.push_back(createRecord(4, 2));
        const FakeServer server(4, 2, reference);
        auto options = createOptions(server.getPort());
        options.setStateFile(stateFile);
        const auto records = collect(options, 2);
        REQUIRE(records.size() == 2);
        REQUIRE(records[0].getSequenceNumber() == 4);
        REQUIRE(records[1].getSequenceNumber() == 5);
    }
    SECTION("Deleted on stop")
    {
        const FakeServer server(4, 2, reference);
        auto options = createOptions(server.getPort());
        options.setStateFile(stateFile);
        options.setStateFileUpdateIntervalInPackets(1);
        options.enableDeleteStateFileOnStop();
        REQUIRE(collect(options, 3).size() == 3);
        REQUIRE_FALSE(std::filesystem::exists(stateFile));
    }
}

TEST_CASE("USEEDLinkToMQTTBridge::SEEDLinkClient tolerates a down server",
          "[seedLinkClient]")
{
    uint16_t port{0};
    {
    const FakeServer server(4, 2, {});
    port = server.getPort();
    }
    std::ostringstream log;
    auto logger = std::make_shared<spdlog::logger>
                  ("test", std::make_shared<spdlog::sinks::ostream_sink_mt> (log));
    SEEDLinkClient client([](MiniSEEDRecord &&){}, createOptions(port), logger);
    REQUIRE(client.isInitialized());
    auto future = client.start();
    std::this_thread::sleep_for(std::chrono::milliseconds {100});
    client.stop();
    REQUIRE(future.wait_for(std::chrono::seconds {10})
         == std::future_status::ready);
    REQUIRE_NOTHROW(future.get());
    // The operator needs to be able to see why there is no data
    REQUIRE(log.str().find("connection failed") != std::string::npos);
}
