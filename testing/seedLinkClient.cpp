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
#include <libmseed.h>
#include <spdlog/spdlog.h>
#include <spdlog/sinks/null_sink.h>
#include <spdlog/sinks/ostream_sink.h>
#include <catch2/catch_test_macros.hpp>
#include <catch2/generators/catch_generators.hpp>
#include "uSEEDLinkToMQTTBridge/bridge.hpp"
#include "uSEEDLinkToMQTTBridge/bridgeOptions.hpp"
#include "uSEEDLinkToMQTTBridge/miniSEEDRecord.hpp"
#include "uSEEDLinkToMQTTBridge/publisher.hpp"
#include "uSEEDLinkToMQTTBridge/seedLinkClient.hpp"
#include "uSEEDLinkToMQTTBridge/seedLinkClientOptions.hpp"
#include "uSEEDLinkToMQTTBridge/streamSelector.hpp"

using namespace USEEDLinkToMQTTBridge;

namespace
{

/// Creates one miniSEED record
std::string createRecord(const int index, const int version,
                         const int nSamples = 50)
{
    std::vector<int> samples(nSamples);
    for (int i = 0; i < nSamples; ++i){samples[i] = 1000*index + i;}
    MS3Record *record = msr3_init(nullptr);
    if (record == nullptr){throw std::runtime_error("msr3_init failed");}
    char network[] = "UU";
    char station[] = "FORK";
    char location[] = "01";
    char channel[] = "HHZ";
    ms_nslc2sid(record->sid, LM_SIDLEN, 0, network, station, location, channel);
    record->reclen = nSamples > 100 ? 65536 : 512;
    record->starttime = 1769631059000000000 + index*500000000LL;
    record->samprate = 100;
    record->numsamples = nSamples;
    record->encoding = DE_INT32;
    record->sampletype = 'i';
    record->datasamples = samples.data();
    std::string result;
    uint32_t flags{MSF_FLUSHDATA};
    if (version == 2){flags |= MSF_PACKVER2;}
    auto nRecords
        = msr3_pack(record,
                    [](char *data, int length, void *buffer)
                    {
                        static_cast<std::string *> (buffer)->append(data, length);
                    },
                    &result, nullptr, flags, 0);
    record->datasamples = nullptr;
    msr3_free(&record);
    if (nRecords != 1){throw std::runtime_error("Expected one record");}
    return result;
}

/// A minimal loopback SEEDLink server.  Record i has sequence number i + 1.
class FakeServer
{
public:
    FakeServer(const int protocol, const int miniSEEDVersion,
               std::vector<std::string> records) :
        mRecords(std::move(records)),
        mProtocol(protocol),
        mMiniSEEDVersion(miniSEEDVersion)
    {
        mListen = ::socket(AF_INET, SOCK_STREAM, 0);
        sockaddr_in address{};
        address.sin_family = AF_INET;
        address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        socklen_t length = sizeof(address);
        if (mListen < 0 ||
            ::bind(mListen, reinterpret_cast<sockaddr *> (&address), length) != 0 ||
            ::listen(mListen, 4) != 0 ||
            ::getsockname(mListen, reinterpret_cast<sockaddr *> (&address), &length) != 0)
        {
            throw std::runtime_error("Failed to start fake server");
        }
        mPort = ntohs(address.sin_port);
        mThread = std::thread(&FakeServer::run, this);
    }
    ~FakeServer()
    {
        mRunning = false;
        mThread.join();
        ::close(mListen);
    }
    [[nodiscard]] uint16_t getPort() const {return mPort;}
    [[nodiscard]] bool received(const std::string &command) const
    {
        const std::scoped_lock lock(mMutex);
        return std::find(mCommands.begin(), mCommands.end(), command)
            != mCommands.end();
    }
    FakeServer(const FakeServer &) = delete;
    FakeServer& operator=(const FakeServer &) = delete;
private:
    [[nodiscard]] static bool readable(const int fd)
    {
        pollfd p{fd, POLLIN, 0};
        return ::poll(&p, 1, 20) > 0;
    }
    static void send(const int fd, const std::string &message)
    {
        size_t sent{0};
        while (sent < message.size())
        {
            auto n = ::send(fd, message.data() + sent, message.size() - sent,
                            MSG_NOSIGNAL);
            if (n <= 0){return;}
            sent = sent + static_cast<size_t> (n);
        }
    }
    void run()
    {
        while (mRunning)
        {
            if (!readable(mListen)){continue;}
            auto fd = ::accept(mListen, nullptr, nullptr);
            if (fd < 0){continue;}
            serve(fd);
            ::close(fd);
        }
    }
    void serve(const int fd)
    {
        std::string pending;
        bool multiStation{false};
        uint64_t firstSequence{1};
        while (mRunning)
        {
            if (!readable(fd)){continue;}
            char buffer[1024];
            auto n = ::recv(fd, buffer, sizeof(buffer), 0);
            if (n <= 0){return;}
            pending.append(buffer, static_cast<size_t> (n));
            // Commands can end with \r, \n, or \r\n
            for (auto end = pending.find_first_of("\r\n");
                 end != std::string::npos;
                 end = pending.find_first_of("\r\n"))
            {
                auto command = pending.substr(0, end);
                pending.erase(0, end + 1);
                if (command.empty()){continue;}
                {
                const std::scoped_lock lock(mMutex);
                mCommands.push_back(command);
                }
                if (command == "HELLO")
                {
                    send(fd, mProtocol == 4 ?
                         "SeedLink v4.0 (fake) :: SLPROTO:4.0\r\nTest\r\n" :
                         "SeedLink v3.1 (fake) :: SLPROTO:3.1\r\nTest\r\n");
                }
                else if (command == "END")
                {
                    stream(fd, firstSequence);
                }
                else if (command.starts_with("DATA"))
                {
                    if (command.size() > 5)
                    {
                        firstSequence = std::stoull(command.substr(5), nullptr,
                                                    mProtocol == 4 ? 10 : 16);
                    }
                    if (mProtocol == 4 || multiStation)
                    {
                        send(fd, "OK\r\n");
                    }
                    else
                    {
                        stream(fd, firstSequence);
                    }
                }
                else
                {
                    if (command.starts_with("STATION")){multiStation = true;}
                    send(fd, "OK\r\n");
                }
            }
        }
    }
    void stream(const int fd, const uint64_t firstSequence)
    {
        for (uint64_t i = 0; i < mRecords.size(); ++i)
        {
            const uint64_t sequence{i + 1};
            if (sequence < firstSequence){continue;}
            const auto &record = mRecords[i];
            std::string header;
            if (mProtocol == 4)
            {
                // Little endian host assumed
                const std::string station{"UU_FORK"};
                const auto length = static_cast<uint32_t> (record.size());
                header = "SE";
                header.push_back(mMiniSEEDVersion == 3 ? '3' : '2');
                header.push_back('D');
                header.append(reinterpret_cast<const char *> (&length), 4);
                header.append(reinterpret_cast<const char *> (&sequence), 8);
                header.push_back(static_cast<char> (station.size()));
                header.append(station);
            }
            else
            {
                char text[9];
                std::snprintf(text, sizeof(text), "SL%06X",
                              static_cast<unsigned int> (sequence));
                header = text;
            }
            send(fd, header + record);
        }
    }
    mutable std::mutex mMutex;
    std::vector<std::string> mCommands;
    std::vector<std::string> mRecords;
    std::thread mThread;
    std::atomic<bool> mRunning{true};
    int mProtocol{4};
    int mMiniSEEDVersion{2};
    int mListen{-1};
    uint16_t mPort{0};
};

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
        REQUIRE(std::string(records[i].data.begin(), records[i].data.end())
             == reference[i]);
        REQUIRE(records[i].sequenceNumber == i + 1);
        REQUIRE(records[i].version == version);
        REQUIRE(records[i].stationIdentifier == "UU_FORK");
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
        REQUIRE(std::string(records[i].data.begin(), records[i].data.end())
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
                      if (record.sequenceNumber == 2)
                      {
                          throw std::runtime_error("Callback failure");
                      }
                  });
    REQUIRE(records.size() == 2);
    REQUIRE(records[0].sequenceNumber == 1);
    REQUIRE(records[1].sequenceNumber == 3);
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
        REQUIRE(records[0].sequenceNumber == 4);
        REQUIRE(records[1].sequenceNumber == 5);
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

namespace
{
/// Collects what the bridge publishes
class FakePublisher : public USEEDLinkToMQTTBridge::Publisher
{
public:
    explicit FakePublisher(std::atomic<int> *stops) : mStops(stops){}
    void start() override {mRunning = true;}
    void stop() override
    {
        mRunning = false;
        ++(*mStops);
    }
    void publish(MiniSEEDRecord &&record) override
    {
        const std::scoped_lock lock(mMutex);
        mRecords.push_back(std::move(record));
        mStatistics.recordsReceived = mRecords.size();
    }
    [[nodiscard]] bool isConnected() const noexcept override {return mRunning;}
    [[nodiscard]] Statistics getStatistics() const override
    {
        const std::scoped_lock lock(mMutex);
        return mStatistics;
    }
    [[nodiscard]] std::vector<MiniSEEDRecord> getRecords() const
    {
        const std::scoped_lock lock(mMutex);
        return mRecords;
    }
private:
    mutable std::mutex mMutex;
    std::vector<MiniSEEDRecord> mRecords;
    Statistics mStatistics;
    std::atomic<int> *mStops{nullptr};
    std::atomic<bool> mRunning{false};
};
}

TEST_CASE("USEEDLinkToMQTTBridge::Bridge forwards SEEDLink records",
          "[bridge]")
{
    using USEEDLinkToMQTTBridge::Bridge;
    std::vector<std::string> reference;
    for (int i = 0; i < 5; ++i){reference.push_back(createRecord(i, 2));}
    const FakeServer server(4, 2, reference);
    std::atomic<int> stops{0};
    auto publisher = std::make_unique<FakePublisher> (&stops);
    auto *fake = publisher.get();
    Bridge bridge(createOptions(server.getPort()), std::move(publisher),
                  createLogger());
    REQUIRE_FALSE(bridge.isRunning());
    bridge.start();
    REQUIRE(bridge.isRunning());
    REQUIRE(fake->isConnected());
    REQUIRE_THROWS_AS(bridge.start(), std::runtime_error);
    const auto deadline
        = std::chrono::steady_clock::now() + std::chrono::seconds {10};
    while (bridge.getStatistics().recordsReceived < reference.size() &&
           std::chrono::steady_clock::now() < deadline)
    {
        std::this_thread::sleep_for(std::chrono::milliseconds {5});
    }
    bridge.stop();
    REQUIRE_FALSE(bridge.isRunning());
    REQUIRE(stops == 1);
    REQUIRE_FALSE(fake->isConnected());
    const auto records = fake->getRecords();
    REQUIRE(records.size() == reference.size());
    for (size_t i = 0; i < records.size(); ++i)
    {
        REQUIRE(std::string(records[i].data.begin(), records[i].data.end())
             == reference[i]);
    }
    // Stopping twice is harmless
    REQUIRE_NOTHROW(bridge.stop());
    REQUIRE(stops == 1);
}

TEST_CASE("USEEDLinkToMQTTBridge::Bridge requires a publisher", "[bridge]")
{
    using USEEDLinkToMQTTBridge::Bridge;
    REQUIRE_THROWS_AS(Bridge(createOptions(18000), nullptr, createLogger()),
                      std::invalid_argument);
    const USEEDLinkToMQTTBridge::BridgeOptions empty;
    REQUIRE_THROWS_AS(Bridge(empty, createLogger()), std::invalid_argument);
}
