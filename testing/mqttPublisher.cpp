#include <atomic>
#include <chrono>
#include <csignal>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <functional>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <vector>
#include <fcntl.h>
#include <netinet/in.h>
#include <spawn.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <unistd.h>
#include <mosquitto.h>
#include <spdlog/logger.h>
#include <spdlog/sinks/callback_sink.h>
#include <catch2/catch_test_macros.hpp>
#include <catch2/generators/catch_generators.hpp>
#include "uSEEDLinkToMQTTBridge/miniSEEDRecord.hpp"
#include "uSEEDLinkToMQTTBridge/mqttPublisher.hpp"
#include "uSEEDLinkToMQTTBridge/mqttPublisherOptions.hpp"
#include "uSEEDLinkToMQTTBridge/publisher.hpp"

extern char **environ; // NOLINT

using namespace USEEDLinkToMQTTBridge;

namespace
{

/// Unique temporary directory that is cleaned up
struct TemporaryDirectory
{
    TemporaryDirectory()
    {
        auto name = (std::filesystem::temp_directory_path()
                   / "mqttPublisherXXXXXX").string();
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

void writeFile(const std::filesystem::path &path, const std::string &text)
{
    std::ofstream file(path);
    file << text;
}

/// A port nobody is listening on (yet)
uint16_t getFreePort()
{
    auto fd = ::socket(AF_INET, SOCK_STREAM, 0);
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    socklen_t length = sizeof(address);
    if (::bind(fd, reinterpret_cast<sockaddr *> (&address), length) != 0 ||
        ::getsockname(fd, reinterpret_cast<sockaddr *> (&address), &length) != 0)
    {
        ::close(fd);
        throw std::runtime_error("Could not find a free port");
    }
    ::close(fd);
    return ntohs(address.sin_port);
}

bool isListening(const uint16_t port)
{
    auto fd = ::socket(AF_INET, SOCK_STREAM, 0);
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    address.sin_port = htons(port);
    auto result = ::connect(fd, reinterpret_cast<sockaddr *> (&address),
                            sizeof(address)) == 0;
    ::close(fd);
    return result;
}

bool waitFor(const std::function<bool ()> &condition,
             const std::chrono::milliseconds &timeOut
                 = std::chrono::seconds {10})
{
    const auto deadline = std::chrono::steady_clock::now() + timeOut;
    while (std::chrono::steady_clock::now() < deadline)
    {
        if (condition()){return true;}
        std::this_thread::sleep_for(std::chrono::milliseconds {10});
    }
    return condition();
}

#ifdef MOSQUITTO_BROKER
/// Runs the mosquitto broker in a child process
class Broker
{
public:
    Broker(const std::filesystem::path &directory, const uint16_t port,
           const std::string &extraConfiguration = "") :
        mPort(port)
    {
        mConfiguration = directory / ("mosquitto" + std::to_string(port) + ".conf");
        writeFile(mConfiguration,
                  "listener " + std::to_string(port) + " 127.0.0.1\n"
                + "allow_anonymous true\n" + extraConfiguration);
        start();
    }
    void start()
    {
        posix_spawn_file_actions_t actions;
        posix_spawn_file_actions_init(&actions);
        posix_spawn_file_actions_addopen(&actions, STDOUT_FILENO, "/dev/null",
                                         O_WRONLY, 0);
        posix_spawn_file_actions_addopen(&actions, STDERR_FILENO, "/dev/null",
                                         O_WRONLY, 0);
        std::string program{MOSQUITTO_BROKER};
        std::string flag{"-c"};
        auto configuration = mConfiguration.string();
        std::vector<char *> arguments{program.data(), flag.data(),
                                      configuration.data(), nullptr};
        auto rc = posix_spawn(&mProcess, program.c_str(), &actions, nullptr,
                              arguments.data(), environ);
        posix_spawn_file_actions_destroy(&actions);
        if (rc != 0){throw std::runtime_error("Could not start mosquitto");}
        if (!waitFor([this]{return isListening(mPort);}))
        {
            stop();
            throw std::runtime_error("mosquitto did not start");
        }
    }
    void stop()
    {
        if (mProcess <= 0){return;}
        ::kill(mProcess, SIGKILL);
        int status{0};
        ::waitpid(mProcess, &status, 0);
        mProcess = -1;
    }
    ~Broker(){stop();}
    Broker(const Broker &) = delete;
    Broker& operator=(const Broker &) = delete;
private:
    std::filesystem::path mConfiguration;
    pid_t mProcess{-1};
    uint16_t mPort{0};
};

/// Collects what is published on a topic
class Subscriber
{
public:
    Subscriber(const uint16_t port, const std::string &topic)
    {
        mosquitto_lib_init();
        mMosquitto = mosquitto_new(nullptr, true, this);
        mosquitto_subscribe_callback_set(mMosquitto,
            [](mosquitto *, void *object, int, int, const int *)
            {
                static_cast<Subscriber *> (object)->mSubscribed = true;
            });
        mosquitto_message_callback_set(mMosquitto,
            [](mosquitto *, void *object, const mosquitto_message *message)
            {
                auto self = static_cast<Subscriber *> (object);
                const std::scoped_lock lock(self->mMutex);
                self->mPayloads.emplace_back(
                    static_cast<const char *> (message->payload),
                    static_cast<size_t> (message->payloadlen));
            });
        if (mosquitto_connect(mMosquitto, "127.0.0.1", port, 60) !=
            MOSQ_ERR_SUCCESS ||
            mosquitto_subscribe(mMosquitto, nullptr, topic.c_str(), 1) !=
            MOSQ_ERR_SUCCESS ||
            mosquitto_loop_start(mMosquitto) != MOSQ_ERR_SUCCESS)
        {
            throw std::runtime_error("Subscriber failed");
        }
        if (!waitFor([this]{return mSubscribed.load();}))
        {
            throw std::runtime_error("Subscription not acknowledged");
        }
    }
    ~Subscriber()
    {
        mosquitto_disconnect(mMosquitto);
        mosquitto_loop_stop(mMosquitto, false);
        mosquitto_destroy(mMosquitto);
    }
    [[nodiscard]] std::vector<std::string> getPayloads() const
    {
        const std::scoped_lock lock(mMutex);
        return mPayloads;
    }
    Subscriber(const Subscriber &) = delete;
    Subscriber& operator=(const Subscriber &) = delete;
private:
    mutable std::mutex mMutex;
    std::vector<std::string> mPayloads;
    mosquitto *mMosquitto{nullptr};
    std::atomic<bool> mSubscribed{false};
};
#endif

MiniSEEDRecord createRecord(const int index, const size_t size = 512)
{
    MiniSEEDRecord record;
    record.sequenceNumber = static_cast<uint64_t> (index);
    record.stationIdentifier = "UU_FORK";
    record.data.resize(size);
    for (size_t i = 0; i < size; ++i)
    {
        record.data[i] = static_cast<char> ((index*31 + i) % 251);
    }
    return record;
}

std::string concatenate(const std::vector<MiniSEEDRecord> &records)
{
    std::string result;
    for (const auto &record : records)
    {
        result.append(record.data.begin(), record.data.end());
    }
    return result;
}

MQTTPublisherOptions createOptions(const uint16_t port)
{
    MQTTPublisherOptions options;
    options.setHost("127.0.0.1");
    options.setPort(port);
    options.setClientIdentifier("uuss-test");
    options.setReconnectDelay(std::chrono::seconds {1},
                              std::chrono::seconds {1});
    options.setMaximumBatchDelay(std::chrono::milliseconds {100});
    // The broker tests count 8 x 512 byte records per message
    options.setMaximumPayloadSize(4096);
    return options;
}

/// Log messages that can be read while the client's threads write them
class CapturedLog
{
public:
    void append(const spdlog::details::log_msg &message)
    {
        const std::scoped_lock lock(mMutex);
        mText.append(message.payload.data(), message.payload.size());
        mText.push_back('\n');
    }
    [[nodiscard]] std::string str() const
    {
        const std::scoped_lock lock(mMutex);
        return mText;
    }
private:
    mutable std::mutex mMutex;
    std::string mText;
};

std::shared_ptr<spdlog::logger> createLogger(CapturedLog &log)
{
    return std::make_shared<spdlog::logger>
           ("mqttTest",
            std::make_shared<spdlog::sinks::callback_sink_mt> (
                [&log](const spdlog::details::log_msg &message)
                {
                    log.append(message);
                }));
}

}

TEST_CASE("USEEDLinkToMQTTBridge::MQTTPublisherOptions", "[mqttPublisherOptions]")
{
    MQTTPublisherOptions options;
    SECTION("Defaults")
    {
        REQUIRE_FALSE(options.hasHost());
        REQUIRE_FALSE(options.hasClientIdentifier());
        REQUIRE(options.getPort() == 8883);
        REQUIRE(options.getProtocolVersion()
             == MQTTPublisherOptions::ProtocolVersion::V311);
        REQUIRE(options.getQualityOfService()
             == MQTTPublisherOptions::QualityOfService::AtLeastOnce);
        REQUIRE(options.getKeepAlive() == std::chrono::seconds {60});
        REQUIRE(options.getMaximumPayloadSize() == 5120);
        REQUIRE(options.getTopicPrefix() == "mseed-packets");
        REQUIRE(options.getMaximumBatchDelay() == std::chrono::seconds {1});
        REQUIRE(options.getMaximumQueuedBytes() == 64*1024*1024);
        REQUIRE(options.getMaximumMessagesInFlight() == 20);
        REQUIRE_FALSE(options.useTLS());
        REQUIRE_THROWS(options.getTopic());
    }
    SECTION("Topic defaults to the prefix and client identifier")
    {
        options.setClientIdentifier("aggnode-uvu-01");
        REQUIRE(options.getTopic() == "mseed-packets/aggnode-uvu-01");
        options.setTopicPrefix("test/packets/");
        REQUIRE(options.getTopicPrefix() == "test/packets");
        REQUIRE(options.getTopic() == "test/packets/aggnode-uvu-01");
        options.setTopic("seismic/data");
        REQUIRE(options.getTopic() == "seismic/data");
    }
    SECTION("Invalid")
    {
        REQUIRE_THROWS(options.setHost(""));
        REQUIRE_THROWS(options.setPort(0));
        REQUIRE_THROWS(options.setClientIdentifier(""));
        REQUIRE_THROWS(options.setTopic(""));
        REQUIRE_THROWS(options.setTopic("devices/#"));
        REQUIRE_THROWS(options.setTopicPrefix("/"));
        REQUIRE_THROWS(options.setTopicPrefix("mseed-packets/+"));
        REQUIRE_THROWS(options.setKeepAlive(std::chrono::seconds {1}));
        REQUIRE_THROWS(options.setReconnectDelay(std::chrono::seconds {0},
                                                 std::chrono::seconds {1}));
        REQUIRE_THROWS(options.setReconnectDelay(std::chrono::seconds {5},
                                                 std::chrono::seconds {1}));
        REQUIRE_THROWS(options.setMaximumPayloadSize(0));
        REQUIRE_THROWS(options.setMaximumQueuedBytes(0));
        REQUIRE_THROWS(options.setMaximumMessagesInFlight(0));
        REQUIRE_THROWS(options.setMaximumBatchDelay(std::chrono::milliseconds {-1}));
        REQUIRE_THROWS(options.setCertificateAuthorityFile("doesNotExist.pem"));
        REQUIRE_THROWS(options.setCertificateAuthorityPath("doesNotExist"));
        REQUIRE_THROWS(options.setClientCertificate("doesNotExist.pem",
                                                    "doesNotExist.key"));
    }
}

TEST_CASE("USEEDLinkToMQTTBridge::MQTTPublisherOptions AWS IoT Core",
          "[mqttPublisherOptions]")
{
    const TemporaryDirectory directory;
    const auto certificate = directory.path / "aggnode-uvu-01.crt";
    const auto key = directory.path / "aggnode-uvu-01.key";
    writeFile(certificate, "certificate");
    writeFile(key, "key");
    MQTTPublisherOptions options;
    REQUIRE(options.getProvider() == MQTTPublisherOptions::Provider::Generic);
    options.setProvider(MQTTPublisherOptions::Provider::AWSIoTCore);
    REQUIRE(options.getProvider() == MQTTPublisherOptions::Provider::AWSIoTCore);
    REQUIRE_THROWS_AS(options.validate(), std::invalid_argument); // No host
    options.setHost("abc123-ats.iot.us-west-2.amazonaws.com");
    REQUIRE_THROWS_AS(options.validate(), std::invalid_argument); // No client
    options.setClientIdentifier("aggnode-uvu-01");
    REQUIRE_THROWS_AS(options.validate(), std::invalid_argument); // No cert
    options.setClientCertificate(certificate, key);
    REQUIRE_THROWS_AS(options.validate(), std::invalid_argument); // No CA
    options.enableOSCertificates();
    REQUIRE_NOTHROW(options.validate());
    options.setPort(443);
    REQUIRE_THROWS_AS(options.validate(), std::invalid_argument);
    options.setPort(8883);
    REQUIRE(options.getTopic() == "mseed-packets/aggnode-uvu-01");
    // A generic broker needs none of that
    options.setProvider(MQTTPublisherOptions::Provider::Generic);
    options.setPort(1883);
    REQUIRE_NOTHROW(options.validate());
}

TEST_CASE("USEEDLinkToMQTTBridge::MQTTPublisherOptions from ini",
          "[mqttPublisherOptions]")
{
    const TemporaryDirectory directory;
    CapturedLog log;
    auto logger = createLogger(log);
    const auto certificate = directory.path / "device.pem";
    const auto key = directory.path / "device.key";
    writeFile(certificate, "certificate");
    writeFile(key, "key");
    const auto iniFile = directory.path / "test.ini";
    SECTION("Everything")
    {
        writeFile(iniFile, "[MQTT]\n"
                           "host=abc123-ats.iot.us-west-2.amazonaws.com\n"
                           "port=8884\n"
                           "clientIdentifier=uuss-rm106\n"
                           "userName=someone\n"
                           "password=secret\n"
                           "protocolVersion=5\n"
                           "keepAlive=30\n"
                           "reconnectDelay=2\n"
                           "maximumReconnectDelay=20\n"
                           "certificateAuthorityPath=" + directory.path.string() + "\n"
                           "useOSCertificates=true\n"
                           "certificateFile=" + certificate.string() + "\n"
                           "keyFile=" + key.string() + "\n"
                           "topic=seismic/uuss\n"
                           "qos=0\n"
                           "maximumMessagesInFlight=5\n"
                           "maximumPayloadSize=8192\n"
                           "maximumBatchDelayMilliseconds=250\n"
                           "maximumQueuedBytes=1000000\n");
        auto options = MQTTPublisherOptions::fromInitializationFile(
                           iniFile, "MQTT", logger);
        REQUIRE(options.getHost() == "abc123-ats.iot.us-west-2.amazonaws.com");
        REQUIRE(options.getPort() == 8884);
        REQUIRE(options.getClientIdentifier() == "uuss-rm106");
        REQUIRE(options.getUserName() == "someone");
        REQUIRE(options.getPassword() == "secret");
        REQUIRE(options.getProtocolVersion()
             == MQTTPublisherOptions::ProtocolVersion::V5);
        REQUIRE(options.getKeepAlive() == std::chrono::seconds {30});
        REQUIRE(options.getReconnectDelay() == std::chrono::seconds {2});
        REQUIRE(options.getMaximumReconnectDelay() == std::chrono::seconds {20});
        REQUIRE(options.getCertificateAuthorityPath() == directory.path);
        REQUIRE(options.useOSCertificates());
        REQUIRE(options.getCertificateFile() == certificate);
        REQUIRE(options.getKeyFile() == key);
        REQUIRE(options.useTLS());
        REQUIRE(options.getTopic() == "seismic/uuss");
        REQUIRE(options.getQualityOfService()
             == MQTTPublisherOptions::QualityOfService::AtMostOnce);
        REQUIRE(options.getMaximumMessagesInFlight() == 5);
        REQUIRE(options.getMaximumPayloadSize() == 8192);
        REQUIRE(options.getMaximumBatchDelay() == std::chrono::milliseconds {250});
        REQUIRE(options.getMaximumQueuedBytes() == 1000000);
        REQUIRE(log.str().empty());
    }
    SECTION("Minimal with unknown key")
    {
        writeFile(iniFile, "[Bridge]\nhost=localhost\nclientIdentifier=abc\n"
                           "topicPrefix=test-packets\nqualityOfService=1\n");
        auto options = MQTTPublisherOptions::fromInitializationFile(
                           iniFile, "Bridge", logger);
        REQUIRE(options.getPort() == 8883);
        REQUIRE(options.getTopic() == "test-packets/abc");
        REQUIRE(options.getMaximumPayloadSize() == 5120);
        REQUIRE(log.str().find("Bridge.qualityOfService") != std::string::npos);
    }
    SECTION("AWS")
    {
        writeFile(iniFile, "[MQTT]\n"
                           "provider=aws\n"
                           "host=abc123-ats.iot.us-west-2.amazonaws.com\n"
                           "clientIdentifier=aggnode-uvu-01\n"
                           "useOSCertificates=true\n"
                           // Relative to the ini file - not the cwd
                           "certificateFile=device.pem\n"
                           "keyFile=./device.key\n");
        REQUIRE(std::filesystem::current_path() != directory.path);
        auto options = MQTTPublisherOptions::fromInitializationFile(
                           iniFile, "MQTT", logger);
        REQUIRE(options.getCertificateFile()
             == std::filesystem::absolute(certificate).lexically_normal());
        REQUIRE(options.getKeyFile()
             == std::filesystem::absolute(key).lexically_normal());
        REQUIRE(options.getProvider()
             == MQTTPublisherOptions::Provider::AWSIoTCore);
        REQUIRE(options.getPort() == 8883);
        REQUIRE(options.getTopic() == "mseed-packets/aggnode-uvu-01");
        REQUIRE(options.getMaximumPayloadSize() == 5120);
        REQUIRE(options.getQualityOfService()
             == MQTTPublisherOptions::QualityOfService::AtLeastOnce);
        REQUIRE(log.str().empty());
    }
    SECTION("Invalid")
    {
        for (const std::string &body : std::vector<std::string> {
                 "provider=azure\nhost=localhost\nclientIdentifier=abc\n",
                 "provider=aws\nhost=localhost\nclientIdentifier=abc\nuseOSCertificates=true\n",
                 "clientIdentifier=abc\n",
                 "host=localhost\n",
                 "host=localhost\nclientIdentifier=abc\nqos=2\n",
                 "host=localhost\nclientIdentifier=abc\nqos=-1\n",
                 "host=localhost\nclientIdentifier=abc\ntopicPrefix=a/#\n",
                 "host=localhost\nclientIdentifier=abc\nport=70000\n",
                 "host=localhost\nclientIdentifier=abc\nprotocolVersion=4\n",
                 "host=localhost\nclientIdentifier=abc\ncertificateFile="
                     + certificate.string() + "\n",
                 "host=localhost\nclientIdentifier=abc\ncertificateFile=nope.pem\nkeyFile=nope.key\n"})
        {
            CAPTURE(body);
            writeFile(iniFile, "[MQTT]\n" + body);
            REQUIRE_THROWS(MQTTPublisherOptions::fromInitializationFile(
                               iniFile, "MQTT", logger));
        }
    }
}

TEST_CASE("USEEDLinkToMQTTBridge::MQTTPublisher requires a CA for a client certificate",
          "[mqttPublisher]")
{
    const TemporaryDirectory directory;
    writeFile(directory.path / "device.pem", "certificate");
    writeFile(directory.path / "device.key", "key");
    auto options = createOptions(8883);
    options.setClientCertificate(directory.path / "device.pem",
                                 directory.path / "device.key");
    REQUIRE_THROWS_AS(MQTTPublisher(options), std::invalid_argument);
}

#ifdef MOSQUITTO_BROKER
TEST_CASE("USEEDLinkToMQTTBridge::MQTTPublisher streams to a broker",
          "[mqttPublisher]")
{
    const auto qos = GENERATE(0, 1);
    CAPTURE(qos);
    const TemporaryDirectory directory;
    const auto port = getFreePort();
    const Broker broker(directory.path, port);
    auto options = createOptions(port);
    options.setQualityOfService(
        static_cast<MQTTPublisherOptions::QualityOfService> (qos));
    const Subscriber subscriber(port, options.getTopic());
    CapturedLog log;
    MQTTPublisher client(options, createLogger(log));
    client.start();
    REQUIRE(waitFor([&]{return client.isConnected();}));

    SECTION("Records are batched and unaltered")
    {
        std::vector<MiniSEEDRecord> records;
        for (int i = 0; i < 30; ++i){records.push_back(createRecord(i));}
        for (auto record : records){client.publish(std::move(record));}
        // 8 x 512 byte records per 4096 byte message -> 4 messages
        REQUIRE(waitFor([&]{return subscriber.getPayloads().size() == 4;}));
        client.stop();
        auto payloads = subscriber.getPayloads();
        std::string received;
        for (const auto &payload : payloads)
        {
            REQUIRE(payload.size() <= 4096);
            received.append(payload);
        }
        REQUIRE(received == concatenate(records));
        auto statistics = client.getStatistics();
        REQUIRE(statistics.recordsReceived == 30);
        REQUIRE(statistics.recordsDropped == 0);
        REQUIRE(statistics.messagesSent == 4);
        REQUIRE(statistics.messagesConfirmed == 4);
        REQUIRE(statistics.messagesDropped == 0);
        REQUIRE(statistics.queuedBytes == 0);
    }
    SECTION("Through the Publisher interface")
    {
        Publisher &publisher = client;
        auto record = createRecord(0, 100);
        const std::string expected(record.data.begin(), record.data.end());
        publisher.publish(std::move(record));
        // stop() sends the partial batch and waits for the acknowledgment
        publisher.stop();
        REQUIRE(waitFor([&]{return subscriber.getPayloads().size() == 1;}));
        REQUIRE(subscriber.getPayloads().at(0) == expected);
        REQUIRE(publisher.getStatistics().messagesConfirmed == 1);
        REQUIRE_FALSE(publisher.isConnected());
    }
    SECTION("A partial batch is sent after the batch delay")
    {
        auto record = createRecord(0, 100);
        const std::string expected(record.data.begin(), record.data.end());
        client.publish(std::move(record));
        REQUIRE(waitFor([&]{return subscriber.getPayloads().size() == 1;},
                        std::chrono::seconds {2}));
        REQUIRE(subscriber.getPayloads().at(0) == expected);
    }
    SECTION("A large record is sent by itself")
    {
        std::vector<MiniSEEDRecord> records{createRecord(0),
                                            createRecord(1, 10000),
                                            createRecord(2)};
        for (auto record : records){client.publish(std::move(record));}
        REQUIRE(waitFor([&]{return subscriber.getPayloads().size() == 3;}));
        auto payloads = subscriber.getPayloads();
        REQUIRE(payloads.at(0).size() == 512);
        REQUIRE(payloads.at(1).size() == 10000);
        REQUIRE(payloads.at(2).size() == 512);
    }
}

TEST_CASE("USEEDLinkToMQTTBridge::MQTTPublisher rides out a broker outage",
          "[mqttPublisher]")
{
    const TemporaryDirectory directory;
    const auto port = getFreePort();
    CapturedLog log;
    auto options = createOptions(port);
    // Nothing is listening yet
    MQTTPublisher client(options, createLogger(log));
    client.start();
    for (int i = 0; i < 16; ++i){client.publish(createRecord(i));}
    // Both messages wait for a connection
    REQUIRE(waitFor([&]{return client.getStatistics().queuedBytes == 2*4096;}));
    REQUIRE_FALSE(client.isConnected());
    REQUIRE(client.getStatistics().messagesSent == 0);
    // The operator can see why nothing is flowing
    REQUIRE(waitFor([&]
            {
                return log.str().find("retrying in") != std::string::npos;
            }));

    Broker broker(directory.path, port);
    REQUIRE(waitFor([&]{return client.getStatistics().messagesConfirmed == 2;}));
    REQUIRE(client.getStatistics().messagesSent == 2);
    REQUIRE(client.getStatistics().queuedBytes == 0);

    // Lose the broker mid stream and come back
    broker.stop();
    REQUIRE(waitFor([&]{return !client.isConnected();}));
    for (int i = 16; i < 24; ++i){client.publish(createRecord(i));}
    REQUIRE(waitFor([&]{return client.getStatistics().queuedBytes == 4096;}));
    broker.start();
    REQUIRE(waitFor([&]{return client.getStatistics().messagesConfirmed == 3;}));
    REQUIRE(log.str().find("MQTT connection to") != std::string::npos);
    client.stop();
    REQUIRE(client.getStatistics().messagesDropped == 0);
}

TEST_CASE("USEEDLinkToMQTTBridge::MQTTPublisher caps the queue",
          "[mqttPublisher]")
{
    CapturedLog log;
    auto options = createOptions(getFreePort());
    options.setMaximumPayloadSize(1024);
    options.setMaximumQueuedBytes(2048);
    MQTTPublisher client(options, createLogger(log));
    client.start();
    for (int i = 0; i < 5; ++i){client.publish(createRecord(i, 1024));}
    REQUIRE(waitFor([&]
            {
                return client.getStatistics().messagesDropped == 3;
            }));
    auto statistics = client.getStatistics();
    REQUIRE(statistics.messagesSent == 0);
    REQUIRE(statistics.messagesDropped == 3);
    REQUIRE(statistics.recordsDropped == 3);
    REQUIRE(statistics.queuedBytes == 2048);
    REQUIRE(log.str().find("the queue is full") != std::string::npos);
    // Stopping with nothing to talk to doesn't hang
    const auto start = std::chrono::steady_clock::now();
    client.stop(std::chrono::milliseconds {100});
    REQUIRE(std::chrono::steady_clock::now() - start < std::chrono::seconds {3});
    REQUIRE(log.str().find("Stopping with 2 unacknowledged") != std::string::npos);
}

#ifdef OPENSSL_EXECUTABLE
TEST_CASE("USEEDLinkToMQTTBridge::MQTTPublisher with X.509 client certificates",
          "[mqttPublisher]")
{
    const TemporaryDirectory directory;
    const auto &d = directory.path;
    // A CA that signs the broker's and the device's certificates
    const std::string openssl{OPENSSL_EXECUTABLE};
    const std::string quiet{" > /dev/null 2>&1"};
    auto run = [&](const std::string &arguments)
    {
        REQUIRE(std::system((openssl + " " + arguments + quiet).c_str()) == 0);
    };
    auto path = [&](const std::string &name){return (d / name).string();};
    run("req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -days 1"
        " -subj /CN=TestCA -keyout " + path("ca.key") + " -out " + path("ca.pem"));
    for (const std::string name : {"server", "uuss-test"})
    {
        auto extension = name == "server" ?
            std::string {" -addext subjectAltName=IP:127.0.0.1"} : std::string {};
        run("req -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes"
            " -subj /CN=" + name + extension
          + " -keyout " + path(name + ".key") + " -out " + path(name + ".csr"));
        run("x509 -req -days 1 -copy_extensions copy -in " + path(name + ".csr")
          + " -CA " + path("ca.pem") + " -CAkey " + path("ca.key")
          + " -CAcreateserial -out " + path(name + ".pem"));
    }
    const auto port = getFreePort();
    const Broker broker(d, port,
                        "cafile " + path("ca.pem") + "\n"
                      + "certfile " + path("server.pem") + "\n"
                      + "keyfile " + path("server.key") + "\n"
                      + "require_certificate true\n"
                      + "use_identity_as_username true\n");
    auto options = createOptions(port);
    options.setCertificateAuthorityFile(d / "ca.pem");
    SECTION("Accepted with a client certificate")
    {
        options.setClientCertificate(d / "uuss-test.pem", d / "uuss-test.key");
        CapturedLog log;
        MQTTPublisher client(options, createLogger(log));
        client.start();
        REQUIRE(waitFor([&]{return client.isConnected();}));
        client.publish(createRecord(0));
        REQUIRE(waitFor([&]{return client.getStatistics().messagesConfirmed == 1;}));
        client.stop();
    }
    SECTION("Rejected without a client certificate")
    {
        CapturedLog log;
        MQTTPublisher client(options, createLogger(log));
        client.start();
        REQUIRE(waitFor([&]{return log.str().find("lost") != std::string::npos;}));
        REQUIRE_FALSE(client.isConnected());
        client.stop(std::chrono::milliseconds {0});
    }
}
#endif
#endif
