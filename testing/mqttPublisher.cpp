#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>
#include <spdlog/logger.h>
#include <spdlog/sinks/callback_sink.h>
#include <catch2/catch_test_macros.hpp>
#include <catch2/matchers/catch_matchers.hpp>
#include <catch2/generators/catch_generators.hpp>
#include "uSEEDLinkToMQTTBridge/miniSEEDRecord.hpp"
#include "uSEEDLinkToMQTTBridge/mqttPublisher.hpp"
#include "uSEEDLinkToMQTTBridge/mqttPublisherOptions.hpp"
#include "testRecords.hpp"
#include "mosquittoBroker.hpp"

using namespace USEEDLinkToMQTTBridge;

namespace
{


/// A real miniSEED record of about the given size: miniSEED 2 for power of
/// two sizes (exact) and a small miniSEED 3 record otherwise.
MiniSEEDRecord createRecord(const int index, const size_t size = 512,
                            const std::string &server = "127.0.0.1:18000")
{
    std::string packed;
    if (size >= 128 && (size & (size - 1)) == 0)
    {
        packed = packMiniSEED(index, 2, 50, static_cast<int> (size));
    }
    else
    {
        packed = packMiniSEED(index, 3, 10, 512);
    }
    return MiniSEEDRecord{server,
                          std::vector<char> (packed.begin(), packed.end()),
                          static_cast<uint64_t> (index)};
}

std::string concatenate(const std::vector<MiniSEEDRecord> &records)
{
    std::string result;
    for (const auto &record : records)
    {
        result.append(record.getData().begin(), record.getData().end());
    }
    return result;
}

MQTTPublisherOptions createOptions(const uint16_t port)
{
    MQTTPublisherOptions options;
    options.setHost("127.0.0.1");
    options.setPort(port);
    options.setClientIdentifier("uuss-test");
    options.setReconnectDelayInSeconds(std::chrono::seconds {1},
                              std::chrono::seconds {1});
    options.setMaximumBatchDelayInMilliseconds(std::chrono::milliseconds {100});
    // The broker tests count 8 x 512 byte records per message
    options.setMaximumPayloadSizeInBytes(4096);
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
             == MQTTPublisherOptions::ProtocolVersion::V5);
        REQUIRE(options.getQualityOfService()
             == MQTTPublisherOptions::QualityOfService::AtLeastOnce);
        REQUIRE(options.getKeepAliveInSeconds() == std::chrono::seconds {60});
        REQUIRE(options.getMaximumPayloadSizeInBytes() == 5120);
        REQUIRE(options.getTopicPrefix() == "mseed-packets");
        REQUIRE(options.getMaximumBatchDelayInMilliseconds() == std::chrono::seconds {1});
        REQUIRE(options.getMaximumQueueSizeInBytes() == 64*1024*1024);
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
        REQUIRE_THROWS(options.setKeepAliveInSeconds(std::chrono::seconds {1}));
        REQUIRE_THROWS(options.setReconnectDelayInSeconds(std::chrono::seconds {0},
                                                 std::chrono::seconds {1}));
        REQUIRE_THROWS(options.setReconnectDelayInSeconds(std::chrono::seconds {5},
                                                 std::chrono::seconds {1}));
        REQUIRE_THROWS(options.setMaximumPayloadSizeInBytes(0));
        REQUIRE_THROWS(options.setMaximumQueueSizeInBytes(0));
        REQUIRE_THROWS(options.setMaximumMessagesInFlight(0));
        REQUIRE_THROWS(options.setMaximumBatchDelayInMilliseconds(std::chrono::milliseconds {-1}));
        REQUIRE_THROWS(options.setCertificateAuthorityFile("doesNotExist.pem"));
        REQUIRE_THROWS(options.setCertificateAuthorityPath("doesNotExist"));
        REQUIRE_THROWS(options.setClientCertificate("doesNotExist.pem",
                                                    "doesNotExist.key"));
    }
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
                           "host=relay-a.example.org\n"
                           "port=8884\n"
                           "clientIdentifier=uuss-rm106\n"
                           "userName=someone\n"
                           "password=secret\n"
                           "protocolVersion=3.1.1\n"
                           "keepAliveInSeconds=30\n"
                           "reconnectDelayInSeconds=2\n"
                           "maximumReconnectDelayInSeconds=20\n"
                           "certificateAuthorityPath=" + directory.path.string() + "\n"
                           "useOSCertificates=true\n"
                           "certificateFile=" + certificate.string() + "\n"
                           "keyFile=" + key.string() + "\n"
                           "topic=seismic/uuss\n"
                           "qos=0\n"
                           "maximumMessagesInFlight=5\n"
                           "maximumPayloadSizeInBytes=8192\n"
                           "maximumBatchDelayInMilliseconds=250\n"
                           "maximumQueueSizeInBytes=1000000\n");
        auto options = MQTTPublisherOptions::fromInitializationFile(
                           iniFile, "MQTT", logger);
        REQUIRE(options.getHost() == "relay-a.example.org");
        REQUIRE(options.getPort() == 8884);
        REQUIRE(options.getClientIdentifier() == "uuss-rm106");
        REQUIRE(options.getUserName() == "someone");
        REQUIRE(options.getPassword() == "secret");
        REQUIRE(options.getProtocolVersion()
             == MQTTPublisherOptions::ProtocolVersion::V311);
        REQUIRE(options.getKeepAliveInSeconds() == std::chrono::seconds {30});
        REQUIRE(options.getReconnectDelayInSeconds() == std::chrono::seconds {2});
        REQUIRE(options.getMaximumReconnectDelayInSeconds() == std::chrono::seconds {20});
        REQUIRE(options.getCertificateAuthorityPath() == directory.path);
        REQUIRE(options.useOSCertificates());
        REQUIRE(options.getCertificateFile() == certificate);
        REQUIRE(options.getKeyFile() == key);
        REQUIRE(options.useTLS());
        REQUIRE(options.getTopic() == "seismic/uuss");
        REQUIRE(options.getQualityOfService()
             == MQTTPublisherOptions::QualityOfService::AtMostOnce);
        REQUIRE(options.getMaximumMessagesInFlight() == 5);
        REQUIRE(options.getMaximumPayloadSizeInBytes() == 8192);
        REQUIRE(options.getMaximumBatchDelayInMilliseconds() == std::chrono::milliseconds {250});
        REQUIRE(options.getMaximumQueueSizeInBytes() == 1000000);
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
        REQUIRE(options.getMaximumPayloadSizeInBytes() == 5120);
        REQUIRE(log.str().find("Bridge.qualityOfService") != std::string::npos);
    }
    SECTION("Client certificate with relative paths")
    {
        const auto ca = directory.path / "relay-ca.pem";
        writeFile(ca, "ca");
        writeFile(iniFile, "[MQTT]\n"
                           "host=relay-a.example.org\n"
                           "clientIdentifier=aggnode-uvu-01\n"
                           // Relative to the ini file - not the cwd
                           "certificateAuthorityFile=relay-ca.pem\n"
                           "certificateFile=device.pem\n"
                           "keyFile=./device.key\n");
        REQUIRE(std::filesystem::current_path() != directory.path);
        auto options = MQTTPublisherOptions::fromInitializationFile(
                           iniFile, "MQTT", logger);
        REQUIRE(options.getCertificateFile()
             == std::filesystem::absolute(certificate).lexically_normal());
        REQUIRE(options.getKeyFile()
             == std::filesystem::absolute(key).lexically_normal());
        REQUIRE(options.getCertificateAuthorityFile()
             == std::filesystem::absolute(ca).lexically_normal());
        REQUIRE(options.useTLS());
        REQUIRE(options.getPort() == 8883);
        REQUIRE(options.getTopic() == "mseed-packets/aggnode-uvu-01");
        REQUIRE(options.getMaximumPayloadSizeInBytes() == 5120);
        REQUIRE(options.getQualityOfService()
             == MQTTPublisherOptions::QualityOfService::AtLeastOnce);
        REQUIRE(log.str().empty());
    }
    SECTION("Renamed keys")
    {
        for (const auto &[oldKey, newKey] :
                 std::vector<std::pair<std::string, std::string>> {
                     {"keepAlive", "keepAliveInSeconds"},
                     {"reconnectDelay", "reconnectDelayInSeconds"},
                     {"maximumReconnectDelay",
                      "maximumReconnectDelayInSeconds"},
                     {"maximumPayloadSize", "maximumPayloadSizeInBytes"},
                     {"maximumBatchDelayMilliseconds",
                      "maximumBatchDelayInMilliseconds"},
                     {"maximumQueuedBytes", "maximumQueueSizeInBytes"}})
        {
            CAPTURE(oldKey);
            writeFile(iniFile, "[MQTT]\nhost=localhost\nclientIdentifier=abc\n"
                               + oldKey + "=10\n");
            REQUIRE_THROWS_WITH(
                MQTTPublisherOptions::fromInitializationFile(iniFile, "MQTT",
                                                             logger),
                "MQTT." + oldKey + " was renamed MQTT." + newKey);
        }
    }
    SECTION("Invalid")
    {
        for (const std::string &body : std::vector<std::string> {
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
    SECTION("MQTT 5 properties describe each message")
    {
        std::vector<MiniSEEDRecord> records;
        for (int i = 0; i < 30; ++i){records.push_back(createRecord(100 + i));}
        for (auto record : records){client.publish(std::move(record));}
        REQUIRE(waitFor([&]{return subscriber.getMessages().size() == 4;}));
        client.stop();
        const auto messages = subscriber.getMessages();
        const auto session = messages.at(0).userProperties.at("session");
        REQUIRE(session.size() == 32);
        size_t recordIndex{0};
        for (size_t i = 0; i < messages.size(); ++i)
        {
            CAPTURE(i);
            const auto &message = messages[i];
            REQUIRE(message.contentType == "application/vnd.fdsn.mseed");
            REQUIRE(message.userProperties.at("session") == session);
            REQUIRE(message.userProperties.at("message")
                 == std::to_string(i + 1));
            REQUIRE(message.userProperties.at("records-dropped") == "0");
            REQUIRE(message.userProperties.at("seedlink-server")
                 == "127.0.0.1:18000");
            // One sequence number per record, in payload order
            std::string expected;
            const auto nRecords = message.payload.size()/512;
            for (size_t j = 0; j < nRecords; ++j)
            {
                if (!expected.empty()){expected.push_back(',');}
                expected.append(std::to_string(
                    records.at(recordIndex).getSequenceNumber()));
                ++recordIndex;
            }
            REQUIRE(message.userProperties.at("seedlink-sequences")
                 == expected);
        }
        REQUIRE(recordIndex == records.size());
    }
    SECTION("A different SEEDLink server starts a new message")
    {
        auto first = createRecord(1);
        auto second = createRecord(2, 512, "127.0.0.1:18001");
        // stop() only drains for a few seconds, so connect first
        REQUIRE(waitFor([&]{return client.isConnected();}));
        client.publish(std::move(first));
        client.publish(std::move(second));
        client.stop();
        REQUIRE(waitFor([&]{return subscriber.getMessages().size() == 2;}));
        const auto messages = subscriber.getMessages();
        REQUIRE(messages.at(0).userProperties.at("seedlink-server")
             == "127.0.0.1:18000");
        REQUIRE(messages.at(0).userProperties.at("seedlink-sequences") == "1");
        REQUIRE(messages.at(1).userProperties.at("seedlink-server")
             == "127.0.0.1:18001");
        REQUIRE(messages.at(1).userProperties.at("message") == "2");
    }
    SECTION("MQTT 3.1.1 sends the payload without properties")
    {
        client.stop();
        auto options311 = createOptions(port);
        options311.setClientIdentifier("mqtt311");
        options311.setTopic(options.getTopic());
        options311.setQualityOfService(
            static_cast<MQTTPublisherOptions::QualityOfService> (qos));
        options311.setProtocolVersion(
            MQTTPublisherOptions::ProtocolVersion::V311);
        MQTTPublisher client311(options311, createLogger(log));
        client311.start();
        REQUIRE(waitFor([&]{return client311.isConnected();}));
        auto record = createRecord(7, 100);
        const std::string expected(record.getData().begin(), record.getData().end());
        client311.publish(std::move(record));
        client311.stop();
        REQUIRE(waitFor([&]{return subscriber.getMessages().size() == 1;}));
        const auto message = subscriber.getMessages().at(0);
        REQUIRE(message.payload == expected);
        REQUIRE(message.userProperties.empty());
        REQUIRE(message.contentType.empty());
    }
    SECTION("stop() sends the partial batch")
    {
        auto record = createRecord(0, 100);
        const std::string expected(record.getData().begin(), record.getData().end());
        client.publish(std::move(record));
        // stop() sends the partial batch and waits for the acknowledgment
        client.stop();
        REQUIRE(waitFor([&]{return subscriber.getPayloads().size() == 1;}));
        REQUIRE(subscriber.getPayloads().at(0) == expected);
        REQUIRE(client.getStatistics().messagesConfirmed == 1);
        REQUIRE_FALSE(client.isConnected());
    }
    SECTION("A partial batch is sent after the batch delay")
    {
        auto record = createRecord(0, 100);
        const std::string expected(record.getData().begin(), record.getData().end());
        client.publish(std::move(record));
        REQUIRE(waitFor([&]{return subscriber.getPayloads().size() == 1;},
                        std::chrono::seconds {2}));
        REQUIRE(subscriber.getPayloads().at(0) == expected);
    }
    SECTION("A large record is sent by itself")
    {
        std::vector<MiniSEEDRecord> records{createRecord(0),
                                            createRecord(1, 16384),
                                            createRecord(2)};
        for (auto record : records){client.publish(std::move(record));}
        REQUIRE(waitFor([&]{return subscriber.getPayloads().size() == 3;}));
        auto payloads = subscriber.getPayloads();
        REQUIRE(payloads.at(0).size() == 512);
        REQUIRE(payloads.at(1).size() == 16384);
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
    options.setMaximumPayloadSizeInBytes(1024);
    options.setMaximumQueueSizeInBytes(2048);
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
    REQUIRE(log.str().find("purging the oldest") != std::string::npos);
    // Stopping with nothing to talk to doesn't hang
    const auto start = std::chrono::steady_clock::now();
    client.stop(std::chrono::milliseconds {100});
    REQUIRE(std::chrono::steady_clock::now() - start < std::chrono::seconds {3});
    REQUIRE(log.str().find("Stopping with 2 unacknowledged") != std::string::npos);
}

#ifdef MOSQUITTO_BROKER
TEST_CASE("USEEDLinkToMQTTBridge::MQTTPublisher keeps the newest messages",
          "[mqttPublisher]")
{
    const TemporaryDirectory directory;
    const auto port = getFreePort();
    CapturedLog log;
    auto options = createOptions(port);
    options.setMaximumPayloadSizeInBytes(1024);
    options.setMaximumQueueSizeInBytes(2048);
    // Long enough that the subscriber is ready before the publisher retries
    options.setReconnectDelayInSeconds(std::chrono::seconds {3},
                                       std::chrono::seconds {3});
    MQTTPublisher client(options, createLogger(log));
    client.start();
    std::vector<MiniSEEDRecord> records;
    for (int i = 0; i < 5; ++i){records.push_back(createRecord(i, 1024));}
    for (auto record : records){client.publish(std::move(record));}
    // e.g., the bridge's queue purged some
    client.reportDroppedRecords(4);
    REQUIRE(waitFor([&]
            {
                return client.getStatistics().messagesDropped == 3;
            }));
    REQUIRE(client.getStatistics().recordsReceived == 9);
    REQUIRE(client.getStatistics().recordsDropped == 7);

    const Broker broker(directory.path, port);
    const Subscriber subscriber(port, options.getTopic());
    REQUIRE(waitFor([&]{return subscriber.getMessages().size() == 2;}));
    const auto messages = subscriber.getMessages();
    for (size_t i = 0; i < messages.size(); ++i)
    {
        const auto &data = records.at(3 + i).getData();
        REQUIRE(messages[i].payload == std::string(data.begin(), data.end()));
        REQUIRE(messages[i].userProperties.at("records-dropped") == "7");
    }
}
#endif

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
