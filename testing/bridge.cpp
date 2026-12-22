#include <chrono>
#include <cstdint>
#include <memory>
#include <stdexcept>
#include <string>
#include <vector>
#include <spdlog/logger.h>
#include <spdlog/sinks/null_sink.h>
#include <catch2/catch_test_macros.hpp>
#include "uSEEDLinkToMQTTBridge/bridge.hpp"
#include "uSEEDLinkToMQTTBridge/bridgeOptions.hpp"
#include "uSEEDLinkToMQTTBridge/mqttPublisherOptions.hpp"
#include "uSEEDLinkToMQTTBridge/seedLinkClientOptions.hpp"
#include "testRecords.hpp"
#include "fakeSEEDLinkServer.hpp"
#include "mosquittoBroker.hpp"

using namespace USEEDLinkToMQTTBridge;

namespace
{
std::shared_ptr<spdlog::logger> createLogger()
{
    return std::make_shared<spdlog::logger>
           ("test", std::make_shared<spdlog::sinks::null_sink_mt> ());
}

BridgeOptions createOptions(const uint16_t seedLinkPort,
                            const uint16_t mqttPort)
{
    SEEDLinkClientOptions seedLink;
    seedLink.setHost("127.0.0.1");
    seedLink.setPort(seedLinkPort);
    seedLink.setNetworkReconnectDelayInSeconds(std::chrono::seconds {1});
    MQTTPublisherOptions mqtt;
    mqtt.setHost("127.0.0.1");
    mqtt.setPort(mqttPort);
    mqtt.setClientIdentifier("bridge-test");
    mqtt.setReconnectDelayInSeconds(std::chrono::seconds {1},
                                    std::chrono::seconds {1});
    mqtt.setMaximumBatchDelayInMilliseconds(std::chrono::milliseconds {100});
    BridgeOptions options;
    options.setSEEDLinkClientOptions(seedLink);
    options.setMQTTPublisherOptions(mqtt);
    return options;
}
}

#ifdef MOSQUITTO_BROKER
TEST_CASE("USEEDLinkToMQTTBridge::Bridge forwards SEEDLink records to MQTT",
          "[bridge]")
{
    const TemporaryDirectory directory;
    const auto mqttPort = getFreePort();
    const Broker broker(directory.path, mqttPort);
    std::vector<std::string> reference;
    std::string expected;
    for (int i = 0; i < 5; ++i)
    {
        reference.push_back(packMiniSEED(i, 2, 50, 512));
        expected += reference.back();
    }
    const FakeServer server(4, 2, reference);
    const auto options = createOptions(server.getPort(), mqttPort);
    Subscriber subscriber(mqttPort,
                          options.getMQTTPublisherOptions().getTopic());

    Bridge bridge(options, createLogger());
    REQUIRE_FALSE(bridge.isRunning());
    bridge.start();
    REQUIRE(bridge.isRunning());
    REQUIRE_THROWS_AS(bridge.start(), std::runtime_error);
    REQUIRE(waitFor([&]
            {
                return bridge.getStatistics().recordsReceived
                    == reference.size();
            }, std::chrono::seconds {10}));
    // stop() flushes the partial batch and waits for the acknowledgment
    bridge.stop();
    REQUIRE_FALSE(bridge.isRunning());
    REQUIRE(waitFor([&]
            {
                std::string received;
                for (const auto &payload : subscriber.getPayloads())
                {
                    received += payload;
                }
                return received == expected;
            }));
    const auto statistics = bridge.getStatistics();
    REQUIRE(statistics.recordsDropped == 0);
    REQUIRE(statistics.messagesConfirmed == statistics.messagesSent);
    // Stopping twice is harmless
    REQUIRE_NOTHROW(bridge.stop());
}
#endif

TEST_CASE("USEEDLinkToMQTTBridge::Bridge requires both options", "[bridge]")
{
    const BridgeOptions empty;
    REQUIRE_THROWS_AS(Bridge(empty, createLogger()), std::invalid_argument);
    auto seedLinkOnly = createOptions(18000, 1883);
    BridgeOptions noMQTT;
    noMQTT.setSEEDLinkClientOptions(seedLinkOnly.getSEEDLinkClientOptions());
    REQUIRE_THROWS_AS(Bridge(noMQTT, createLogger()), std::invalid_argument);
    BridgeOptions noSEEDLink;
    noSEEDLink.setMQTTPublisherOptions(seedLinkOnly.getMQTTPublisherOptions());
    REQUIRE_THROWS_AS(Bridge(noSEEDLink, createLogger()),
                      std::invalid_argument);
}

TEST_CASE("USEEDLinkToMQTTBridge::BridgeOptions queue length", "[bridge]")
{
    BridgeOptions options;
    REQUIRE(options.getMaximumQueueLengthInRecords() == 10000);
    options.setMaximumQueueLengthInRecords(5);
    REQUIRE(options.getMaximumQueueLengthInRecords() == 5);
    REQUIRE_THROWS_AS(options.setMaximumQueueLengthInRecords(0),
                      std::invalid_argument);
    const BridgeOptions copy{options};
    REQUIRE(copy.getMaximumQueueLengthInRecords() == 5);
}
