#ifndef USEEDLINK_TO_MQTT_BRIDGE_MQTT_SESSION_HPP
#define USEEDLINK_TO_MQTT_BRIDGE_MQTT_SESSION_HPP
// Internal: not installed.  MQTTPublisher translates its options into
// MQTTSessionSettings.
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <memory>
#include <string>
#include "uSEEDLinkToMQTTBridge/mqttPublisher.hpp"
namespace spdlog
{
 class logger;
}
namespace USEEDLinkToMQTTBridge
{
 struct MiniSEEDRecord;
}
namespace USEEDLinkToMQTTBridge
{

/// @brief Everything an MQTT session needs.  Endpoint options classes are
///        responsible for validating and defaulting these.
struct MQTTSessionSettings
{
    // Connection
    std::string host;
    int port{8883};
    std::string clientIdentifier;
    std::string userName;
    std::string password;
    bool useMQTT5{true};
    std::chrono::seconds keepAliveInSeconds{60};
    std::chrono::seconds reconnectDelayInSeconds{1};
    std::chrono::seconds maximumReconnectDelayInSeconds{60};
    // TLS
    bool useTLS{false};
    bool useOSCertificates{false};
    std::filesystem::path certificateAuthorityFile;
    std::filesystem::path certificateAuthorityPath;
    std::filesystem::path certificateFile;
    std::filesystem::path keyFile;
    // Delivery
    std::string topic;
    int qualityOfService{1};
    int maximumMessagesInFlight{20};
    // Batching
    int maximumPayloadSizeInBytes{5120};
    std::chrono::milliseconds maximumBatchDelayInMilliseconds{1000};
    int64_t maximumQueueSizeInBytes{64LL*1024*1024};
};

/// @class MQTTSession "mqttSession.hpp"
/// @brief Batches miniSEED records into messages and publishes them to one
///        MQTT broker, reconnecting with backoff until stopped.  With MQTT 5
///        each message carries user properties describing its contents - see
///        docs/message-format.md.
class MQTTSession
{
public:
    /// The MQTT 5 content type of each message.
    static constexpr const char *contentType{"application/vnd.fdsn.mseed"};

    /// @throws std::invalid_argument if the settings are inconsistent.
    MQTTSession(const MQTTSessionSettings &settings,
                std::shared_ptr<spdlog::logger> logger);
    /// @brief Starts the network and batching threads.
    void start();
    /// @brief Sends what is queued, waits up to the drain time for
    ///        acknowledgments, then disconnects.
    void stop(const std::chrono::milliseconds &drainTime);
    /// @brief Queues a record.  Thread safe and does not block on the network.
    void add(MiniSEEDRecord &&record);
    /// @brief Counts records dropped before they reached \c add().
    void reportDroppedRecords(uint64_t nRecords);
    [[nodiscard]] bool isConnected() const noexcept;
    [[nodiscard]] MQTTPublisher::Statistics getStatistics() const;
    /// @result The random identifier of this session that is sent with
    ///         every message.
    [[nodiscard]] std::string getSessionIdentifier() const;
    ~MQTTSession();

    MQTTSession(const MQTTSession &) = delete;
    MQTTSession(MQTTSession &&) noexcept = delete;
    MQTTSession& operator=(const MQTTSession &) = delete;
    MQTTSession& operator=(MQTTSession &&) noexcept = delete;
private:
    class MQTTSessionImpl;
    std::unique_ptr<MQTTSessionImpl> pImpl;
};

}
#endif
