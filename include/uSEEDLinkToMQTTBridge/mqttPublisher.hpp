#ifndef USEEDLINK_TO_MQTT_BRIDGE_MQTT_PUBLISHER_HPP
#define USEEDLINK_TO_MQTT_BRIDGE_MQTT_PUBLISHER_HPP
#include <chrono>
#include <memory>
#include "uSEEDLinkToMQTTBridge/publisher.hpp"
namespace spdlog
{
 class logger;
}
namespace USEEDLinkToMQTTBridge
{
 class MQTTPublisherOptions;
 struct MiniSEEDRecord;
}
namespace USEEDLinkToMQTTBridge
{
/// @class MQTTPublisher "mqttPublisher.hpp"
/// @brief Batches miniSEED records and publishes them to an MQTT broker
///        such as AWS IoT Core.  Each message payload is one or more
///        concatenated miniSEED records.
/// @note Messages are held in memory only.  At QoS 1 they are resent after
///       a reconnect but are lost if this process exits before the broker
///       acknowledges them.
/// @copyright Ben Baker (University of Utah) distributed under the
///            MIT NO AI license.
class MQTTPublisher : public Publisher
{
public:
    /// @brief The default time \c stop() waits for acknowledgments.
    static constexpr std::chrono::seconds defaultDrainTime{5};

    /// @brief Constructor.
    /// @param[in] options  The publisher options.
    /// @param[in] logger   The logger.  If null then the spdlog default
    ///                     logger is used.
    /// @throws std::invalid_argument if the options are incomplete or
    ///         inconsistent - see \c MQTTPublisherOptions::validate().
    MQTTPublisher(const MQTTPublisherOptions &options,
                  std::shared_ptr<spdlog::logger> logger = nullptr);

    /// @brief Starts the network and batching threads.  The publisher keeps
    ///        trying to (re)connect until \c stop() is called.
    /// @throws std::runtime_error if the publisher is already running.
    void start() override;
    /// @brief Sends what is queued, waits up to \c defaultDrainTime for the
    ///        broker's acknowledgments, then disconnects.
    void stop() override;
    /// @brief Sends what is queued, waits up to the drain time for the
    ///        broker's acknowledgments, then disconnects.
    void stop(const std::chrono::milliseconds &drainTime);

    /// @brief Queues a record for publication.  This is thread safe and does
    ///        not block on the network so it can be called from the SEEDLink
    ///        callback.
    void publish(MiniSEEDRecord &&record) override;

    /// @result True indicates the publisher is connected to the broker.
    [[nodiscard]] bool isConnected() const noexcept override;
    /// @result The publisher's counters.  messagesConfirmed counts broker
    ///         acknowledgments at QoS 1 and socket writes at QoS 0.
    [[nodiscard]] Statistics getStatistics() const override;

    /// @brief Destructor.  Calls \c stop() if necessary.
    ~MQTTPublisher() override;

    MQTTPublisher() = delete;
    MQTTPublisher(const MQTTPublisher &) = delete;
    MQTTPublisher(MQTTPublisher &&) noexcept = delete;
    MQTTPublisher& operator=(const MQTTPublisher &) = delete;
    MQTTPublisher& operator=(MQTTPublisher &&) noexcept = delete;
private:
    class MQTTPublisherImpl;
    std::unique_ptr<MQTTPublisherImpl> pImpl;
};
}
#endif
