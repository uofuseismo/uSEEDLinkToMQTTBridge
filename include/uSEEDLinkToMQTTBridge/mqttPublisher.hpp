#ifndef USEEDLINK_TO_MQTT_BRIDGE_MQTT_PUBLISHER_HPP
#define USEEDLINK_TO_MQTT_BRIDGE_MQTT_PUBLISHER_HPP
#include <chrono>
#include <cstdint>
#include <memory>
namespace spdlog
{
 class logger;
}
namespace USEEDLinkToMQTTBridge
{
 class MQTTPublisherOptions;
 class MiniSEEDRecord;
}
namespace USEEDLinkToMQTTBridge
{
/// @class MQTTPublisher "mqttPublisher.hpp"
/// @brief Batches miniSEED records and publishes them to an MQTT broker
///        (relay).  Each message payload is one or more
///        concatenated miniSEED records.
/// @note Messages are held in memory only.  At QoS 1 they are resent after
///       a reconnect but are lost if this process exits before the broker
///       acknowledges them.
/// @copyright Ben Baker (University of Utah) distributed under the
///            MIT NO AI license.
class MQTTPublisher
{
public:
    /// @brief Counters describing the publisher's activity.
    struct Statistics
    {
        uint64_t recordsReceived{0};   /*!< Records given to \c publish(). */
        uint64_t recordsDropped{0};    /*!< Records discarded - e.g., the
                                            queue was full. */
        uint64_t messagesSent{0};      /*!< Messages handed to libmosquitto. */
        uint64_t messagesConfirmed{0}; /*!< Messages the broker acknowledged
                                            (QoS 1) or that were written to
                                            the socket (QoS 0). */
        uint64_t messagesDropped{0};   /*!< Messages discarded. */
        int64_t queuedBytes{0};        /*!< Bytes awaiting acknowledgment. */
    };

    /// @brief The default time \c stop() waits for acknowledgments.
    static constexpr std::chrono::seconds defaultDrainTimeInSeconds{5};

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
    void start();
    /// @brief Sends what is queued, waits up to \c defaultDrainTimeInSeconds for the
    ///        broker's acknowledgments, then disconnects.
    void stop();
    /// @brief Sends what is queued, waits up to the drain time for the
    ///        broker's acknowledgments, then disconnects.
    void stop(const std::chrono::milliseconds &drainTime);

    /// @brief Queues a record for publication.  This is thread safe and does
    ///        not block on the network so it can be called from the SEEDLink
    ///        callback.
    void publish(MiniSEEDRecord &&record);
    /// @brief Counts records that were dropped before reaching
    ///        \c publish() (e.g., purged from the bridge's queue) so they
    ///        appear in the statistics and the records-dropped property.
    void reportDroppedRecords(uint64_t nRecords);

    /// @result True indicates the publisher is connected to the broker.
    [[nodiscard]] bool isConnected() const noexcept;
    /// @result The publisher's counters.  messagesConfirmed counts broker
    ///         acknowledgments at QoS 1 and socket writes at QoS 0.
    [[nodiscard]] Statistics getStatistics() const;

    /// @brief Destructor.  Calls \c stop() if necessary.
    ~MQTTPublisher();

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
