#ifndef USEEDLINK_TO_MQTT_BRIDGE_PUBLISHER_HPP
#define USEEDLINK_TO_MQTT_BRIDGE_PUBLISHER_HPP
#include <cstdint>
namespace USEEDLinkToMQTTBridge
{
 struct MiniSEEDRecord;
}
namespace USEEDLinkToMQTTBridge
{
/// @class Publisher "publisher.hpp"
/// @brief Sends miniSEED records off this machine.  The bridge only depends
///        on this interface so the transport (e.g., MQTT) can be swapped or
///        faked in tests.
/// @copyright Ben Baker (University of Utah) distributed under the
///            MIT NO AI license.
class Publisher
{
public:
    /// @brief Counters describing the publisher's activity.
    struct Statistics
    {
        uint64_t recordsReceived{0};   /*!< Records given to \c publish(). */
        uint64_t recordsDropped{0};    /*!< Records discarded - e.g., the
                                            queue was full. */
        uint64_t messagesSent{0};      /*!< Messages handed to the transport. */
        uint64_t messagesConfirmed{0}; /*!< Messages the destination
                                            acknowledged (or, for
                                            fire-and-forget, that were
                                            written to the network). */
        uint64_t messagesDropped{0};   /*!< Messages discarded. */
        int64_t queuedBytes{0};        /*!< Bytes awaiting acknowledgment. */
    };
public:
    /// @brief Starts publishing.
    virtual void start() = 0;
    /// @brief Sends what can be sent and stops publishing.
    virtual void stop() = 0;
    /// @brief Queues a record for publication.  Implementations must be
    ///        thread safe and must not block on the network so this can be
    ///        called from the SEEDLink callback.
    virtual void publish(MiniSEEDRecord &&record) = 0;
    /// @result True indicates the publisher is connected to its destination.
    [[nodiscard]] virtual bool isConnected() const noexcept = 0;
    /// @result The publisher's counters.
    [[nodiscard]] virtual Statistics getStatistics() const = 0;
    /// @brief Destructor.
    virtual ~Publisher();

    Publisher(const Publisher &) = delete;
    Publisher(Publisher &&) noexcept = delete;
    Publisher& operator=(const Publisher &) = delete;
    Publisher& operator=(Publisher &&) noexcept = delete;
protected:
    Publisher() = default;
};
}
#endif
