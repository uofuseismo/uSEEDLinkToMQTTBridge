#ifndef USEEDLINK_TO_MQTT_BRIDGE_BRIDGE_OPTIONS_HPP
#define USEEDLINK_TO_MQTT_BRIDGE_BRIDGE_OPTIONS_HPP
#include <cstdint>
#include <memory>

namespace USEEDLinkToMQTTBridge
{
 class MQTTPublisherOptions;
 class SEEDLinkClientOptions;
}

namespace USEEDLinkToMQTTBridge
{

/// @class BridgeOptions bridgeOptions.hpp
/// @brief The options for the bridge - i.e., the SEEDLink client and
///        MQTT publisher options.
/// @copyright Ben Baker (University of Utah) distributed under the
///            MIT NO AI license.
class BridgeOptions
{
public:
    /// @brief Constructor.
    BridgeOptions();
    /// @brief Copy constructor.
    BridgeOptions(const BridgeOptions &options);
    /// @brief Move constructor.
    BridgeOptions(BridgeOptions &&options) noexcept;
    
    /// @brief Sets the MQTT publisher options.
    /// @throws std::invalid_argument if the options are incomplete - see
    ///         \c MQTTPublisherOptions::validate().
    void setMQTTPublisherOptions(const MQTTPublisherOptions &options);
    /// @result The MQTT publisher options.
    /// @throws std::runtime_error if they were not set.
    [[nodiscard]] MQTTPublisherOptions getMQTTPublisherOptions() const;
    /// @result True indicates that the MQTT publisher options were set.
    [[nodiscard]] bool hasMQTTPublisherOptions() const noexcept;

    /// @brief Sets the SEEDLink client options.
    void setSEEDLinkClientOptions(const SEEDLinkClientOptions &options);
    /// @result The SEEDLink client options.
    /// @throws std::runtime_error if they were not set.
    [[nodiscard]] SEEDLinkClientOptions getSEEDLinkClientOptions() const;
    /// @result True indicates that the SEEDLink client options were set.
    [[nodiscard]] bool hasSEEDLinkClientOptions() const noexcept;

    /// @brief Sets the maximum number of records that may wait between the
    ///        SEEDLink client and the MQTT publisher.  When the queue is full
    ///        the oldest records are purged to make room.
    /// @throws std::invalid_argument if this is not positive.
    void setMaximumQueueLengthInRecords(int length);
    /// @result The maximum queue length.  By default this is 10000.
    [[nodiscard]] int getMaximumQueueLengthInRecords() const noexcept;

    /// @brief Destructor.
    ~BridgeOptions();
    /// @brief Copy assignment.
    BridgeOptions& operator=(const BridgeOptions &options);
    /// @brief Move assignment.
    BridgeOptions& operator=(BridgeOptions &&options) noexcept;
private:
    class BridgeOptionsImpl;
    std::unique_ptr<BridgeOptionsImpl> pImpl;
};

}
#endif
