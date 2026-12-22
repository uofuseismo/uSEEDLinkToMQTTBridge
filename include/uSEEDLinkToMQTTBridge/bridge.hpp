#ifndef USEEDLINK_TO_MQTT_BRIDGE_BRIDGE_HPP
#define USEEDLINK_TO_MQTT_BRIDGE_BRIDGE_HPP
#include <memory>
#include "uSEEDLinkToMQTTBridge/publisher.hpp"
namespace spdlog
{
 class logger;
}
namespace USEEDLinkToMQTTBridge
{
 class BridgeOptions;
 class SEEDLinkClientOptions;
}

namespace USEEDLinkToMQTTBridge
{

/// @class Bridge bridge.hpp
/// @brief This is the bridge that manages the SEEDLink client and the
///        publisher (e.g., MQTT).  Every record the SEEDLink client receives
///        is handed to the publisher.
/// @copyright Ben Baker (University of Utah) distributed under the
///            MIT NO AI license.
class Bridge
{
public:
    /// @brief Creates a bridge from SEEDLink to an MQTT broker.
    /// @param[in] options  The bridge options.  Both the SEEDLink client and
    ///                     MQTT publisher options must be set.
    /// @param[in] logger   The logger.  If null then the spdlog default
    ///                     logger is used.
    /// @throws std::invalid_argument if the options are incomplete.
    explicit Bridge(const BridgeOptions &options,
                    const std::shared_ptr<spdlog::logger> &logger = nullptr);
    /// @brief Creates a bridge from SEEDLink to the given publisher.
    /// @param[in] seedLinkClientOptions  The SEEDLink client options.
    /// @param[in] publisher  The publisher.  The bridge takes ownership.
    /// @param[in] logger     The logger.
    /// @throws std::invalid_argument if the publisher is null.
    Bridge(const SEEDLinkClientOptions &seedLinkClientOptions,
           std::unique_ptr<Publisher> &&publisher,
           std::shared_ptr<spdlog::logger> logger = nullptr);

    /// @brief Starts the publisher then the SEEDLink client.
    /// @throws std::runtime_error if the bridge is already running.
    void start();
    /// @result False indicates the bridge was not started, was stopped, or
    ///         the SEEDLink acquisition thread exited (e.g., on an
    ///         unrecoverable error).  The caller should then call \c stop()
    ///         and, typically, exit so a supervisor can restart it.
    [[nodiscard]] bool isRunning() const;
    /// @brief Stops the SEEDLink client then flushes and stops the publisher.
    /// @throws Rethrows the error that ended the SEEDLink acquisition thread,
    ///         if any, after the publisher has been stopped.
    void stop();

    /// @result The publisher's counters.
    [[nodiscard]] Publisher::Statistics getStatistics() const;

    /// @brief Destructor.  Stops the bridge if necessary.
    ~Bridge();

    Bridge() = delete;
    Bridge(const Bridge &) = delete;
    Bridge(Bridge &&) noexcept = delete;
    Bridge& operator=(const Bridge &) = delete;
    Bridge& operator=(Bridge &&) noexcept = delete;
private:
    class BridgeImpl;
    std::unique_ptr<BridgeImpl> pImpl;
};

}
#endif
