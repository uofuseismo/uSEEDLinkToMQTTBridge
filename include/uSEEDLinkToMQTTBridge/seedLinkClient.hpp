#ifndef USEED_LINK_TO_MQTT_BRIDGE_SEED_LINK_CLIENT_HPP
#define USEED_LINK_TO_MQTT_BRIDGE_SEED_LINK_CLIENT_HPP
#include <memory>
#include <functional>
#include <future>
namespace spdlog
{
 class logger;
}
namespace USEEDLinkToMQTTBridge
{
 class SEEDLinkClientOptions;
 struct MiniSEEDRecord;
}
namespace USEEDLinkToMQTTBridge
{
/// @class SEEDLinkClient
/// @brief The SEEDLink client is a long-running thread that scrapes data
///        from the SEEDLink server and propagates those packets to the
///        next phase of processing.
/// @copyright Ben Baker (University of Utah) distributed under the
///            MIT NO AI license.
class SEEDLinkClient
{
public:
    /// @brief Constructor.
    /// @param[in] getRecordCallback  The callback function that allows for the
    ///                               propagation of miniSEED records to the
    ///                               next phase of processing.
    /// @param[in] options  Options that influence the behavior of the SEEDLink
    ///                     client.
    /// @param[in] logger   The logger.  If this is null then a console logger
    ///                     will be used.
    /// @note The state file advances after the callback returns, even if the
    ///       callback throws.  To not lose data on a restart the callback
    ///       should durably store the record before returning.
    SEEDLinkClient(const std::function<void (MiniSEEDRecord &&)> &getRecordCallback,
                   const SEEDLinkClientOptions &options,
                   std::shared_ptr<spdlog::logger> logger);

    /// @result True indicates the client is initialized.
    [[nodiscard]] bool isInitialized() const noexcept;
    /// @brief Starts the acquisition.
    /// @result A future that carries any exception from the acquisition thread.
    /// @note Call \c stop() and wait on this future prior to destroying
    ///       this class.
    [[nodiscard]] std::future<void> start();
    /// @brief Stops the acquisition.
    void stop();

    /// @brief Destructor.
    ~SEEDLinkClient();

    SEEDLinkClient() = delete;
    SEEDLinkClient(const SEEDLinkClient &) = delete;
    SEEDLinkClient(SEEDLinkClient &&) noexcept = delete;
    SEEDLinkClient& operator=(const SEEDLinkClient &) = delete;
    SEEDLinkClient& operator=(SEEDLinkClient &&) noexcept = delete;
private:
    class SEEDLinkClientImpl;
    std::unique_ptr<SEEDLinkClientImpl> pImpl;
};
}
#endif
