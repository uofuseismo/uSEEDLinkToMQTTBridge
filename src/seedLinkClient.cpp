#include <algorithm>
#include <atomic>
#include <chrono>
#include <filesystem>
#include <functional>
#include <future>
#include <memory>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>
#ifndef NDEBUG
#include <cassert>
#endif
#include <libslink.h>
#include <spdlog/spdlog.h>
#include <spdlog/sinks/stdout_color_sinks.h>
#include "uSEEDLinkToMQTTBridge/miniSEEDRecord.hpp"
#include "uSEEDLinkToMQTTBridge/seedLinkClient.hpp"
#include "uSEEDLinkToMQTTBridge/seedLinkClientOptions.hpp"
#include "uSEEDLinkToMQTTBridge/streamSelector.hpp"
#include "uSEEDLinkToMQTTBridge/version.hpp"

namespace
{

/// Logger for seedlink
std::shared_ptr<spdlog::logger> mGlobalLogger{nullptr};
void seedLinkToSPDLOG(const char *message)
{
    if (mGlobalLogger && message)
    {
        SPDLOG_LOGGER_INFO(mGlobalLogger, "SEEDLink message: {}", message);
    }
}

void seedLinkDiagnosticsToSPDLOG(const char *message)
{
    if (mGlobalLogger && message)
    {
        // libslink sends its errors here with an "error: " prefix
        const std::string_view text{message};
        if (text.starts_with("error: "))
        {
            SPDLOG_LOGGER_WARN(mGlobalLogger, "SEEDLink message: {}", text);
        }
        else
        {
            SPDLOG_LOGGER_DEBUG(mGlobalLogger, "SEEDLink message: {}", text);
        }
    }
}

}

using namespace USEEDLinkToMQTTBridge;

class SEEDLinkClient::SEEDLinkClientImpl
{
public:
    explicit SEEDLinkClientImpl(
        const std::function<void (MiniSEEDRecord &&)> &callback,
        const SEEDLinkClientOptions &options,
        std::shared_ptr<spdlog::logger> logger) :
        mAddRecordCallback(callback),
        mLogger(logger),
        mOptions(options)
    {
        if (mLogger == nullptr)
        {
            mLogger = spdlog::get("seedLinkConsole");
            if (mLogger == nullptr)
            {
                mLogger = spdlog::stdout_color_mt("seedLinkConsole");
            }
        }
        mGlobalLogger = mLogger;
        initialize(options);
    }
    /// Destructor
    ~SEEDLinkClientImpl()
    {
        stop();
        disconnect();
        mGlobalLogger = nullptr;
    }
    /// Terminate the SEED link client connection
    void disconnect()
    {
        if (mSEEDLinkConnection != nullptr)
        {
            if (mSEEDLinkConnection->link != -1)
            {
                SPDLOG_LOGGER_DEBUG(mLogger, "Disconnecting SEEDLink...");
                sl_disconnect(mSEEDLinkConnection);
            }
            // Don't resurrect a state file that was purged on stop
            if (mUseStateFile && !mDeleteStateFileOnStop)
            {
                SPDLOG_LOGGER_DEBUG(mLogger,
                                    "Saving state prior to disconnect...");
                sl_savestate(mSEEDLinkConnection, mStateFile.c_str());
            }
            SPDLOG_LOGGER_DEBUG(mLogger, "Freeing SEEDLink structure...");
            sl_freeslcd(mSEEDLinkConnection);
            mSEEDLinkConnection = nullptr;
        }
    }
    /// Sends a terminate command to the SEEDLink connection
    void terminate()
    {
        if (mSEEDLinkConnection != nullptr)
        {
            SPDLOG_LOGGER_DEBUG(mLogger, "Issuing terminate command to poller");
            sl_terminate(mSEEDLinkConnection);
        }
    }
    /// Starts the service
    [[nodiscard]] std::future<void> start()
    {
        stop(); // Ensure module is stopped
        if (!mInitialized)
        {
            throw std::runtime_error("SEEDLink client not initialized");
        }
        setRunning(true);
        SPDLOG_LOGGER_DEBUG(mLogger, "Starting the SEEDLink polling thread...");
        mSEEDLinkConnection->terminate = 0;
        auto result = std::async(std::launch::async,
                                 &SEEDLinkClientImpl::packetToCallback, this);
        return result;
    }
    /// Toggles this as running or not running
    void setRunning(const bool running)
    {
        // Terminate the session
        if (!running && mKeepRunning.load())
        {
            SPDLOG_LOGGER_DEBUG(mLogger, "Issuing terminate command");
            // Tell the scraping thread to quit if it hasn't already given up
            // because it received a terminate request
            mKeepRunning.store(running);
            terminate();
        }
        else
        {
            mKeepRunning.store(running);
        }
    }
    /// Stops the service
    void stop()
    {
        setRunning(false); // Issues terminate command
    }
    /// Initialize
    void initialize(const SEEDLinkClientOptions &options)
    {
        mHaveOptions = false;
        disconnect();
        mInitialized = false;
        // Create a new instance
        mSEEDLinkConnection
            = sl_initslcd(mClientName.c_str(), Version::getVersion().c_str());
        if (!mSEEDLinkConnection)
        {
            throw std::runtime_error("Failed to create client handle");
        }
        // Setup a better logger
        void (*logPrint)(const char *)  = seedLinkToSPDLOG;
        void (*diagPrint)(const char *) = seedLinkDiagnosticsToSPDLOG;
        sl_loginit_r(mSEEDLinkConnection, 2,
                     logPrint, nullptr,
                     diagPrint, nullptr);
        // Set the connection string
        auto host = options.getHost();
        auto port = options.getPort();
        auto seedLinkAddress = host +  ":" + std::to_string(port);
        mServer = seedLinkAddress;
        SPDLOG_LOGGER_INFO(mLogger, "Connecting to SEEDLink server {} ....",
                           seedLinkAddress);
        if (sl_set_serveraddress(
               mSEEDLinkConnection, seedLinkAddress.c_str()) != 0)
        {
            throw std::invalid_argument("Failed to set server address "
                                      + seedLinkAddress);
        }
        // Set the record size and state file
        if (options.hasStateFile())
        {
            mStateFile = options.getStateFile();
            if (options.deleteStateFileOnStart())
            {
                if (std::filesystem::exists(mStateFile))
                {
                    if (!std::filesystem::remove(mStateFile))
                    {
                        SPDLOG_LOGGER_WARN(mLogger,
                                           "Failed to remove state file {}",
                                           mStateFile);
                    }
                }
            }
            mStateFileUpdateIntervalInPackets
                = options.getStateFileUpdateIntervalInPackets();
            mUseStateFile = true;
            mDeleteStateFileOnStop = options.deleteStateFileOnStop();
        }
        // If there are selectors then try to use them
        constexpr uint64_t sequenceNumber{SL_UNSETSEQUENCE}; // Start at next data
        const char *timeStamp{nullptr};
        auto streamSelectors = options.getStreamSelectors();
        for (const auto &selector : streamSelectors)
        {
            try
            {
                auto network = selector.getNetwork();
                auto station = selector.getStation();
                auto stationID = network + "_" + station;
                auto streamSelector = selector.getSelector();
                SPDLOG_LOGGER_INFO(mLogger, "Adding: {} {}",
                                   stationID, streamSelector);
                auto returnCode = sl_add_stream(mSEEDLinkConnection,
                                                stationID.c_str(),
                                                streamSelector.c_str(),
                                                sequenceNumber,
                                                timeStamp);
                if (returnCode != 0)
                {
                    throw std::runtime_error("Failed to add selector: "
                                           + network + " "
                                           + station + " "
                                           + streamSelector);
                }
            }
            catch (const std::exception &e)
            {
                SPDLOG_LOGGER_WARN(mLogger,
                                   "Could not add selector because {}",
                                   std::string {e.what()});
            }
        }
        // Configure uni-station mode if no streams were specified
        if (mSEEDLinkConnection->streams == nullptr)
        {
            const char *selectors{nullptr};
            auto returnCode = sl_set_allstation_params(mSEEDLinkConnection,
                                                       selectors,
                                                       sequenceNumber,
                                                       timeStamp);
            if (returnCode != 0)
            {
                SPDLOG_LOGGER_CRITICAL(mLogger,
                    "Could not set SEEDLink uni-station mode");
                throw std::runtime_error(
                    "Failed to create a SEEDLink uni-station client");
            }
        }
        // Preferentially do not block so our thread can check for other
        // commands.
        constexpr bool nonBlock{true};
        if (sl_set_blockingmode(mSEEDLinkConnection, nonBlock) != 0)
        {
            SPDLOG_LOGGER_WARN(mLogger, "Failed to set non-blocking mode");
        }
#ifndef NDEBUG
        assert(mSEEDLinkConnection->noblock == 1);
#endif
        constexpr bool closeConnection{false};
        if (sl_set_dialupmode(mSEEDLinkConnection, closeConnection) != 0)
        {
            SPDLOG_LOGGER_WARN(mLogger, "Failed to set keep-alive connection");
        }
#ifndef NDEBUG
        assert(mSEEDLinkConnection->dialup == 0);
#endif
        // Time out and reconnect delay
        auto networkTimeOut
            = static_cast<int> (options.getNetworkTimeOutInSeconds().count());
        if (sl_set_idletimeout(mSEEDLinkConnection, networkTimeOut) != 0)
        {
            SPDLOG_LOGGER_WARN(mLogger, "Failed to set idle connection time");
        }
        auto reconnectDelay
            = static_cast<int> (options.getNetworkReconnectDelayInSeconds().count());
        if (sl_set_reconnectdelay(mSEEDLinkConnection, reconnectDelay) != 0)
        {
            SPDLOG_LOGGER_WARN(mLogger, "Failed to set reconnect delay");
        }
        // Check this worked
#ifndef NDEBUG
        std::string slSite(512, '\0');
        std::string slServerID(512, '\0');
        auto returnCode = sl_ping(mSEEDLinkConnection,
                                  slServerID.data(),
                                  slSite.data());
        if (returnCode != 0)
        {
            if (returnCode ==-1)
            {
                SPDLOG_LOGGER_WARN(mLogger, "Invalid ping response");
            }
            else
            {
                // The polling loop will (re)connect when the server is back
                SPDLOG_LOGGER_WARN(mLogger, "Could not connect to server");
            }
        }
        else
        {
            SPDLOG_LOGGER_INFO(mLogger,
                    "SEEDLink ping successfully returned server {} (site {} )",
                    slServerID.c_str(), slSite.c_str());
        }
#endif
        // All-good
        mOptions = options;
        mInitialized = true;
        mHaveOptions = true;
    }
    /// Scrapes the packets and puts them to the callback
    void packetToCallback()
    {
        constexpr std::chrono::milliseconds timeToSleep{50};
        mConnected = true;
        // Recover state
        if (mUseStateFile)
        {
            auto returnCode
                = sl_recoverstate(mSEEDLinkConnection, mStateFile.c_str());
            if (returnCode ==-1)
            {
                throw std::runtime_error("Failed to recover state from file" +
                                         mStateFile);
            }
        }
        // Now start scraping
        //sl_printslcd(mSEEDLinkConnection); // Useful for debugging
        const SLpacketinfo *seedLinkPacketInfo{nullptr};
        constexpr uint32_t maximumBufferSize{16*1024*1024};
        std::vector<char> seedLinkBuffer(SL_RECV_BUFFER_SIZE);
        int packetsSinceStateSave{0};
        SPDLOG_LOGGER_DEBUG(mLogger,
                            "Thread entering SEEDLink polling loop...");
        while (mKeepRunning)
        {
            // Attempt to collect data but then immediately return.
            auto returnValue = sl_collect(mSEEDLinkConnection,
                                          &seedLinkPacketInfo,
                                          seedLinkBuffer.data(),
                                          static_cast<uint32_t>
                                             (seedLinkBuffer.size()));
            // Deal with packet
            if (returnValue == SLPACKET)
            {
                // I really only care about data packets
                if (seedLinkPacketInfo->payloadformat == SLPAYLOAD_MSEED2 ||
                    seedLinkPacketInfo->payloadformat == SLPAYLOAD_MSEED3)
                {
                    try
                    {
                        // Throws (and is skipped) if this is not valid
                        // miniSEED
                        MiniSEEDRecord record{
                            mServer,
                            std::vector<char> (
                                seedLinkBuffer.data(),
                                seedLinkBuffer.data()
                              + seedLinkPacketInfo->payloadlength),
                            seedLinkPacketInfo->seqnum};
                        mAddRecordCallback(std::move(record));
                    }
                    catch (const std::exception &e)
                    {
                        SPDLOG_LOGGER_WARN(mLogger,
                                       "Failed to propagate record because {}",
                                       std::string {e.what()});
                    }
                    if (mUseStateFile)
                    {
                        // Save after every N packets; 0 means every packet
                        packetsSinceStateSave = packetsSinceStateSave + 1;
                        if (packetsSinceStateSave >=
                            std::max(1, mStateFileUpdateIntervalInPackets))
                        {
                            sl_savestate(mSEEDLinkConnection,
                                         mStateFile.c_str());
                            packetsSinceStateSave = 0;
                        }
                    }
                }
            }
            else if (returnValue == SLTOOLARGE)
            {
                // libslink keeps returning this until the buffer is big enough
                auto payloadLength = seedLinkPacketInfo->payloadlength;
                if (payloadLength > maximumBufferSize)
                {
                    throw std::runtime_error("SEEDLink payload length "
                                           + std::to_string(payloadLength)
                                           + " is too large");
                }
                SPDLOG_LOGGER_INFO(mLogger,
                            "Increasing buffer from {} to {} bytes",
                            seedLinkBuffer.size(), payloadLength);
                seedLinkBuffer.resize(payloadLength);
                continue;
            }
            else if (returnValue == SLNOPACKET)
            {
                SPDLOG_LOGGER_DEBUG(mLogger, "No data from sl_collect");
                std::this_thread::sleep_for(timeToSleep);
                continue;
            }
            else if (returnValue == SLTERMINATE)
            {
                SPDLOG_LOGGER_INFO(mLogger,
                                   "SEEDLink terminate request received");
                mConnected = false;
                break;
            }
            else
            {
                SPDLOG_LOGGER_WARN(mLogger,
                                   "Unhandled SEEDLink return value {}",
                                   returnValue);
                continue;
            }
        } // Loop on keep running
        // Purge state file
        if (mUseStateFile && mDeleteStateFileOnStop)
        {
            SPDLOG_LOGGER_INFO(mLogger,
                               "Purging state file {}", mStateFile);
            if (std::filesystem::exists(mStateFile))
            {
                if (!std::filesystem::remove(mStateFile))
                {
                    throw std::runtime_error("Failed to purge state file "
                                           + mStateFile);
                }
            }
        }
        if (mKeepRunning)
        {
            SPDLOG_LOGGER_CRITICAL(mLogger, "Premature end of SEEDLink import");
            throw std::runtime_error("Premature end of SEEDLink import");
        }
        SPDLOG_LOGGER_INFO(mLogger, "Thread leaving SEEDLink polling loop");
        mConnected = false;
    }
//private:
    std::function<void (MiniSEEDRecord &&)> mAddRecordCallback;
    std::shared_ptr<spdlog::logger> mLogger{nullptr};
    std::string mClientName{"uSEEDLinkToMQTTBridge"};
    SLCD *mSEEDLinkConnection{nullptr};
    SEEDLinkClientOptions mOptions;
    std::string mStateFile;
    std::string mServer;
    std::atomic<bool> mKeepRunning{true};
    std::atomic<bool> mConnected{false};
    int mStateFileUpdateIntervalInPackets{100};
    bool mHaveOptions{false};
    bool mUseStateFile{false};
    bool mDeleteStateFileOnStop{false};
    bool mInitialized{false};
};


/// Constructor
SEEDLinkClient::SEEDLinkClient(
    const std::function<void (MiniSEEDRecord &&)> &callback,
    const SEEDLinkClientOptions &options,
    std::shared_ptr<spdlog::logger> logger) :
    pImpl(std::make_unique<SEEDLinkClientImpl> (callback, options, logger))
{
    //pImpl->initialize(options);
}

/// Initialized?
bool SEEDLinkClient::isInitialized() const noexcept
{
    return pImpl->mInitialized;
}

/// Start the client
std::future<void> SEEDLinkClient::start()
{
    if (!isInitialized())
    {
        throw std::runtime_error("SEEDLink client not initialized");
    }
    return pImpl->start();
}

/// Stop the client
void SEEDLinkClient::stop()
{
    pImpl->stop();
}

/// Destructor
SEEDLinkClient::~SEEDLinkClient() = default;
