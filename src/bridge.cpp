#include <chrono>
#include <exception>
#include <future>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <utility>
#include <spdlog/spdlog.h>
#include "uSEEDLinkToMQTTBridge/bridge.hpp"
#include "uSEEDLinkToMQTTBridge/bridgeOptions.hpp"
#include "uSEEDLinkToMQTTBridge/miniSEEDRecord.hpp"
#include "uSEEDLinkToMQTTBridge/mqttPublisher.hpp"
#include "uSEEDLinkToMQTTBridge/mqttPublisherOptions.hpp"
#include "uSEEDLinkToMQTTBridge/publisher.hpp"
#include "uSEEDLinkToMQTTBridge/seedLinkClient.hpp"
#include "uSEEDLinkToMQTTBridge/seedLinkClientOptions.hpp"

using namespace USEEDLinkToMQTTBridge;

class Bridge::BridgeImpl
{
public:
    BridgeImpl(const SEEDLinkClientOptions &seedLinkClientOptions,
               std::unique_ptr<Publisher> &&publisher,
               std::shared_ptr<spdlog::logger> logger) :
        mPublisher(std::move(publisher)),
        mLogger(std::move(logger))
    {
        if (mPublisher == nullptr)
        {
            throw std::invalid_argument("Publisher is null");
        }
        if (mLogger == nullptr){mLogger = spdlog::default_logger();}
        // The SEEDLink thread hands every record straight to the publisher;
        // publish() only queues so this does not block acquisition.
        auto *publisherPointer = mPublisher.get();
        mClient = std::make_unique<SEEDLinkClient>
        (
            [publisherPointer](MiniSEEDRecord &&record)
            {
                publisherPointer->publish(std::move(record));
            },
            seedLinkClientOptions,
            mLogger
        );
    }

    void start()
    {
        const std::scoped_lock lock(mMutex);
        if (mRunning){throw std::runtime_error("Bridge already running");}
        mPublisher->start();
        try
        {
            mAcquisition = mClient->start();
        }
        catch (...)
        {
            mPublisher->stop();
            throw;
        }
        mRunning = true;
        SPDLOG_LOGGER_INFO(mLogger, "Bridge started");
    }

    [[nodiscard]] bool isRunning() const
    {
        const std::scoped_lock lock(mMutex);
        if (!mRunning || !mAcquisition.valid()){return false;}
        return mAcquisition.wait_for(std::chrono::seconds {0})
            != std::future_status::ready;
    }

    void stop()
    {
        const std::scoped_lock lock(mMutex);
        if (!mRunning){return;}
        mRunning = false;
        // Stop acquiring first so nothing is published after the publisher
        // has drained.
        mClient->stop();
        std::exception_ptr acquisitionError;
        if (mAcquisition.valid())
        {
            try
            {
                mAcquisition.get();
            }
            catch (const std::exception &e)
            {
                SPDLOG_LOGGER_ERROR(mLogger,
                                    "SEEDLink acquisition failed with: {}",
                                    e.what());
                acquisitionError = std::current_exception();
            }
            catch (...)
            {
                acquisitionError = std::current_exception();
            }
        }
        mPublisher->stop();
        const auto statistics = mPublisher->getStatistics();
        SPDLOG_LOGGER_INFO(mLogger,
                           "Bridge stopped; {} records received, {} dropped, "
                           "{} messages confirmed",
                           statistics.recordsReceived,
                           statistics.recordsDropped,
                           statistics.messagesConfirmed);
        if (acquisitionError){std::rethrow_exception(acquisitionError);}
    }

    ~BridgeImpl()
    {
        try
        {
            stop();
        }
        catch (...) // NOLINT(bugprone-empty-catch)
        {
            // Already logged in stop()
        }
    }

    BridgeImpl(const BridgeImpl &) = delete;
    BridgeImpl(BridgeImpl &&) = delete;
    BridgeImpl& operator=(const BridgeImpl &) = delete;
    BridgeImpl& operator=(BridgeImpl &&) = delete;

    // Declared before the client so the client (which calls into the
    // publisher) is destroyed first.
    std::unique_ptr<Publisher> mPublisher;
    std::shared_ptr<spdlog::logger> mLogger;
    std::unique_ptr<SEEDLinkClient> mClient;
    std::future<void> mAcquisition;
    mutable std::mutex mMutex;
    bool mRunning{false};
};

namespace
{
std::unique_ptr<Publisher>
    createMQTTPublisher(const BridgeOptions &options,
                        const std::shared_ptr<spdlog::logger> &logger)
{
    if (!options.hasMQTTPublisherOptions())
    {
        throw std::invalid_argument("MQTT publisher options not set");
    }
    return std::make_unique<MQTTPublisher> (options.getMQTTPublisherOptions(),
                                            logger);
}

SEEDLinkClientOptions getSEEDLinkClientOptions(const BridgeOptions &options)
{
    if (!options.hasSEEDLinkClientOptions())
    {
        throw std::invalid_argument("SEEDLink client options not set");
    }
    return options.getSEEDLinkClientOptions();
}
}

/// Constructors
Bridge::Bridge(const BridgeOptions &options,
               const std::shared_ptr<spdlog::logger> &logger) :
    pImpl(std::make_unique<BridgeImpl> (getSEEDLinkClientOptions(options),
                                        createMQTTPublisher(options, logger),
                                        logger))
{
}

Bridge::Bridge(const SEEDLinkClientOptions &seedLinkClientOptions,
               std::unique_ptr<Publisher> &&publisher,
               std::shared_ptr<spdlog::logger> logger) :
    pImpl(std::make_unique<BridgeImpl> (seedLinkClientOptions,
                                        std::move(publisher),
                                        std::move(logger)))
{
}

/// Start
void Bridge::start()
{
    pImpl->start();
}

/// Running?
bool Bridge::isRunning() const
{
    return pImpl->isRunning();
}

/// Stop
void Bridge::stop()
{
    pImpl->stop();
}

/// Statistics
Publisher::Statistics Bridge::getStatistics() const
{
    return pImpl->mPublisher->getStatistics();
}

/// Destructor
Bridge::~Bridge() = default;
