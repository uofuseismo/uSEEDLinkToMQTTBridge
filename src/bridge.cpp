#include <chrono>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <exception>
#include <future>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <thread>
#include <utility>
#include <spdlog/spdlog.h>
#include "uSEEDLinkToMQTTBridge/bridge.hpp"
#include "boundedQueue.hpp"
#include "uSEEDLinkToMQTTBridge/bridgeOptions.hpp"
#include "uSEEDLinkToMQTTBridge/miniSEEDRecord.hpp"
#include "uSEEDLinkToMQTTBridge/mqttPublisher.hpp"
#include "uSEEDLinkToMQTTBridge/mqttPublisherOptions.hpp"
#include "uSEEDLinkToMQTTBridge/seedLinkClient.hpp"
#include "uSEEDLinkToMQTTBridge/seedLinkClientOptions.hpp"

using namespace USEEDLinkToMQTTBridge;

class Bridge::BridgeImpl
{
public:
    BridgeImpl(const SEEDLinkClientOptions &seedLinkClientOptions,
               const MQTTPublisherOptions &mqttPublisherOptions,
               const int maximumQueueLengthInRecords,
               std::shared_ptr<spdlog::logger> logger) :
        mLogger(std::move(logger)),
        mQueue(static_cast<size_t> (maximumQueueLengthInRecords))
    {
        if (mLogger == nullptr){mLogger = spdlog::default_logger();}
        mPublisher = std::make_unique<MQTTPublisher> (mqttPublisherOptions,
                                                      mLogger);
        // The SEEDLink thread only appends to the queue; the publishing
        // thread (bridge()) hands the records to the publisher.
        mClient = std::make_unique<SEEDLinkClient>
        (
            [this](MiniSEEDRecord &&record)
            {
                mQueue.push(std::move(record));
            },
            seedLinkClientOptions,
            mLogger
        );
    }

    /// The publishing thread: takes records off the queue and publishes
    /// them.  Records the queue purged are reported to the publisher so
    /// they show up in records-dropped.
    void bridge()
    {
        std::deque<MiniSEEDRecord> work;
        bool purging{false};
        uint64_t nPurged{0};
        while (mQueue.waitAndTakeAll(work, nPurged))
        {
            if (nPurged > 0)
            {
                mPublisher->reportDroppedRecords(nPurged);
                if (!purging)
                {
                    SPDLOG_LOGGER_WARN(mLogger,
                        "Bridge queue is full ({} records); purging the "
                        "oldest records", mQueue.getMaximumLength());
                    purging = true;
                }
            }
            else if (purging && !work.empty())
            {
                SPDLOG_LOGGER_INFO(mLogger, "Bridge queue caught up");
                purging = false;
            }
            for (auto &record : work)
            {
                try
                {
                    mPublisher->publish(std::move(record));
                }
                catch (const std::exception &e)
                {
                    SPDLOG_LOGGER_WARN(mLogger,
                                       "Failed to publish record because {}",
                                       e.what());
                }
            }
        }
    }

    void startPublishing()
    {
        mQueue.open();
        mPublishThread = std::thread(&BridgeImpl::bridge, this);
    }

    /// Publishes what is queued and joins the publishing thread
    void stopPublishing()
    {
        mQueue.close();
        if (mPublishThread.joinable()){mPublishThread.join();}
    }

    void start()
    {
        const std::scoped_lock lock(mMutex);
        if (mRunning){throw std::runtime_error("Bridge already running");}
        mPublisher->start();
        startPublishing();
        try
        {
            mAcquisition = mClient->start();
        }
        catch (...)
        {
            stopPublishing();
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
        // Publish what the client queued, then drain the publisher
        stopPublishing();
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
    // queue and publisher) is destroyed first.
    std::shared_ptr<spdlog::logger> mLogger;
    std::unique_ptr<MQTTPublisher> mPublisher;
    BoundedQueue<MiniSEEDRecord> mQueue;
    std::thread mPublishThread;
    std::unique_ptr<SEEDLinkClient> mClient;
    std::future<void> mAcquisition;
    mutable std::mutex mMutex;
    bool mRunning{false};
};

namespace
{
MQTTPublisherOptions getMQTTPublisherOptions(const BridgeOptions &options)
{
    if (!options.hasMQTTPublisherOptions())
    {
        throw std::invalid_argument("MQTT publisher options not set");
    }
    return options.getMQTTPublisherOptions();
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
                                        getMQTTPublisherOptions(options),
                                        options
                                           .getMaximumQueueLengthInRecords(),
                                        logger))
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
MQTTPublisher::Statistics Bridge::getStatistics() const
{
    return pImpl->mPublisher->getStatistics();
}

/// Destructor
Bridge::~Bridge() = default;
