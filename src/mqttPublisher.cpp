#include <algorithm>
#include <cstddef>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <map>
#include <memory>
#include <mutex>
#include <set>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <mosquitto.h>
#include <spdlog/spdlog.h>
#include "uSEEDLinkToMQTTBridge/miniSEEDRecord.hpp"
#include "uSEEDLinkToMQTTBridge/mqttPublisher.hpp"
#include "uSEEDLinkToMQTTBridge/mqttPublisherOptions.hpp"

using namespace USEEDLinkToMQTTBridge;

namespace
{

std::once_flag mosquittoInitialized;

/// The directory OpenSSL is conventionally configured with.  libmosquitto
/// only loads a client certificate when a CA file or path is given.
constexpr const char *defaultCertificateAuthorityPath{"/etc/ssl/certs"};

struct Batch
{
    std::string payload;
    uint64_t nRecords{0};
};

}

class MQTTPublisher::MQTTPublisherImpl
{
public:
    MQTTPublisherImpl(const MQTTPublisherOptions &options,
                   std::shared_ptr<spdlog::logger> logger) :
        mOptions(options),
        mLogger(std::move(logger))
    {
        if (mLogger == nullptr){mLogger = spdlog::default_logger();}
        mOptions.validate();
        mTopic = mOptions.getTopic();
        mQoS = static_cast<int> (mOptions.getQualityOfService());
        std::call_once(mosquittoInitialized, []{mosquitto_lib_init();});
        constexpr bool cleanSession{true};
        mMosquitto = mosquitto_new(mOptions.getClientIdentifier().c_str(),
                                   cleanSession, this);
        if (mMosquitto == nullptr)
        {
            throw std::runtime_error("Failed to create mosquitto client");
        }
        try
        {
            configure();
        }
        catch (...)
        {
            mosquitto_destroy(mMosquitto);
            mMosquitto = nullptr;
            throw;
        }
    }

    ~MQTTPublisherImpl()
    {
        stop(std::chrono::milliseconds {0});
        if (mMosquitto){mosquitto_destroy(mMosquitto);}
    }

    void check(const int rc, const std::string &what) const
    {
        if (rc != MOSQ_ERR_SUCCESS)
        {
            throw std::invalid_argument(what + ": " + mosquitto_strerror(rc));
        }
    }

    void configure()
    {
        // We publish from our own thread while the network thread runs
        check(mosquitto_threaded_set(mMosquitto, true), "threaded_set");
        auto version
            = mOptions.getProtocolVersion() ==
              MQTTPublisherOptions::ProtocolVersion::V5 ?
              MQTT_PROTOCOL_V5 : MQTT_PROTOCOL_V311;
        check(mosquitto_int_option(mMosquitto, MOSQ_OPT_PROTOCOL_VERSION,
                                   version),
              "Protocol version");
        check(mosquitto_int_option(mMosquitto, MOSQ_OPT_SEND_MAXIMUM,
                                   mOptions.getMaximumMessagesInFlight()),
              "Maximum in-flight messages");
        auto userName = mOptions.getUserName();
        auto password = mOptions.getPassword();
        if (!userName.empty() || !password.empty())
        {
            check(mosquitto_username_pw_set(
                      mMosquitto,
                      userName.empty() ? nullptr : userName.c_str(),
                      password.empty() ? nullptr : password.c_str()),
                  "User name and password");
        }
        if (mOptions.useTLS())
        {
            configureTLS();
        }
        mosquitto_connect_callback_set(mMosquitto, &onConnect);
        mosquitto_disconnect_callback_set(mMosquitto, &onDisconnect);
        mosquitto_publish_callback_set(mMosquitto, &onPublish);
        mosquitto_log_callback_set(mMosquitto, &onLog);
    }

    void configureTLS()
    {
        if (mOptions.useOSCertificates())
        {
            check(mosquitto_int_option(mMosquitto,
                                       MOSQ_OPT_TLS_USE_OS_CERTS, 1),
                  "OS certificates");
        }
        auto caFile = mOptions.getCertificateAuthorityFile().string();
        auto caPath = mOptions.getCertificateAuthorityPath().string();
        auto certificateFile = mOptions.getCertificateFile().string();
        auto keyFile = mOptions.getKeyFile().string();
        if (caFile.empty() && caPath.empty())
        {
            // A client certificate is only loaded by mosquitto_tls_set and
            // that requires a CA file or path.
            if (certificateFile.empty()){return;}
            if (!mOptions.useOSCertificates())
            {
                throw std::invalid_argument(
                    "A client certificate requires a certificate authority "
                    "file, path, or the OS certificates");
            }
            caPath = defaultCertificateAuthorityPath;
        }
        check(mosquitto_tls_set(mMosquitto,
                                caFile.empty() ? nullptr : caFile.c_str(),
                                caPath.empty() ? nullptr : caPath.c_str(),
                                certificateFile.empty() ?
                                    nullptr : certificateFile.c_str(),
                                keyFile.empty() ? nullptr : keyFile.c_str(),
                                nullptr),
              "TLS");
    }

    /// Callbacks from the network thread
    static void onConnect(mosquitto *, void *object, int rc)
    {
        auto self = static_cast<MQTTPublisherImpl *> (object);
        if (rc == 0)
        {
            SPDLOG_LOGGER_INFO(self->mLogger, "Connected to MQTT broker {}:{}",
                               self->mOptions.getHost(),
                               self->mOptions.getPort());
            self->mConnected = true;
            // Release anything that queued while we were down
            self->mConditionVariable.notify_all();
        }
        else
        {
            SPDLOG_LOGGER_ERROR(self->mLogger,
                                "MQTT broker refused connection: {}",
                                mosquitto_connack_string(rc));
        }
    }

    static void onDisconnect(mosquitto *, void *object, int rc)
    {
        auto self = static_cast<MQTTPublisherImpl *> (object);
        self->mConnected = false;
        if (rc != 0)
        {
            SPDLOG_LOGGER_WARN(self->mLogger,
                               "Disconnected from MQTT broker: {}",
                               mosquitto_strerror(rc));
        }
    }

    static void onPublish(mosquitto *, void *object, int messageIdentifier)
    {
        auto self = static_cast<MQTTPublisherImpl *> (object);
        {
        const std::scoped_lock lock(self->mMutex);
        self->mStatistics.messagesConfirmed++;
        if (self->mQoS > 0)
        {
            auto it = self->mOutstanding.find(messageIdentifier);
            if (it != self->mOutstanding.end())
            {
                self->mStatistics.queuedBytes -= it->second;
                self->mOutstanding.erase(it);
            }
            else
            {
                // The acknowledgment beat mosquitto_publish's return
                self->mEarlyAcknowledgments.insert(messageIdentifier);
            }
        }
        }
        self->mConditionVariable.notify_all();
    }

    static void onLog(mosquitto *, void *object, int level, const char *message)
    {
        auto self = static_cast<MQTTPublisherImpl *> (object);
        if (message == nullptr){return;}
        if (level == MOSQ_LOG_ERR || level == MOSQ_LOG_WARNING)
        {
            SPDLOG_LOGGER_WARN(self->mLogger, "libmosquitto: {}", message);
        }
        else
        {
            SPDLOG_LOGGER_DEBUG(self->mLogger, "libmosquitto: {}", message);
        }
    }

    /// Sleeps unless we're asked to stop
    void pause(const std::chrono::seconds &delay)
    {
        std::unique_lock lock(mMutex);
        mConditionVariable.wait_for(lock, delay,
                                    [this]{return !mNetworkRunning;});
    }

    /// Unlike mosquitto_loop_forever this never gives up (e.g., on DNS or
    /// TLS failures)
    void networkLoop()
    {
        const auto initialDelay = mOptions.getReconnectDelay();
        const auto maximumDelay = mOptions.getMaximumReconnectDelay();
        auto delay = initialDelay;
        const auto host = mOptions.getHost();
        const int port = mOptions.getPort();
        const auto keepAlive
            = static_cast<int> (mOptions.getKeepAlive().count());
        bool socketOpen{false};
        while (mNetworkRunning)
        {
            if (!socketOpen)
            {
                // Async so an unreachable host cannot stall stop()
                auto rc = mosquitto_connect_async(mMosquitto, host.c_str(),
                                                  port, keepAlive);
                if (rc != MOSQ_ERR_SUCCESS)
                {
                    SPDLOG_LOGGER_WARN(mLogger,
                        "Failed to connect to MQTT broker {}:{} ({}); "
                        "retrying in {} s",
                        host, port, mosquitto_strerror(rc), delay.count());
                    pause(delay);
                    delay = std::min(2*delay, maximumDelay);
                    continue;
                }
                socketOpen = true;
            }
            constexpr int timeOutMilliseconds{100};
            auto rc = mosquitto_loop(mMosquitto, timeOutMilliseconds, 1);
            if (mConnected){delay = initialDelay;}
            if (rc != MOSQ_ERR_SUCCESS)
            {
                socketOpen = false;
                mConnected = false;
                if (!mNetworkRunning){break;}
                SPDLOG_LOGGER_WARN(mLogger,
                    "MQTT connection to {}:{} lost ({}); retrying in {} s",
                    host, port, mosquitto_strerror(rc), delay.count());
                pause(delay);
                delay = std::min(2*delay, maximumDelay);
            }
        }
        // Let the disconnect go out
        if (socketOpen)
        {
            for (int i = 0; i < 10; ++i)
            {
                if (mosquitto_loop(mMosquitto, 10, 1) != MOSQ_ERR_SUCCESS)
                {
                    break;
                }
            }
        }
        mConnected = false;
    }

    /// Queues a batch until libmosquitto will take it.  Assumes the mutex
    /// is held.
    void enqueue(Batch &&batch)
    {
        const auto size = static_cast<int64_t> (batch.payload.size());
        if (mStatistics.queuedBytes + size > mOptions.getMaximumQueuedBytes())
        {
            drop(batch, "the queue is full");
            return;
        }
        mStatistics.queuedBytes += size;
        mPending.push_back(std::move(batch));
    }

    /// Hands queued batches to libmosquitto while connected.  libmosquitto
    /// does not reliably queue messages while disconnected so they wait
    /// here instead.
    void publishPending(std::unique_lock<std::mutex> &lock)
    {
        while (!mPending.empty() && mConnected)
        {
            auto batch = std::move(mPending.front());
            mPending.pop_front();
            const auto size = static_cast<int64_t> (batch.payload.size());
            lock.unlock();
            int messageIdentifier{0};
            constexpr bool retain{false};
            auto rc = mosquitto_publish(mMosquitto, &messageIdentifier,
                                        mTopic.c_str(),
                                        static_cast<int> (batch.payload.size()),
                                        batch.payload.data(),
                                        mQoS, retain);
            lock.lock();
            if (rc == MOSQ_ERR_NO_CONN || rc == MOSQ_ERR_CONN_LOST)
            {
                // Try again after we reconnect
                mPending.push_front(std::move(batch));
                break;
            }
            if (rc != MOSQ_ERR_SUCCESS)
            {
                mStatistics.queuedBytes -= size;
                drop(batch, mosquitto_strerror(rc));
                continue;
            }
            if (mDropping)
            {
                SPDLOG_LOGGER_INFO(mLogger,
                    "Resumed publishing after dropping {} records",
                    mStatistics.recordsDropped);
                mDropping = false;
            }
            mStatistics.messagesSent++;
            if (mQoS > 0 &&
                mEarlyAcknowledgments.erase(messageIdentifier) == 0)
            {
                // Still queued until the broker acknowledges it
                mOutstanding.insert_or_assign(messageIdentifier, size);
            }
            else
            {
                mStatistics.queuedBytes -= size;
            }
        }
    }

    /// Assumes the mutex is held
    void drop(const Batch &batch, const std::string &reason)
    {
        mStatistics.messagesDropped++;
        mStatistics.recordsDropped += batch.nRecords;
        if (!mDropping)
        {
            SPDLOG_LOGGER_WARN(mLogger,
                               "Dropping MQTT messages because {}", reason);
            mDropping = true;
        }
    }

    /// Moves records into messages and publishes them
    void batchLoop()
    {
        const auto maximumDelay = mOptions.getMaximumBatchDelay();
        // While messages wait on a connection poll for it
        constexpr std::chrono::milliseconds retryInterval{100};
        std::unique_lock lock(mMutex);
        while (true)
        {
            auto now = std::chrono::steady_clock::now();
            if (!mCurrent.payload.empty() &&
                (!mBatchRunning || now >= mCurrentStart + maximumDelay))
            {
                mReady.push_back(std::move(mCurrent));
                mCurrent = Batch {};
            }
            while (!mReady.empty())
            {
                enqueue(std::move(mReady.front()));
                mReady.pop_front();
            }
            publishPending(lock);
            if (!mBatchRunning){break;}
            auto wakeUp = std::chrono::steady_clock::time_point::max();
            if (!mCurrent.payload.empty())
            {
                wakeUp = mCurrentStart + maximumDelay;
            }
            if (!mPending.empty())
            {
                wakeUp = std::min(wakeUp,
                                  std::chrono::steady_clock::now()
                                + retryInterval);
            }
            const auto currentEmpty = mCurrent.payload.empty();
            auto wake = [&]
            {
                return !mReady.empty() || !mBatchRunning ||
                       (currentEmpty && !mCurrent.payload.empty());
            };
            if (wakeUp == std::chrono::steady_clock::time_point::max())
            {
                mConditionVariable.wait(lock, wake);
            }
            else
            {
                mConditionVariable.wait_until(lock, wakeUp, wake);
            }
        }
    }

    void add(MiniSEEDRecord &&record)
    {
        {
        const std::scoped_lock lock(mMutex);
        mStatistics.recordsReceived++;
        if (!mAccepting)
        {
            mStatistics.recordsDropped++;
            return;
        }
        const auto maximumSize
            = static_cast<size_t> (mOptions.getMaximumPayloadSize());
        if (!mCurrent.payload.empty() &&
            mCurrent.payload.size() + record.data.size() > maximumSize)
        {
            mReady.push_back(std::move(mCurrent));
            mCurrent = Batch {};
        }
        if (mCurrent.payload.empty())
        {
            mCurrentStart = std::chrono::steady_clock::now();
        }
        mCurrent.payload.append(record.data.begin(), record.data.end());
        mCurrent.nRecords++;
        if (mCurrent.payload.size() >= maximumSize)
        {
            mReady.push_back(std::move(mCurrent));
            mCurrent = Batch {};
        }
        }
        mConditionVariable.notify_all();
    }

    void start()
    {
        {
        const std::scoped_lock lock(mMutex);
        if (mNetworkThread.joinable())
        {
            throw std::runtime_error("MQTT client already running");
        }
        mNetworkRunning = true;
        mBatchRunning = true;
        mAccepting = true;
        }
        mNetworkThread = std::thread(&MQTTPublisherImpl::networkLoop, this);
        mBatchThread = std::thread(&MQTTPublisherImpl::batchLoop, this);
    }

    void stop(const std::chrono::milliseconds &drainTime)
    {
        if (!mNetworkThread.joinable()){return;}
        // Publish everything that's queued
        {
        const std::scoped_lock lock(mMutex);
        mAccepting = false;
        mBatchRunning = false;
        }
        mConditionVariable.notify_all();
        if (mBatchThread.joinable()){mBatchThread.join();}
        // Give the broker a chance to acknowledge
        {
        std::unique_lock lock(mMutex);
        mConditionVariable.wait_until(lock,
            std::chrono::steady_clock::now() + drainTime,
            [&]
            {
                // Late connections can still flush what is pending
                publishPending(lock);
                return mOutstanding.empty() && mPending.empty();
            });
        if (!mOutstanding.empty() || !mPending.empty())
        {
            SPDLOG_LOGGER_WARN(mLogger,
                "Stopping with {} unacknowledged MQTT messages ({} bytes)",
                mOutstanding.size() + mPending.size(),
                mStatistics.queuedBytes);
        }
        }
        mosquitto_disconnect(mMosquitto);
        {
        const std::scoped_lock lock(mMutex);
        mNetworkRunning = false;
        }
        mConditionVariable.notify_all();
        mNetworkThread.join();
    }

    MQTTPublisherOptions mOptions;
    std::shared_ptr<spdlog::logger> mLogger;
    std::string mTopic;
    mosquitto *mMosquitto{nullptr};
    mutable std::mutex mMutex;
    std::condition_variable mConditionVariable;
    std::thread mNetworkThread;
    std::thread mBatchThread;
    Batch mCurrent;
    std::chrono::steady_clock::time_point mCurrentStart;
    std::deque<Batch> mReady;
    std::deque<Batch> mPending;
    std::map<int, int64_t> mOutstanding;
    std::set<int> mEarlyAcknowledgments;
    Statistics mStatistics;
    std::atomic<bool> mConnected{false};
    std::atomic<bool> mNetworkRunning{false};
    bool mBatchRunning{false};
    bool mAccepting{false};
    bool mDropping{false};
    int mQoS{1};
};

/// Constructor
MQTTPublisher::MQTTPublisher(const MQTTPublisherOptions &options,
                             std::shared_ptr<spdlog::logger> logger) :
    pImpl(std::make_unique<MQTTPublisherImpl> (options, std::move(logger)))
{
}

/// Start
void MQTTPublisher::start()
{
    pImpl->start();
}

/// Stop
void MQTTPublisher::stop()
{
    pImpl->stop(defaultDrainTime);
}

void MQTTPublisher::stop(const std::chrono::milliseconds &drainTime)
{
    pImpl->stop(drainTime);
}

/// Queue a record
void MQTTPublisher::publish(MiniSEEDRecord &&record)
{
    pImpl->add(std::move(record));
}

/// Connected?
bool MQTTPublisher::isConnected() const noexcept
{
    return pImpl->mConnected;
}

/// Statistics
MQTTPublisher::Statistics MQTTPublisher::getStatistics() const
{
    const std::scoped_lock lock(pImpl->mMutex);
    return pImpl->mStatistics;
}

/// Destructor
MQTTPublisher::~MQTTPublisher() = default;
