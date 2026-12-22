#include <algorithm>
#include <array>
#include <cstddef>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <exception>
#include <format>
#include <map>
#include <memory>
#include <mutex>
#include <random>
#include <set>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <vector>
#include <mosquitto.h>
#include <mqtt_protocol.h>
#include <spdlog/spdlog.h>
#include "uSEEDLinkToMQTTBridge/miniSEEDRecord.hpp"
#include "uSEEDLinkToMQTTBridge/mqttPublisher.hpp"
#include "mqttSession.hpp"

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
    std::vector<uint64_t> sequenceNumbers;
    std::string server;
    uint64_t nRecords{0};
};

/// 128 random bits as hex.  This distinguishes restarts.
std::string createSessionIdentifier()
{
    std::random_device device;
    std::array<uint32_t, 4> words{};
    for (auto &word : words){word = device();}
    return std::format("{:08x}{:08x}{:08x}{:08x}",
                       words[0], words[1], words[2], words[3]);
}

/// Owns a libmosquitto property list
class Properties
{
public:
    Properties() = default;
    ~Properties(){mosquitto_property_free_all(&mProperties);}
    Properties(const Properties &) = delete;
    Properties& operator=(const Properties &) = delete;
    Properties(Properties &&) = delete;
    Properties& operator=(Properties &&) = delete;
    void addString(const int identifier, const std::string &value)
    {
        check(mosquitto_property_add_string(&mProperties, identifier,
                                            value.c_str()));
    }
    void addUserProperty(const std::string &name, const std::string &value)
    {
        check(mosquitto_property_add_string_pair(&mProperties,
                                                 MQTT_PROP_USER_PROPERTY,
                                                 name.c_str(),
                                                 value.c_str()));
    }
    [[nodiscard]] const mosquitto_property *get() const noexcept
    {
        return mProperties;
    }
private:
    static void check(const int rc)
    {
        if (rc != MOSQ_ERR_SUCCESS)
        {
            throw std::runtime_error(
                std::string {"Failed to add MQTT property: "}
              + mosquitto_strerror(rc));
        }
    }
    mosquitto_property *mProperties{nullptr};
};

std::string join(const std::vector<uint64_t> &values)
{
    std::string result;
    for (const auto value : values)
    {
        if (!result.empty()){result.push_back(',');}
        result.append(std::to_string(value));
    }
    return result;
}

}

class MQTTSession::MQTTSessionImpl
{
public:
    MQTTSessionImpl(const MQTTSessionSettings &settings,
                    std::shared_ptr<spdlog::logger> logger) :
        mSettings(settings),
        mLogger(std::move(logger))
    {
        if (mLogger == nullptr){mLogger = spdlog::default_logger();}
        if (mSettings.host.empty())
        {
            throw std::invalid_argument("MQTT host not set");
        }
        if (mSettings.clientIdentifier.empty())
        {
            throw std::invalid_argument("MQTT client identifier not set");
        }
        if (mSettings.topic.empty())
        {
            throw std::invalid_argument("MQTT topic not set");
        }
        mTopic = mSettings.topic;
        mQoS = mSettings.qualityOfService;
        mSessionIdentifier = createSessionIdentifier();
        std::call_once(mosquittoInitialized, []{mosquitto_lib_init();});
        constexpr bool cleanSession{true};
        mMosquitto = mosquitto_new(mSettings.clientIdentifier.c_str(),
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

    ~MQTTSessionImpl()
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
            = mSettings.useMQTT5 ? MQTT_PROTOCOL_V5 : MQTT_PROTOCOL_V311;
        check(mosquitto_int_option(mMosquitto, MOSQ_OPT_PROTOCOL_VERSION,
                                   version),
              "Protocol version");
        check(mosquitto_int_option(mMosquitto, MOSQ_OPT_SEND_MAXIMUM,
                                   mSettings.maximumMessagesInFlight),
              "Maximum in-flight messages");
        const auto &userName = mSettings.userName;
        const auto &password = mSettings.password;
        if (!userName.empty() || !password.empty())
        {
            check(mosquitto_username_pw_set(
                      mMosquitto,
                      userName.empty() ? nullptr : userName.c_str(),
                      password.empty() ? nullptr : password.c_str()),
                  "User name and password");
        }
        if (mSettings.useTLS)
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
        if (mSettings.useOSCertificates)
        {
            check(mosquitto_int_option(mMosquitto,
                                       MOSQ_OPT_TLS_USE_OS_CERTS, 1),
                  "OS certificates");
        }
        auto caFile = mSettings.certificateAuthorityFile.string();
        auto caPath = mSettings.certificateAuthorityPath.string();
        auto certificateFile = mSettings.certificateFile.string();
        auto keyFile = mSettings.keyFile.string();
        if (caFile.empty() && caPath.empty())
        {
            // A client certificate is only loaded by mosquitto_tls_set and
            // that requires a CA file or path.
            if (certificateFile.empty()){return;}
            if (!mSettings.useOSCertificates)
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
        auto self = static_cast<MQTTSessionImpl *> (object);
        if (rc == 0)
        {
            SPDLOG_LOGGER_INFO(self->mLogger, "Connected to MQTT broker {}:{}",
                               self->mSettings.host,
                               self->mSettings.port);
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
        auto self = static_cast<MQTTSessionImpl *> (object);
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
        auto self = static_cast<MQTTSessionImpl *> (object);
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
        auto self = static_cast<MQTTSessionImpl *> (object);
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
        const auto initialDelay = mSettings.reconnectDelayInSeconds;
        const auto maximumDelay = mSettings.maximumReconnectDelayInSeconds;
        auto delay = initialDelay;
        const auto host = mSettings.host;
        const int port = mSettings.port;
        const auto keepAlive
            = static_cast<int> (mSettings.keepAliveInSeconds.count());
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

    /// Queues a batch until libmosquitto will take it.  When the queue is
    /// full the oldest waiting batches are purged so the newest data gets
    /// through.  Batches libmosquitto already has (awaiting acknowledgment)
    /// cannot be purged; if they alone fill the queue the new batch is
    /// dropped.  Assumes the mutex is held.
    void enqueue(Batch &&batch)
    {
        const auto size = static_cast<int64_t> (batch.payload.size());
        while (mStatistics.queuedBytes + size > mSettings.maximumQueueSizeInBytes &&
               !mPending.empty())
        {
            const auto &oldest = mPending.front();
            mStatistics.queuedBytes
                -= static_cast<int64_t> (oldest.payload.size());
            drop(oldest, "the queue is full; purging the oldest");
            mPending.pop_front();
        }
        if (mStatistics.queuedBytes + size > mSettings.maximumQueueSizeInBytes)
        {
            drop(batch, "the queue is full of unacknowledged messages");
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
            // Messages are numbered only once libmosquitto accepts them so
            // a gap seen downstream means a message was lost after it left.
            const auto messageNumber = mMessagesPublished + 1;
            const auto recordsDropped = mStatistics.recordsDropped;
            lock.unlock();
            int messageIdentifier{0};
            constexpr bool retain{false};
            int rc{MOSQ_ERR_SUCCESS};
            if (mSettings.useMQTT5)
            {
                try
                {
                Properties properties;
                properties.addString(MQTT_PROP_CONTENT_TYPE, contentType);
                properties.addUserProperty("session", mSessionIdentifier);
                properties.addUserProperty("message",
                                           std::to_string(messageNumber));
                properties.addUserProperty("records-dropped",
                                           std::to_string(recordsDropped));
                properties.addUserProperty("seedlink-server", batch.server);
                properties.addUserProperty("seedlink-sequences",
                                           join(batch.sequenceNumbers));
                rc = mosquitto_publish_v5(mMosquitto, &messageIdentifier,
                                          mTopic.c_str(),
                                          static_cast<int> (batch.payload.size()),
                                          batch.payload.data(),
                                          mQoS, retain, properties.get());
                }
                catch (const std::exception &e)
                {
                    SPDLOG_LOGGER_WARN(mLogger, "{}", e.what());
                    rc = MOSQ_ERR_INVAL;
                }
            }
            else
            {
                rc = mosquitto_publish(mMosquitto, &messageIdentifier,
                                       mTopic.c_str(),
                                       static_cast<int> (batch.payload.size()),
                                       batch.payload.data(),
                                       mQoS, retain);
            }
            lock.lock();
            if (rc == MOSQ_ERR_SUCCESS){mMessagesPublished = messageNumber;}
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
        const auto maximumDelay = mSettings.maximumBatchDelayInMilliseconds;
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

    void reportDroppedRecords(const uint64_t nRecords)
    {
        const std::scoped_lock lock(mMutex);
        mStatistics.recordsReceived += nRecords;
        mStatistics.recordsDropped += nRecords;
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
            = static_cast<size_t> (mSettings.maximumPayloadSizeInBytes);
        // A message's sequence numbers must all refer to one server
        if (!mCurrent.payload.empty() &&
            (mCurrent.payload.size() + record.getData().size() > maximumSize ||
             mCurrent.server != record.getServer()))
        {
            mReady.push_back(std::move(mCurrent));
            mCurrent = Batch {};
        }
        if (mCurrent.payload.empty())
        {
            mCurrentStart = std::chrono::steady_clock::now();
            mCurrent.server = record.getServer();
        }
        const auto &data = record.getData();
        mCurrent.payload.append(data.begin(), data.end());
        mCurrent.sequenceNumbers.push_back(record.getSequenceNumber());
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
            throw std::runtime_error("MQTT session already running");
        }
        mNetworkRunning = true;
        mBatchRunning = true;
        mAccepting = true;
        }
        mNetworkThread = std::thread(&MQTTSessionImpl::networkLoop, this);
        mBatchThread = std::thread(&MQTTSessionImpl::batchLoop, this);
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

    MQTTSessionSettings mSettings;
    std::string mSessionIdentifier;
    uint64_t mMessagesPublished{0};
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
    MQTTPublisher::Statistics mStatistics;
    std::atomic<bool> mConnected{false};
    std::atomic<bool> mNetworkRunning{false};
    bool mBatchRunning{false};
    bool mAccepting{false};
    bool mDropping{false};
    int mQoS{1};
};

/// Constructor
MQTTSession::MQTTSession(const MQTTSessionSettings &settings,
                         std::shared_ptr<spdlog::logger> logger) :
    pImpl(std::make_unique<MQTTSessionImpl> (settings, std::move(logger)))
{
}

void MQTTSession::start()
{
    pImpl->start();
}

void MQTTSession::stop(const std::chrono::milliseconds &drainTime)
{
    pImpl->stop(drainTime);
}

void MQTTSession::add(MiniSEEDRecord &&record)
{
    pImpl->add(std::move(record));
}

void MQTTSession::reportDroppedRecords(const uint64_t nRecords)
{
    pImpl->reportDroppedRecords(nRecords);
}

bool MQTTSession::isConnected() const noexcept
{
    return pImpl->mConnected;
}

MQTTPublisher::Statistics MQTTSession::getStatistics() const
{
    const std::scoped_lock lock(pImpl->mMutex);
    return pImpl->mStatistics;
}

std::string MQTTSession::getSessionIdentifier() const
{
    return pImpl->mSessionIdentifier;
}

MQTTSession::~MQTTSession() = default;
