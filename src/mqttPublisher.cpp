#include <chrono>
#include <memory>
#include <utility>
#include "uSEEDLinkToMQTTBridge/miniSEEDRecord.hpp"
#include "uSEEDLinkToMQTTBridge/mqttPublisher.hpp"
#include "uSEEDLinkToMQTTBridge/mqttPublisherOptions.hpp"
#include "mqttSession.hpp"

using namespace USEEDLinkToMQTTBridge;

namespace
{
MQTTSessionSettings toSettings(const MQTTPublisherOptions &options)
{
    options.validate();
    MQTTSessionSettings settings;
    settings.host = options.getHost();
    settings.port = options.getPort();
    settings.clientIdentifier = options.getClientIdentifier();
    settings.userName = options.getUserName();
    settings.password = options.getPassword();
    settings.useMQTT5 = options.getProtocolVersion()
                     == MQTTPublisherOptions::ProtocolVersion::V5;
    settings.keepAliveInSeconds = options.getKeepAliveInSeconds();
    settings.reconnectDelayInSeconds = options.getReconnectDelayInSeconds();
    settings.maximumReconnectDelayInSeconds
        = options.getMaximumReconnectDelayInSeconds();
    settings.useTLS = options.useTLS();
    settings.useOSCertificates = options.useOSCertificates();
    settings.certificateAuthorityFile = options.getCertificateAuthorityFile();
    settings.certificateAuthorityPath = options.getCertificateAuthorityPath();
    settings.certificateFile = options.getCertificateFile();
    settings.keyFile = options.getKeyFile();
    settings.topic = options.getTopic();
    settings.qualityOfService
        = static_cast<int> (options.getQualityOfService());
    settings.maximumMessagesInFlight = options.getMaximumMessagesInFlight();
    settings.maximumPayloadSizeInBytes
        = options.getMaximumPayloadSizeInBytes();
    settings.maximumBatchDelayInMilliseconds
        = options.getMaximumBatchDelayInMilliseconds();
    settings.maximumQueueSizeInBytes = options.getMaximumQueueSizeInBytes();
    return settings;
}
}

class MQTTPublisher::MQTTPublisherImpl
{
public:
    MQTTPublisherImpl(const MQTTPublisherOptions &options,
                      std::shared_ptr<spdlog::logger> logger) :
        mSession(toSettings(options), std::move(logger))
    {
    }
    MQTTSession mSession;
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
    pImpl->mSession.start();
}

/// Stop
void MQTTPublisher::stop()
{
    pImpl->mSession.stop(defaultDrainTimeInSeconds);
}

void MQTTPublisher::stop(const std::chrono::milliseconds &drainTime)
{
    pImpl->mSession.stop(drainTime);
}

/// Queue a record
void MQTTPublisher::publish(MiniSEEDRecord &&record)
{
    pImpl->mSession.add(std::move(record));
}

void MQTTPublisher::reportDroppedRecords(const uint64_t nRecords)
{
    pImpl->mSession.reportDroppedRecords(nRecords);
}

/// Connected?
bool MQTTPublisher::isConnected() const noexcept
{
    return pImpl->mSession.isConnected();
}

/// Statistics
MQTTPublisher::Statistics MQTTPublisher::getStatistics() const
{
    return pImpl->mSession.getStatistics();
}

/// Destructor
MQTTPublisher::~MQTTPublisher() = default;
