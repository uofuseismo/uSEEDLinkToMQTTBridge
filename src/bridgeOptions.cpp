#include <memory>
#include <stdexcept>
#include <utility>
#include "uSEEDLinkToMQTTBridge/bridgeOptions.hpp"
#include "uSEEDLinkToMQTTBridge/mqttPublisherOptions.hpp"
#include "uSEEDLinkToMQTTBridge/seedLinkClientOptions.hpp"

using namespace USEEDLinkToMQTTBridge;

class BridgeOptions::BridgeOptionsImpl
{
public:
    MQTTPublisherOptions mMQTTPublisherOptions;
    SEEDLinkClientOptions mSEEDLinkClientOptions;
    bool mHasMQTTPublisherOptions{false};
    int mMaximumQueueLengthInRecords{10000};
    bool mHasSEEDLinkClientOptions{false};
};

/// Constructor
BridgeOptions::BridgeOptions() :
    pImpl(std::make_unique<BridgeOptionsImpl> ())
{
}

/// Copy constructor
BridgeOptions::BridgeOptions(const BridgeOptions &options)
{
    *this = options;
}

/// Move constructor
BridgeOptions::BridgeOptions(BridgeOptions &&options) noexcept
{
    *this = std::move(options);
}

/// Copy assignment
BridgeOptions& BridgeOptions::operator=(const BridgeOptions &options)
{
    if (&options == this){return *this;}
    pImpl = std::make_unique<BridgeOptionsImpl> (*options.pImpl);
    return *this;
}

/// Move assignment
BridgeOptions& BridgeOptions::operator=(BridgeOptions &&options) noexcept
{
    if (&options == this){return *this;}
    pImpl = std::move(options.pImpl);
    return *this;
}

/// MQTT publisher options
void BridgeOptions::setMQTTPublisherOptions(const MQTTPublisherOptions &options)
{
    options.validate();
    pImpl->mMQTTPublisherOptions = options;
    pImpl->mHasMQTTPublisherOptions = true;
}

MQTTPublisherOptions BridgeOptions::getMQTTPublisherOptions() const
{
    if (!hasMQTTPublisherOptions())
    {
        throw std::runtime_error("MQTT publisher options not set");
    }
    return pImpl->mMQTTPublisherOptions;
}

bool BridgeOptions::hasMQTTPublisherOptions() const noexcept
{
    return pImpl->mHasMQTTPublisherOptions;
}

/// Queue length
void BridgeOptions::setMaximumQueueLengthInRecords(const int length)
{
    if (length < 1)
    {
        throw std::invalid_argument("Maximum queue length must be positive");
    }
    pImpl->mMaximumQueueLengthInRecords = length;
}

int BridgeOptions::getMaximumQueueLengthInRecords() const noexcept
{
    return pImpl->mMaximumQueueLengthInRecords;
}

/// SEEDLink client options
void BridgeOptions::setSEEDLinkClientOptions(
    const SEEDLinkClientOptions &options)
{
    pImpl->mSEEDLinkClientOptions = options;
    pImpl->mHasSEEDLinkClientOptions = true;
}

SEEDLinkClientOptions BridgeOptions::getSEEDLinkClientOptions() const
{
    if (!hasSEEDLinkClientOptions())
    {
        throw std::runtime_error("SEEDLink client options not set");
    }
    return pImpl->mSEEDLinkClientOptions;
}

bool BridgeOptions::hasSEEDLinkClientOptions() const noexcept
{
    return pImpl->mHasSEEDLinkClientOptions;
}

/// Destructor
BridgeOptions::~BridgeOptions() = default;
