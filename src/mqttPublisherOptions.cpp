#include <chrono>
#include <cstdint>
#include <filesystem>
#include <format>
#include <limits>
#include <memory>
#include <set>
#include <stdexcept>
#include <string>
#include <utility>
#include <boost/property_tree/ini_parser.hpp>
#include <boost/property_tree/ptree.hpp>
#include <boost/property_tree/ptree_fwd.hpp>
#include <spdlog/spdlog.h>
#include "uSEEDLinkToMQTTBridge/mqttPublisherOptions.hpp"

using namespace USEEDLinkToMQTTBridge;

namespace
{
/// Relative paths in an ini file are relative to the ini file's directory
std::filesystem::path resolvePath(const std::filesystem::path &path,
                                  const std::filesystem::path &iniFile)
{
    if (path.empty() || path.is_absolute()){return path;}
    return (std::filesystem::absolute(iniFile).parent_path() / path)
           .lexically_normal();
}

void requireFile(const std::filesystem::path &file, const std::string &what)
{
    if (!std::filesystem::is_regular_file(file))
    {
        throw std::invalid_argument(
            std::format("{} {} does not exist", what, file.string()));
    }
}
}

class MQTTPublisherOptions::MQTTPublisherOptionsImpl
{
public:
    std::string mHost;
    std::string mClientIdentifier;
    std::string mUserName;
    std::string mPassword;
    std::string mTopic;
    std::string mTopicPrefix{"mseed-packets"};
    std::filesystem::path mCertificateAuthorityFile;
    std::filesystem::path mCertificateAuthorityPath;
    std::filesystem::path mCertificateFile;
    std::filesystem::path mKeyFile;
    std::chrono::seconds mKeepAlive{60};
    std::chrono::seconds mReconnectDelay{1};
    std::chrono::seconds mMaximumReconnectDelay{60};
    std::chrono::milliseconds mMaximumBatchDelay{1000};
    int64_t mMaximumQueuedBytes{64LL*1024*1024};
    ProtocolVersion mProtocolVersion{ProtocolVersion::V311};
    Provider mProvider{Provider::Generic};
    QualityOfService mQualityOfService{QualityOfService::AtLeastOnce};
    int mMaximumMessagesInFlight{20};
    int mMaximumPayloadSize{5120};
    uint16_t mPort{8883};
    bool mUseOSCertificates{false};
};

/// Constructor
MQTTPublisherOptions::MQTTPublisherOptions() :
    pImpl(std::make_unique<MQTTPublisherOptionsImpl> ())
{
}

/// Copy constructor
MQTTPublisherOptions::MQTTPublisherOptions(const MQTTPublisherOptions &options)
{
    *this = options;
}

/// Move constructor
MQTTPublisherOptions::MQTTPublisherOptions(MQTTPublisherOptions &&options) noexcept
{
    *this = std::move(options);
}

/// Copy assignment
MQTTPublisherOptions&
    MQTTPublisherOptions::operator=(const MQTTPublisherOptions &options)
{
    if (&options == this){return *this;}
    pImpl = std::make_unique<MQTTPublisherOptionsImpl> (*options.pImpl);
    return *this;
}

/// Move assignment
MQTTPublisherOptions&
    MQTTPublisherOptions::operator=(MQTTPublisherOptions &&options) noexcept
{
    if (&options == this){return *this;}
    pImpl = std::move(options.pImpl);
    return *this;
}

/// Reset
void MQTTPublisherOptions::clear() noexcept
{
    pImpl = std::make_unique<MQTTPublisherOptionsImpl> ();
}

/// Destructor
MQTTPublisherOptions::~MQTTPublisherOptions() = default;

/// Provider
void MQTTPublisherOptions::setProvider(const Provider provider) noexcept
{
    pImpl->mProvider = provider;
}

MQTTPublisherOptions::Provider
    MQTTPublisherOptions::getProvider() const noexcept
{
    return pImpl->mProvider;
}

/// Validate
void MQTTPublisherOptions::validate() const
{
    if (!hasHost()){throw std::invalid_argument("MQTT host not set");}
    if (!hasClientIdentifier())
    {
        throw std::invalid_argument("MQTT client identifier not set");
    }
    if (pImpl->mProvider == Provider::AWSIoTCore)
    {
        if (pImpl->mCertificateFile.empty() || pImpl->mKeyFile.empty())
        {
            throw std::invalid_argument(
                "AWS IoT Core requires a client certificate and key");
        }
        if (pImpl->mCertificateAuthorityFile.empty() &&
            pImpl->mCertificateAuthorityPath.empty() &&
            !pImpl->mUseOSCertificates)
        {
            throw std::invalid_argument(
                "AWS IoT Core requires a certificate authority file, path, "
                "or the OS certificates to verify the endpoint");
        }
        if (pImpl->mPort != 8883)
        {
            throw std::invalid_argument(
                std::format("AWS IoT Core MQTT with X.509 uses port 8883 "
                            "not {}", pImpl->mPort));
        }
    }
}

/// Host
void MQTTPublisherOptions::setHost(const std::string &host)
{
    if (host.empty()){throw std::invalid_argument("Host is empty");}
    pImpl->mHost = host;
}

std::string MQTTPublisherOptions::getHost() const
{
    if (!hasHost()){throw std::runtime_error("Host not set");}
    return pImpl->mHost;
}

bool MQTTPublisherOptions::hasHost() const noexcept
{
    return !pImpl->mHost.empty();
}

/// Port
void MQTTPublisherOptions::setPort(const uint16_t port)
{
    if (port == 0){throw std::invalid_argument("Port cannot be 0");}
    pImpl->mPort = port;
}

uint16_t MQTTPublisherOptions::getPort() const noexcept
{
    return pImpl->mPort;
}

/// Client identifier
void MQTTPublisherOptions::setClientIdentifier(const std::string &identifier)
{
    if (identifier.empty())
    {
        throw std::invalid_argument("Client identifier is empty");
    }
    pImpl->mClientIdentifier = identifier;
}

std::string MQTTPublisherOptions::getClientIdentifier() const
{
    if (!hasClientIdentifier())
    {
        throw std::runtime_error("Client identifier not set");
    }
    return pImpl->mClientIdentifier;
}

bool MQTTPublisherOptions::hasClientIdentifier() const noexcept
{
    return !pImpl->mClientIdentifier.empty();
}

/// Credentials
void MQTTPublisherOptions::setUserName(const std::string &userName)
{
    pImpl->mUserName = userName;
}

std::string MQTTPublisherOptions::getUserName() const noexcept
{
    return pImpl->mUserName;
}

void MQTTPublisherOptions::setPassword(const std::string &password)
{
    pImpl->mPassword = password;
}

std::string MQTTPublisherOptions::getPassword() const noexcept
{
    return pImpl->mPassword;
}

/// Protocol
void MQTTPublisherOptions::setProtocolVersion(
    const ProtocolVersion version) noexcept
{
    pImpl->mProtocolVersion = version;
}

MQTTPublisherOptions::ProtocolVersion
    MQTTPublisherOptions::getProtocolVersion() const noexcept
{
    return pImpl->mProtocolVersion;
}

/// Keep alive
void MQTTPublisherOptions::setKeepAlive(const std::chrono::seconds &keepAlive)
{
    if (keepAlive < std::chrono::seconds {5} ||
        keepAlive > std::chrono::seconds {65535})
    {
        throw std::invalid_argument("Keep alive must be in [5, 65535] s");
    }
    pImpl->mKeepAlive = keepAlive;
}

std::chrono::seconds MQTTPublisherOptions::getKeepAlive() const noexcept
{
    return pImpl->mKeepAlive;
}

/// Reconnect
void MQTTPublisherOptions::setReconnectDelay(
    const std::chrono::seconds &delay,
    const std::chrono::seconds &maximumDelay)
{
    if (delay <= std::chrono::seconds {0})
    {
        throw std::invalid_argument("Reconnect delay must be positive");
    }
    if (maximumDelay < delay)
    {
        throw std::invalid_argument(
            "Maximum reconnect delay cannot be less than reconnect delay");
    }
    pImpl->mReconnectDelay = delay;
    pImpl->mMaximumReconnectDelay = maximumDelay;
}

std::chrono::seconds MQTTPublisherOptions::getReconnectDelay() const noexcept
{
    return pImpl->mReconnectDelay;
}

std::chrono::seconds
    MQTTPublisherOptions::getMaximumReconnectDelay() const noexcept
{
    return pImpl->mMaximumReconnectDelay;
}

/// TLS
void MQTTPublisherOptions::setCertificateAuthorityFile(
    const std::filesystem::path &file)
{
    requireFile(file, "Certificate authority file");
    pImpl->mCertificateAuthorityFile = file;
}

std::filesystem::path
    MQTTPublisherOptions::getCertificateAuthorityFile() const noexcept
{
    return pImpl->mCertificateAuthorityFile;
}

void MQTTPublisherOptions::setCertificateAuthorityPath(
    const std::filesystem::path &path)
{
    if (!std::filesystem::is_directory(path))
    {
        throw std::invalid_argument(
            std::format("Certificate authority directory {} does not exist",
                        path.string()));
    }
    pImpl->mCertificateAuthorityPath = path;
}

std::filesystem::path
    MQTTPublisherOptions::getCertificateAuthorityPath() const noexcept
{
    return pImpl->mCertificateAuthorityPath;
}

void MQTTPublisherOptions::enableOSCertificates() noexcept
{
    pImpl->mUseOSCertificates = true;
}

void MQTTPublisherOptions::disableOSCertificates() noexcept
{
    pImpl->mUseOSCertificates = false;
}

bool MQTTPublisherOptions::useOSCertificates() const noexcept
{
    return pImpl->mUseOSCertificates;
}

void MQTTPublisherOptions::setClientCertificate(
    const std::filesystem::path &certificateFile,
    const std::filesystem::path &keyFile)
{
    requireFile(certificateFile, "Client certificate file");
    requireFile(keyFile, "Client key file");
    pImpl->mCertificateFile = certificateFile;
    pImpl->mKeyFile = keyFile;
}

std::filesystem::path MQTTPublisherOptions::getCertificateFile() const noexcept
{
    return pImpl->mCertificateFile;
}

std::filesystem::path MQTTPublisherOptions::getKeyFile() const noexcept
{
    return pImpl->mKeyFile;
}

bool MQTTPublisherOptions::useTLS() const noexcept
{
    return pImpl->mUseOSCertificates ||
           !pImpl->mCertificateAuthorityFile.empty() ||
           !pImpl->mCertificateAuthorityPath.empty() ||
           !pImpl->mCertificateFile.empty();
}

/// Topic
void MQTTPublisherOptions::setTopic(const std::string &topic)
{
    if (topic.empty()){throw std::invalid_argument("Topic is empty");}
    if (topic.find_first_of("+#") != std::string::npos)
    {
        throw std::invalid_argument(
            "Cannot publish to a topic with wildcards: " + topic);
    }
    pImpl->mTopic = topic;
}

std::string MQTTPublisherOptions::getTopic() const
{
    if (!pImpl->mTopic.empty()){return pImpl->mTopic;}
    if (!hasClientIdentifier())
    {
        throw std::runtime_error("Neither topic nor client identifier set");
    }
    return std::format("{}/{}", pImpl->mTopicPrefix,
                       pImpl->mClientIdentifier);
}

void MQTTPublisherOptions::setTopicPrefix(const std::string &prefixIn)
{
    auto prefix = prefixIn;
    while (!prefix.empty() && prefix.back() == '/'){prefix.pop_back();}
    if (prefix.empty()){throw std::invalid_argument("Topic prefix is empty");}
    if (prefix.find_first_of("+#") != std::string::npos)
    {
        throw std::invalid_argument(
            "Topic prefix cannot have wildcards: " + prefixIn);
    }
    pImpl->mTopicPrefix = prefix;
}

std::string MQTTPublisherOptions::getTopicPrefix() const noexcept
{
    return pImpl->mTopicPrefix;
}

/// QoS
void MQTTPublisherOptions::setQualityOfService(
    const QualityOfService qos) noexcept
{
    pImpl->mQualityOfService = qos;
}

MQTTPublisherOptions::QualityOfService
    MQTTPublisherOptions::getQualityOfService() const noexcept
{
    return pImpl->mQualityOfService;
}

/// In flight
void MQTTPublisherOptions::setMaximumMessagesInFlight(const int maximum)
{
    if (maximum < 1)
    {
        throw std::invalid_argument("Maximum in-flight messages must be positive");
    }
    pImpl->mMaximumMessagesInFlight = maximum;
}

int MQTTPublisherOptions::getMaximumMessagesInFlight() const noexcept
{
    return pImpl->mMaximumMessagesInFlight;
}

/// Batching
void MQTTPublisherOptions::setMaximumPayloadSize(const int bytes)
{
    if (bytes < 1)
    {
        throw std::invalid_argument("Maximum payload size must be positive");
    }
    pImpl->mMaximumPayloadSize = bytes;
}

int MQTTPublisherOptions::getMaximumPayloadSize() const noexcept
{
    return pImpl->mMaximumPayloadSize;
}

void MQTTPublisherOptions::setMaximumBatchDelay(
    const std::chrono::milliseconds &delay)
{
    if (delay < std::chrono::milliseconds {0})
    {
        throw std::invalid_argument("Maximum batch delay cannot be negative");
    }
    pImpl->mMaximumBatchDelay = delay;
}

std::chrono::milliseconds
    MQTTPublisherOptions::getMaximumBatchDelay() const noexcept
{
    return pImpl->mMaximumBatchDelay;
}

void MQTTPublisherOptions::setMaximumQueuedBytes(const int64_t bytes)
{
    if (bytes < 1)
    {
        throw std::invalid_argument("Maximum queued bytes must be positive");
    }
    pImpl->mMaximumQueuedBytes = bytes;
}

int64_t MQTTPublisherOptions::getMaximumQueuedBytes() const noexcept
{
    return pImpl->mMaximumQueuedBytes;
}

///--------------------------------------------------------------------------///
///                            From initialization file                      ///
///--------------------------------------------------------------------------///

MQTTPublisherOptions MQTTPublisherOptions::fromInitializationFile(
    const std::filesystem::path &iniFile,
    const std::string &sectionIn,
    std::shared_ptr<spdlog::logger> logger)
{
    if (logger == nullptr){logger = spdlog::default_logger();}
    if (!std::filesystem::exists(iniFile))
    {
        throw std::invalid_argument(iniFile.string() + " does not exist");
    }
    auto sectionName = sectionIn;
    if (sectionName.empty()){sectionName = "MQTT";}
    if (sectionName.back() == '.'){sectionName.pop_back();}
    const std::string section{sectionName + "."};

    boost::property_tree::ptree propertyTree;
    boost::property_tree::ini_parser::read_ini(iniFile.string(), propertyTree);

    MQTTPublisherOptions options;
    // Provider
    auto provider
        = propertyTree.get<std::string> (section + "provider", "generic");
    if (provider == "aws")
    {
        options.setProvider(Provider::AWSIoTCore);
    }
    else if (provider == "generic")
    {
        options.setProvider(Provider::Generic);
    }
    else
    {
        throw std::invalid_argument(
            std::format("{}provider {} must be aws or generic",
                        section, provider));
    }
    // Connection
    options.setHost(propertyTree.get<std::string> (section + "host"));
    auto port = propertyTree.get<int> (section + "port", options.getPort());
    if (port < 1 || port > std::numeric_limits<uint16_t>::max())
    {
        throw std::invalid_argument(
            std::format("Port {} must be in range [1,{}]",
                        port, std::numeric_limits<uint16_t>::max()));
    }
    options.setPort(static_cast<uint16_t> (port));
    options.setClientIdentifier(
        propertyTree.get<std::string> (section + "clientIdentifier"));
    options.setUserName(
        propertyTree.get<std::string> (section + "userName", ""));
    options.setPassword(
        propertyTree.get<std::string> (section + "password", ""));
    auto protocolVersion
        = propertyTree.get<std::string> (section + "protocolVersion", "3.1.1");
    if (protocolVersion == "3.1.1")
    {
        options.setProtocolVersion(ProtocolVersion::V311);
    }
    else if (protocolVersion == "5")
    {
        options.setProtocolVersion(ProtocolVersion::V5);
    }
    else
    {
        throw std::invalid_argument(
            std::format("{}protocolVersion {} must be 3.1.1 or 5",
                        section, protocolVersion));
    }
    options.setKeepAlive(std::chrono::seconds {
        propertyTree.get<int> (section + "keepAlive",
                               static_cast<int> (options.getKeepAlive().count()))});
    options.setReconnectDelay(
        std::chrono::seconds {
            propertyTree.get<int> (section + "reconnectDelay",
                static_cast<int> (options.getReconnectDelay().count()))},
        std::chrono::seconds {
            propertyTree.get<int> (section + "maximumReconnectDelay",
                static_cast<int> (options.getMaximumReconnectDelay().count()))});

    // TLS
    auto caFile
        = propertyTree.get<std::string> (section + "certificateAuthorityFile", "");
    if (!caFile.empty())
    {
        options.setCertificateAuthorityFile(resolvePath(caFile, iniFile));
    }
    auto caPath
        = propertyTree.get<std::string> (section + "certificateAuthorityPath", "");
    if (!caPath.empty())
    {
        options.setCertificateAuthorityPath(resolvePath(caPath, iniFile));
    }
    if (propertyTree.get<bool> (section + "useOSCertificates", false))
    {
        options.enableOSCertificates();
    }
    auto certificateFile
        = propertyTree.get<std::string> (section + "certificateFile", "");
    auto keyFile = propertyTree.get<std::string> (section + "keyFile", "");
    if (!certificateFile.empty() || !keyFile.empty())
    {
        if (certificateFile.empty() || keyFile.empty())
        {
            throw std::invalid_argument(
                std::format("Both {}certificateFile and {}keyFile must be set",
                            section, section));
        }
        options.setClientCertificate(resolvePath(certificateFile, iniFile),
                                     resolvePath(keyFile, iniFile));
    }

    // Delivery
    auto topicPrefix
        = propertyTree.get<std::string> (section + "topicPrefix", "");
    if (!topicPrefix.empty()){options.setTopicPrefix(topicPrefix);}
    auto topic = propertyTree.get<std::string> (section + "topic", "");
    if (!topic.empty()){options.setTopic(topic);}
    auto qos = propertyTree.get<int> (section + "qos", 1);
    if (qos < 0 || qos > 1)
    {
        throw std::invalid_argument(
            std::format("{}qos {} must be 0 or 1", section, qos));
    }
    options.setQualityOfService(static_cast<QualityOfService> (qos));
    options.setMaximumMessagesInFlight(
        propertyTree.get<int> (section + "maximumMessagesInFlight",
                               options.getMaximumMessagesInFlight()));

    // Batching
    options.setMaximumPayloadSize(
        propertyTree.get<int> (section + "maximumPayloadSize",
                               options.getMaximumPayloadSize()));
    options.setMaximumBatchDelay(std::chrono::milliseconds {
        propertyTree.get<int64_t> (section + "maximumBatchDelayMilliseconds",
                                   options.getMaximumBatchDelay().count())});
    options.setMaximumQueuedBytes(
        propertyTree.get<int64_t> (section + "maximumQueuedBytes",
                                   options.getMaximumQueuedBytes()));

    // Flag typos
    const std::set<std::string> knownKeys{"provider",
                                          "host",
                                          "port",
                                          "clientIdentifier",
                                          "userName",
                                          "password",
                                          "protocolVersion",
                                          "keepAlive",
                                          "reconnectDelay",
                                          "maximumReconnectDelay",
                                          "certificateAuthorityFile",
                                          "certificateAuthorityPath",
                                          "useOSCertificates",
                                          "certificateFile",
                                          "keyFile",
                                          "topic",
                                          "topicPrefix",
                                          "qos",
                                          "maximumMessagesInFlight",
                                          "maximumPayloadSize",
                                          "maximumBatchDelayMilliseconds",
                                          "maximumQueuedBytes"};
    if (auto sectionTree = propertyTree.get_child_optional(sectionName))
    {
        for (const auto &item : *sectionTree)
        {
            if (!knownKeys.contains(item.first))
            {
                SPDLOG_LOGGER_WARN(logger, "Ignoring unknown key {}{} in {}",
                                   section, item.first, iniFile.string());
            }
        }
    }
    options.validate();
    return options;
}
