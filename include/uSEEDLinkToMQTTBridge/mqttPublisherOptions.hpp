#ifndef USEEDLINK_TO_MQTT_BRIDGE_MQTT_PUBLISHER_OPTIONS_HPP
#define USEEDLINK_TO_MQTT_BRIDGE_MQTT_PUBLISHER_OPTIONS_HPP
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <memory>
#include <string>
namespace spdlog
{
 class logger;
}
namespace USEEDLinkToMQTTBridge
{
/// @class MQTTPublisherOptions "mqttPublisherOptions.hpp"
/// @brief Defines the options for the MQTT client that publishes the
///        miniSEED records.
/// @copyright Ben Baker (University of Utah) distributed under the
///            MIT NO AI license.
class MQTTPublisherOptions
{
public:
    /// @brief The MQTT protocol version.
    enum class ProtocolVersion
    {
        V311, /*!< MQTT 3.1.1. */
        V5    /*!< MQTT 5. */
    };
    /// @brief The delivery guarantee.
    /// @note AWS IoT Core does not support exactly once (QoS 2); it
    ///       disconnects clients that use it.
    enum class QualityOfService
    {
        AtMostOnce = 0,  /*!< Fire and forget. */
        AtLeastOnce = 1  /*!< Resent until acknowledged.  Duplicates
                              are possible. */
    };
    /// @brief The broker's operator.  This sets defaults and adds checks.
    enum class Provider
    {
        Generic,   /*!< Any MQTT broker - e.g., a local mosquitto. */
        AWSIoTCore /*!< AWS IoT Core.  Requires an X.509 client certificate
                        on port 8883. */
    };
public:
    /// @name Constructors
    /// @{

    /// @brief Constructor.
    MQTTPublisherOptions();
    /// @brief Copy constructor.
    MQTTPublisherOptions(const MQTTPublisherOptions &options);
    /// @brief Move constructor.
    MQTTPublisherOptions(MQTTPublisherOptions &&options) noexcept;
    /// @}

    /// @name Operators
    /// @{

    /// @brief Copy assignment.
    MQTTPublisherOptions& operator=(const MQTTPublisherOptions &options);
    /// @brief Move assignment.
    MQTTPublisherOptions& operator=(MQTTPublisherOptions &&options) noexcept;
    /// @}

    /// @name Connection
    /// @{

    /// @brief Sets the broker's operator.
    void setProvider(Provider provider) noexcept;
    /// @result The broker's operator.  By default this is generic.
    [[nodiscard]] Provider getProvider() const noexcept;

    /// @brief Sets the broker's host - e.g., the AWS IoT Core endpoint
    ///        from aws iot describe-endpoint --endpoint-type iot:Data-ATS
    /// @throws std::invalid_argument if the host is empty.
    void setHost(const std::string &host);
    /// @result The broker's host.
    /// @throws std::runtime_error if \c hasHost() is false.
    [[nodiscard]] std::string getHost() const;
    /// @result True indicates the host was set.
    [[nodiscard]] bool hasHost() const noexcept;

    /// @brief Sets the broker's port.
    /// @throws std::invalid_argument if the port is 0.
    void setPort(uint16_t port);
    /// @result The broker's port.  By default this is 8883 (MQTT over TLS).
    [[nodiscard]] uint16_t getPort() const noexcept;

    /// @brief Sets the client identifier.  For AWS IoT Core this is the
    ///        thing name and must be allowed by the iot:Connect policy.
    /// @throws std::invalid_argument if the identifier is empty.
    void setClientIdentifier(const std::string &identifier);
    /// @result The client identifier.
    /// @throws std::runtime_error if \c hasClientIdentifier() is false.
    [[nodiscard]] std::string getClientIdentifier() const;
    /// @result True indicates the client identifier was set.
    [[nodiscard]] bool hasClientIdentifier() const noexcept;

    /// @brief Sets the user name.  This is not used with AWS IoT Core
    ///        X.509 authentication.
    void setUserName(const std::string &userName);
    /// @result The user name.  This is empty by default.
    [[nodiscard]] std::string getUserName() const noexcept;
    /// @brief Sets the password - e.g., a SAS token.  This is not required
    ///        when authenticating with an X.509 certificate.
    void setPassword(const std::string &password);
    /// @result The password.  This is empty by default.
    [[nodiscard]] std::string getPassword() const noexcept;

    /// @brief Sets the protocol version.
    void setProtocolVersion(ProtocolVersion version) noexcept;
    /// @result The protocol version.  By default this is MQTT 3.1.1.
    [[nodiscard]] ProtocolVersion getProtocolVersion() const noexcept;

    /// @brief Sets the keep alive interval.
    /// @throws std::invalid_argument if this is not in the range [5, 65535].
    void setKeepAlive(const std::chrono::seconds &keepAlive);
    /// @result The keep alive interval.  By default this is 60 seconds.
    [[nodiscard]] std::chrono::seconds getKeepAlive() const noexcept;

    /// @brief Sets the reconnect delay.  The delay doubles on each failed
    ///        attempt until the maximum is reached.
    /// @throws std::invalid_argument if the delay is not positive or the
    ///         maximum is less than the delay.
    void setReconnectDelay(const std::chrono::seconds &delay,
                           const std::chrono::seconds &maximumDelay);
    /// @result The initial reconnect delay.  By default this is 1 second.
    [[nodiscard]] std::chrono::seconds getReconnectDelay() const noexcept;
    /// @result The maximum reconnect delay.  By default this is 60 seconds.
    [[nodiscard]] std::chrono::seconds getMaximumReconnectDelay() const noexcept;
    /// @}

    /// @name Transport Layer Security
    /// @{

    /// @brief Sets the certificate authority file used to verify the broker.
    /// @throws std::invalid_argument if the file does not exist.
    void setCertificateAuthorityFile(const std::filesystem::path &file);
    /// @result The certificate authority file.  This is empty by default.
    [[nodiscard]] std::filesystem::path getCertificateAuthorityFile() const noexcept;
    /// @brief Sets the directory of certificate authorities used to verify
    ///        the broker - e.g., /etc/ssl/certs.
    /// @throws std::invalid_argument if the directory does not exist.
    void setCertificateAuthorityPath(const std::filesystem::path &path);
    /// @result The certificate authority directory.  This is empty by default.
    [[nodiscard]] std::filesystem::path getCertificateAuthorityPath() const noexcept;
    /// @brief Verifies the broker with the operating system's certificates.
    void enableOSCertificates() noexcept;
    /// @brief Does not use the operating system's certificates.
    void disableOSCertificates() noexcept;
    /// @result True indicates the operating system's certificates are used.
    ///         By default this is false.
    [[nodiscard]] bool useOSCertificates() const noexcept;

    /// @brief Sets this client's X.509 certificate and private key.
    /// @param[in] certificateFile  The client's (PEM) certificate.
    /// @param[in] keyFile          The client's (PEM) private key.
    /// @throws std::invalid_argument if either file does not exist.
    void setClientCertificate(const std::filesystem::path &certificateFile,
                              const std::filesystem::path &keyFile);
    /// @result The client certificate.  This is empty by default.
    [[nodiscard]] std::filesystem::path getCertificateFile() const noexcept;
    /// @result The client's private key.  This is empty by default.
    [[nodiscard]] std::filesystem::path getKeyFile() const noexcept;

    /// @result True indicates any TLS option is set so the connection
    ///         will be encrypted.
    [[nodiscard]] bool useTLS() const noexcept;
    /// @}

    /// @name Delivery
    /// @{

    /// @brief Sets the topic to which records are published.
    /// @throws std::invalid_argument if the topic is empty or has wildcards.
    void setTopic(const std::string &topic);
    /// @result The topic.  If not set then this is
    ///         <topicPrefix>/<clientIdentifier> - e.g.,
    ///         mseed-packets/aggnode-uvu-01.
    /// @throws std::runtime_error if neither the topic nor the client
    ///         identifier were set.
    [[nodiscard]] std::string getTopic() const;
    /// @brief Sets the prefix of the default topic.
    /// @throws std::invalid_argument if the prefix is empty or has wildcards.
    void setTopicPrefix(const std::string &prefix);
    /// @result The prefix of the default topic.  By default this is
    ///         mseed-packets.
    [[nodiscard]] std::string getTopicPrefix() const noexcept;

    /// @brief Sets the delivery guarantee.
    void setQualityOfService(QualityOfService qos) noexcept;
    /// @result The delivery guarantee.  By default this is at least once.
    [[nodiscard]] QualityOfService getQualityOfService() const noexcept;

    /// @brief Sets the maximum number of messages awaiting acknowledgment
    ///        on the wire.
    /// @throws std::invalid_argument if this is not positive.
    void setMaximumMessagesInFlight(int maximum);
    /// @result The maximum number of in-flight messages.  By default this
    ///         is 20.
    [[nodiscard]] int getMaximumMessagesInFlight() const noexcept;
    /// @}

    /// @name Batching
    /// @{

    /// @brief Records are concatenated into a message until adding another
    ///        record would exceed this size.  A record larger than this is
    ///        sent by itself.
    /// @note AWS IoT Core meters messages in 5 KB increments.
    /// @throws std::invalid_argument if this is not positive.
    void setMaximumPayloadSize(int bytes);
    /// @result The maximum payload size in bytes.  By default this is 5120.
    [[nodiscard]] int getMaximumPayloadSize() const noexcept;

    /// @brief A partial batch is sent once its oldest record has waited
    ///        this long.
    /// @throws std::invalid_argument if this is negative.
    void setMaximumBatchDelay(const std::chrono::milliseconds &delay);
    /// @result The maximum batch delay.  By default this is 1 second.
    [[nodiscard]] std::chrono::milliseconds getMaximumBatchDelay() const noexcept;

    /// @brief Caps the bytes held in memory while waiting for the broker
    ///        (e.g., during an outage).  Past this new messages are dropped.
    /// @throws std::invalid_argument if this is not positive.
    void setMaximumQueuedBytes(int64_t bytes);
    /// @result The maximum number of queued bytes.  By default this is 64 MiB.
    [[nodiscard]] int64_t getMaximumQueuedBytes() const noexcept;
    /// @}

    /// @brief Checks that the options are complete and consistent - e.g., a
    ///        host and client identifier are set and, for AWS IoT Core, a
    ///        client certificate and port 8883 are used.
    /// @throws std::invalid_argument describing the first problem found.
    void validate() const;

    /// @brief Loads the options from an initialization file.  For example:
    ///        [MQTT]
    ///        provider=aws
    ///        host=xxxxxxxxxxxxxx-ats.iot.us-west-2.amazonaws.com
    ///        port=8883
    ///        clientIdentifier=aggnode-uvu-01
    ///        useOSCertificates=true
    ///        certificateFile=/path/to/aggnode-uvu-01.crt
    ///        keyFile=/path/to/aggnode-uvu-01.key
    ///        qos=1
    ///        maximumBatchDelayMilliseconds=1000
    ///        The topic is then mseed-packets/aggnode-uvu-01.
    /// @param[in] iniFile  The initialization file.  Relative paths in it
    ///                     are relative to the file's directory.
    /// @param[in] section  The section with the MQTT options.
    /// @param[in] logger   Warns about unknown keys.  If null then the spdlog
    ///                     default logger is used.
    /// @throws std::invalid_argument if the file does not exist or an
    ///         option is invalid - see also \c validate().
    [[nodiscard]] static MQTTPublisherOptions
        fromInitializationFile(const std::filesystem::path &iniFile,
                               const std::string &section = "MQTT",
                               std::shared_ptr<spdlog::logger> logger = nullptr);

    /// @name Destructors
    /// @{

    /// @brief Resets the class.
    void clear() noexcept;
    /// @brief Destructor.
    ~MQTTPublisherOptions();
    /// @}
private:
    class MQTTPublisherOptionsImpl;
    std::unique_ptr<MQTTPublisherOptionsImpl> pImpl;
};
}
#endif
