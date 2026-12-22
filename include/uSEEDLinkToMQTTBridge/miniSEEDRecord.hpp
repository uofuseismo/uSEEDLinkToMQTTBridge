#ifndef USEEDLINK_TO_MQTT_BRIDGE_MINISEED_RECORD_HPP
#define USEEDLINK_TO_MQTT_BRIDGE_MINISEED_RECORD_HPP
#include <cstdint>
#include <string>
#include <vector>
namespace USEEDLinkToMQTTBridge
{
/// @class MiniSEEDRecord "miniSEEDRecord.hpp"
/// @brief A miniSEED record exactly as it was received from a SEEDLink
///        server.  The record is not unpacked so that it can be forwarded
///        unaltered.  The header is parsed once, on construction, to
///        extract the source identifier; the data is otherwise not judged.
/// @copyright Ben Baker (University of Utah) distributed under the
///            MIT NO AI license.
class MiniSEEDRecord
{
public:
    /// @brief Constructor.
    /// @param[in] server          The SEEDLink server the record came from -
    ///                            e.g., 127.0.0.1:18000.
    /// @param[in] data            A miniSEED 2 or 3 record, header included.
    ///                            It is kept exactly as given.
    /// @param[in] sequenceNumber  The record's SEEDLink sequence number.
    /// @throws std::invalid_argument if the server is empty or libmseed
    ///         cannot parse the header to get the source identifier - e.g.,
    ///         the data is not miniSEED or is shorter than the header's
    ///         record length.  The miniSEED 3 CRC is not checked.
    MiniSEEDRecord(const std::string &server,
                   std::vector<char> &&data,
                   uint64_t sequenceNumber);
    /// @brief A record only exists once its data has been validated.
    MiniSEEDRecord() = delete;
    /// @brief Copy and move keep the validated contents.
    MiniSEEDRecord(const MiniSEEDRecord &) = default;
    MiniSEEDRecord(MiniSEEDRecord &&) noexcept = default;
    MiniSEEDRecord& operator=(const MiniSEEDRecord &) = default;
    MiniSEEDRecord& operator=(MiniSEEDRecord &&) noexcept = default;
    ~MiniSEEDRecord() = default;

    /// @result The SEEDLink server the record came from.  The sequence
    ///         number is only meaningful relative to this server.
    [[nodiscard]] const std::string &getServer() const noexcept;
    /// @result The raw miniSEED record.
    [[nodiscard]] const std::vector<char> &getData() const noexcept;
    /// @result The SEEDLink sequence number.
    /// @note This is the order in which the server received the packet.  It
    ///       is specific to that server, it is not time order, and it is not
    ///       contiguous for a subset of the server's streams.
    [[nodiscard]] uint64_t getSequenceNumber() const noexcept;
    /// @result The FDSN source identifier - e.g., FDSN:UU_FORK_01_H_H_Z.
    [[nodiscard]] const std::string &getSourceIdentifier() const noexcept;
    /// @result The network and station - e.g., UU_FORK.
    [[nodiscard]] std::string getStationIdentifier() const;
private:
    std::string mServer;
    std::vector<char> mData;
    uint64_t mSequenceNumber{0};
    std::string mSourceIdentifier;
};
}
#endif
