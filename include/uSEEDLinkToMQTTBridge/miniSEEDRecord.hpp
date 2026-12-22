#ifndef USEEDLINK_TO_MQTT_BRIDGE_MINISEED_RECORD_HPP
#define USEEDLINK_TO_MQTT_BRIDGE_MINISEED_RECORD_HPP
#include <cstdint>
#include <string>
#include <vector>
namespace USEEDLinkToMQTTBridge
{
/// @struct MiniSEEDRecord "miniSEEDRecord.hpp"
/// @brief A miniSEED record exactly as it was received from the SEEDLink
///        server.  The record is not unpacked so that it can be written
///        unaltered to, for example, another ringserver.
/// @copyright Ben Baker (University of Utah) distributed under the
///            MIT NO AI license.
struct MiniSEEDRecord
{
    /// The station identifier - e.g., UU_FORK.
    /// @note For SEEDLink v3 servers libslink extracts this from the record.
    std::string stationIdentifier;
    /// The raw miniSEED record.
    std::vector<char> data;
    /// The SEEDLink sequence number.
    uint64_t sequenceNumber{0};
    /// The miniSEED major version - i.e., 2 or 3.
    int version{2};
};
}
#endif
