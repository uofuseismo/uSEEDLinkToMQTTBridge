#include <array>
#include <cstdint>
#include <format>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>
#include <libmseed.h>
#include "uSEEDLinkToMQTTBridge/miniSEEDRecord.hpp"

using namespace USEEDLinkToMQTTBridge;

/// Constructor
MiniSEEDRecord::MiniSEEDRecord(const std::string &server,
                               std::vector<char> &&data,
                               const uint64_t sequenceNumber) :
    mServer(server),
    mData(std::move(data)),
    mSequenceNumber(sequenceNumber)
{
    if (mServer.empty()){throw std::invalid_argument("Server is empty");}
    if (mData.empty()){throw std::invalid_argument("Record is empty");}
    // Parse the header only (no sample unpacking and no CRC check) to get
    // the source identifier.  The data itself is forwarded as is; judging
    // it is the consumer's job.
    MS3Record *record{nullptr};
    constexpr uint32_t flags{0};
    constexpr int8_t verbose{0};
    auto rc = msr3_parse(mData.data(), mData.size(), &record, flags, verbose);
    if (rc != MS_NOERROR || record == nullptr)
    {
        msr3_free(&record); // No-op if null; sets record to null
        if (rc > 0)
        {
            throw std::invalid_argument(
                std::format("Could not parse miniSEED header: the record "
                            "needs {} more bytes than the {} given",
                            rc, mData.size()));
        }
        throw std::invalid_argument(
            std::format("Could not parse miniSEED header: {}",
                        ms_errorstr(rc)));
    }
    mSourceIdentifier = record->sid;
    msr3_free(&record); // Also sets record to null
}

/// Getters
const std::string &MiniSEEDRecord::getServer() const noexcept
{
    return mServer;
}

const std::vector<char> &MiniSEEDRecord::getData() const noexcept
{
    return mData;
}

uint64_t MiniSEEDRecord::getSequenceNumber() const noexcept
{
    return mSequenceNumber;
}

const std::string &MiniSEEDRecord::getSourceIdentifier() const noexcept
{
    return mSourceIdentifier;
}

std::string MiniSEEDRecord::getStationIdentifier() const
{
    std::array<char, LM_SIDLEN> network{};
    std::array<char, LM_SIDLEN> station{};
    if (ms_sid2nslc_n(mSourceIdentifier.c_str(),
                      network.data(), network.size(),
                      station.data(), station.size(),
                      nullptr, 0, nullptr, 0) != 0)
    {
        throw std::runtime_error("Could not split source identifier "
                               + mSourceIdentifier);
    }
    return std::string {network.data()} + "_" + station.data();
}
