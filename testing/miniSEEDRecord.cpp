#include <stdexcept>
#include <string>
#include <vector>
#include <catch2/catch_message.hpp>
#include <catch2/catch_test_macros.hpp>
#include <catch2/generators/catch_generators.hpp>
#include "uSEEDLinkToMQTTBridge/miniSEEDRecord.hpp"
#include "testRecords.hpp"

using USEEDLinkToMQTTBridge::MiniSEEDRecord;

namespace
{
std::vector<char> toVector(const std::string &packed)
{
    return {packed.begin(), packed.end()};
}
}

TEST_CASE("USEEDLinkToMQTTBridge::MiniSEEDRecord", "[miniSEEDRecord]")
{
    const auto version = GENERATE(2, 3);
    CAPTURE(version);
    const auto packed = packMiniSEED(4, version, 50, 512);

    SECTION("Valid record")
    {
        const MiniSEEDRecord record{"127.0.0.1:18000", toVector(packed), 42};
        REQUIRE(record.getServer() == "127.0.0.1:18000");
        REQUIRE(record.getSequenceNumber() == 42);
        REQUIRE(record.getSourceIdentifier() == "FDSN:UU_FORK_01_H_H_Z");
        REQUIRE(record.getStationIdentifier() == "UU_FORK");
        REQUIRE(std::string(record.getData().begin(), record.getData().end())
             == packed);
    }
    SECTION("Extra bytes are kept, not judged")
    {
        const auto extra = packed + std::string(64, '\0');
        const MiniSEEDRecord record{"server", toVector(extra), 1};
        REQUIRE(record.getSourceIdentifier() == "FDSN:UU_FORK_01_H_H_Z");
        REQUIRE(std::string(record.getData().begin(), record.getData().end())
             == extra);
    }
    SECTION("Invalid")
    {
        REQUIRE_THROWS_AS(MiniSEEDRecord("", toVector(packed), 1),
                          std::invalid_argument);
        REQUIRE_THROWS_AS(MiniSEEDRecord("server", {}, 1),
                          std::invalid_argument);
        // Truncated
        REQUIRE_THROWS_AS(
            MiniSEEDRecord("server",
                           toVector(packed.substr(0, packed.size() - 10)), 1),
            std::invalid_argument);
        // Not miniSEED
        REQUIRE_THROWS_AS(
            MiniSEEDRecord("server", toVector(std::string(512, 'x')), 1),
            std::invalid_argument);
    }
}

TEST_CASE("USEEDLinkToMQTTBridge::MiniSEEDRecord does not check the CRC",
          "[miniSEEDRecord]")
{
    auto packed = packMiniSEED(4, 3, 50, 512);
    packed.back() = static_cast<char> (packed.back() ^ 0x5A); // Corrupt data
    const MiniSEEDRecord record{"server", toVector(packed), 1};
    REQUIRE(record.getSourceIdentifier() == "FDSN:UU_FORK_01_H_H_Z");
    REQUIRE(std::string(record.getData().begin(), record.getData().end())
         == packed);
}
