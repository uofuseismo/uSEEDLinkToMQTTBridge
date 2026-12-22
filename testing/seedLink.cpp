#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <memory>
#include <sstream>
#include <stdexcept>
#include <string>
#include <chrono>
#include <vector>
#include "uSEEDLinkToMQTTBridge/seedLinkClientOptions.hpp"
#include "uSEEDLinkToMQTTBridge/streamSelector.hpp"
#include <spdlog/logger.h>
#include <spdlog/sinks/ostream_sink.h>
#include <catch2/catch_test_macros.hpp>
#include <catch2/matchers/catch_matchers.hpp>

TEST_CASE("USEEDLinkToMQTTBridge::StreamSelector",
          "[streamSelector]")
{
    namespace USD = USEEDLinkToMQTTBridge;
    USD::StreamSelector selector;
    const std::string network{"UU"};
    const std::string station{"*"};
    const std::string channel{"HH?"};
    REQUIRE_NOTHROW(selector.setNetwork(network));
    REQUIRE_NOTHROW(selector.setStation(station));
    REQUIRE(selector.getNetwork() == network);
    REQUIRE(selector.getStation() == station);
    SECTION("No location code")
    {
        selector.setSelector(channel, USD::StreamSelector::Type::Data);
        REQUIRE(selector.getSelector() == "HH?.D");
    }
    SECTION("Location code")
    {
        selector.setSelector("", "01", USD::StreamSelector::Type::Data);
        REQUIRE(selector.getSelector() == "01*.D");
    }
    SECTION("From String")
    {
        auto streamSelector
           = USD::StreamSelector::fromString(" UU bhu  hH?  01 d ");
        REQUIRE(streamSelector.getNetwork() == "UU");
        REQUIRE(streamSelector.getStation() == "BHU");
        REQUIRE(streamSelector.getSelector() == "01HH?.D");
    }
    SECTION("From String Network Only")
    {
        auto streamSelector = USD::StreamSelector::fromString("uu");
        REQUIRE(streamSelector.getNetwork() == "UU");
        REQUIRE(streamSelector.getStation() == "*");
        REQUIRE(streamSelector.getSelector() == "??*.*");
    }
    SECTION("From String Network and Station")
    {
        auto streamSelector = USD::StreamSelector::fromString("UU FORK");
        REQUIRE(streamSelector.getNetwork() == "UU");
        REQUIRE(streamSelector.getStation() == "FORK");
        REQUIRE(streamSelector.getSelector() == "??*.*");
    }
    SECTION("Invalid")
    {
        REQUIRE_THROWS(USD::StreamSelector::fromString("  "));
        REQUIRE_THROWS(USD::StreamSelector::fromString("UUU FORK"));
        REQUIRE_THROWS(selector.setNetwork("U"));
        REQUIRE_THROWS(selector.setStation(""));
    }
    SECTION("From String Location Code No Data Type")
    {
        auto streamSelector
           = USD::StreamSelector::fromString(" UU eLu  eH? 20  ");
        REQUIRE(streamSelector.getNetwork() == "UU");
        REQUIRE(streamSelector.getStation() == "ELU");
        REQUIRE(streamSelector.getSelector() == "20EH?.*");
    }
    SECTION("From String No Location Code")
    {
        auto streamSelector
           = USD::StreamSelector::fromString(" UU bhu  hH?  d ");
        REQUIRE(streamSelector.getNetwork() == "UU");
        REQUIRE(streamSelector.getStation() == "BHU");
        REQUIRE(streamSelector.getSelector() == "HH?.D");
    }
}

TEST_CASE("USEEDLinkToMQTTBridge::SEEDLinkClientOptions",
          "[clientOptions]")
{
    namespace USD = USEEDLinkToMQTTBridge;
    USD::SEEDLinkClientOptions clientOptions;
    SECTION("Defaults")
    {
        REQUIRE(clientOptions.getHost() == "rtserve.earthscope.org");
        REQUIRE(clientOptions.getPort() == 18000);
        REQUIRE(clientOptions.getNetworkReconnectDelayInSeconds() == std::chrono::seconds {30});
        REQUIRE(clientOptions.getNetworkTimeOutInSeconds() == std::chrono::seconds {300});
        REQUIRE(clientOptions.deleteStateFileOnStart() == false);
        REQUIRE(clientOptions.deleteStateFileOnStop() == false);
        REQUIRE(clientOptions.getStreamSelectors().empty() == true);
    }

    SECTION("Invalid")
    {
        REQUIRE_THROWS(clientOptions.setHost(" "));
        REQUIRE_THROWS(clientOptions.setNetworkTimeOutInSeconds(std::chrono::seconds {-1}));
        REQUIRE_THROWS(clientOptions.setNetworkReconnectDelayInSeconds(std::chrono::seconds {-1}));
        REQUIRE_THROWS(clientOptions.getStateFile());
        REQUIRE_THROWS(clientOptions.addStreamSelector(USD::StreamSelector {}));
    }

    SECTION("Duplicate selector")
    {
        auto selector = USD::StreamSelector::fromString("UU FORK HHZ 01 D");
        REQUIRE(clientOptions.addStreamSelector(selector));
        REQUIRE_FALSE(clientOptions.addStreamSelector(selector));
        REQUIRE(clientOptions.getStreamSelectors().size() == 1);
    }

    SECTION("Options")
    {
        const std::string host{"localhost"};
        const uint16_t port{54321};
        const std::chrono::seconds reconnectDelay{25};
        const std::chrono::seconds networkTimeOut{50};
        std::vector<USD::StreamSelector> selectors;

        USD::StreamSelector selector1;
        const std::string network1{"UU"};
        const std::string station1{"*"};
        REQUIRE_NOTHROW(selector1.setNetwork(network1));
        REQUIRE_NOTHROW(selector1.setStation(station1));

        USD::StreamSelector selector2;
        const std::string network2{"WY"};
        const std::string station2{"YHB"};
        const std::string channel2{"HH?"};
        REQUIRE_NOTHROW(selector2.setNetwork(network2));
        REQUIRE_NOTHROW(selector2.setStation(station2));
        selector2.setSelector(channel2, "01", USD::StreamSelector::Type::Data);

        selectors.push_back(selector1);
        selectors.push_back(selector2);

        clientOptions.setHost(host);
        clientOptions.setPort(port);
        clientOptions.setNetworkReconnectDelayInSeconds(reconnectDelay);
        clientOptions.setNetworkTimeOutInSeconds(networkTimeOut);
        clientOptions.enableDeleteStateFileOnStart();
        clientOptions.enableDeleteStateFileOnStop();
        for (const auto &s : selectors)
        {
            REQUIRE(clientOptions.addStreamSelector(s));
        }
        REQUIRE(clientOptions.getHost() == host);
        REQUIRE(clientOptions.getPort() == port);
        REQUIRE(clientOptions.getNetworkReconnectDelayInSeconds() == reconnectDelay);
        REQUIRE(clientOptions.getNetworkTimeOutInSeconds() == networkTimeOut);
        REQUIRE(clientOptions.deleteStateFileOnStart() == true);
        REQUIRE(clientOptions.deleteStateFileOnStop() == true);
        auto selectorsBack = clientOptions.getStreamSelectors();
        REQUIRE(selectorsBack.size() == 2);
        bool okay{true};
        for (int i = 0; i < 2; ++i)
        {
            auto s = selectorsBack.at(i);
            if (s.getNetwork() == "WY")
            {
                REQUIRE(s.getStation() == "YHB");
                REQUIRE(s.getSelector() == "01HH?.D");
            }
            else if (s.getNetwork() == "UU")
            {
                REQUIRE(s.getStation() == "*");
            }
            else
            {
               okay = false;
            }
        }
        REQUIRE(okay == true);
    }
}

namespace
{
/// Writes an ini file to a unique temporary directory that is cleaned up
class TemporaryIniFile
{
public:
    explicit TemporaryIniFile(const std::string &contents)
    {
        auto name = (std::filesystem::temp_directory_path()
                   / "seedLinkIniXXXXXX").string();
        if (::mkdtemp(name.data()) == nullptr)
        {
            throw std::runtime_error("mkdtemp failed");
        }
        directory = name;
        path = directory / "test.ini";
        std::ofstream file(path);
        file << contents;
    }
    ~TemporaryIniFile(){std::filesystem::remove_all(directory);}
    TemporaryIniFile(const TemporaryIniFile &) = delete;
    TemporaryIniFile& operator=(const TemporaryIniFile &) = delete;
    std::filesystem::path directory;
    std::filesystem::path path;
};
}

TEST_CASE("USEEDLinkToMQTTBridge::SEEDLinkClientOptions from ini",
          "[clientOptions]")
{
    namespace USD = USEEDLinkToMQTTBridge;
    std::ostringstream log;
    auto logger = std::make_shared<spdlog::logger>
                  ("iniTest",
                   std::make_shared<spdlog::sinks::ostream_sink_mt> (log));
    SECTION("Everything")
    {
        const TemporaryIniFile ini{R"""([SEEDLinkClient]
host=LocalHost
port=18001
stateFile=STATE_DIRECTORY/sub/state.txt
deleteStateFileOnStart=true
deleteStateFileOnStop=true
stateFileUpdateIntervalInPackets=7
data_selector_1 = UU FORK HH? 01 D
data_selector_2 = WY YHB HH? 01 D | UU CTU EN? 01 D,
)"""};
        // Point the state file into the temporary directory
        std::ifstream in(ini.path);
        std::stringstream text;
        text << in.rdbuf();
        auto contents = text.str();
        contents.replace(contents.find("STATE_DIRECTORY"),
                         std::string {"STATE_DIRECTORY"}.size(),
                         ini.directory.string());
        std::ofstream(ini.path) << contents;

        auto options = USD::SEEDLinkClientOptions::fromInitializationFile(
                           ini.path, "SEEDLinkClient", logger);
        REQUIRE(options.getHost() == "localhost");
        REQUIRE(options.getPort() == 18001);
        REQUIRE(options.getStateFile() == ini.directory / "sub/state.txt");
        REQUIRE(std::filesystem::exists(ini.directory / "sub"));
        REQUIRE(options.deleteStateFileOnStart());
        REQUIRE(options.deleteStateFileOnStop());
        REQUIRE(options.getStateFileUpdateIntervalInPackets() == 7);
        auto selectors = options.getStreamSelectors();
        REQUIRE(selectors.size() == 3);
        REQUIRE(selectors.at(0).getStation() == "FORK");
        REQUIRE(selectors.at(1).getStation() == "YHB");
        REQUIRE(selectors.at(2).getStation() == "CTU");
        REQUIRE(selectors.at(2).getSelector() == "01EN?.D");
        REQUIRE(log.str().empty());
    }
    SECTION("Relative state file")
    {
        const TemporaryIniFile ini{
            "[SEEDLinkClient]\nhost=localhost\nstateFile=state/s.txt\n"};
        REQUIRE(std::filesystem::current_path() != ini.directory);
        auto options = USD::SEEDLinkClientOptions::fromInitializationFile(
                           ini.path, "SEEDLinkClient", logger);
        const auto expected
            = (std::filesystem::absolute(ini.directory) / "state/s.txt")
              .lexically_normal();
        REQUIRE(options.getStateFile() == expected);
        REQUIRE(std::filesystem::exists(expected.parent_path()));
    }
    SECTION("Defaults")
    {
        const TemporaryIniFile ini{"[SEEDLinkClient]\nhost=localhost\n"};
        auto options = USD::SEEDLinkClientOptions::fromInitializationFile(
                           ini.path, "SEEDLinkClient", logger);
        REQUIRE(options.getPort() == 18000);
        REQUIRE_FALSE(options.hasStateFile());
        REQUIRE(options.getStreamSelectors().empty());
    }
    SECTION("Selector order and gap warning")
    {
        const TemporaryIniFile ini{R"""([Custom]
host=localhost
data_selector_10 = UU CTU
data_selector_3 = UU FORK
data_selector_1 = UU ALP
)"""};
        auto options = USD::SEEDLinkClientOptions::fromInitializationFile(
                           ini.path, "Custom", logger);
        auto selectors = options.getStreamSelectors();
        REQUIRE(selectors.size() == 3);
        // Numeric, not lexical, order
        REQUIRE(selectors.at(0).getStation() == "ALP");
        REQUIRE(selectors.at(1).getStation() == "FORK");
        REQUIRE(selectors.at(2).getStation() == "CTU");
        const auto text = log.str();
        REQUIRE(text.find("Custom.data_selector_3 follows Custom.data_selector_1")
             != std::string::npos);
        REQUIRE(text.find("Custom.data_selector_10 follows Custom.data_selector_3")
             != std::string::npos);
    }
    SECTION("Unknown key warning")
    {
        const TemporaryIniFile ini{
            "[SEEDLinkClient]\nhost=localhost\nupdateInterval=30\n"};
        REQUIRE_NOTHROW(USD::SEEDLinkClientOptions::fromInitializationFile(
                           ini.path, "SEEDLinkClient", logger));
        REQUIRE(log.str().find("SEEDLinkClient.updateInterval")
             != std::string::npos);
    }
    SECTION("Invalid")
    {
        REQUIRE_THROWS_AS(USD::SEEDLinkClientOptions::fromInitializationFile(
                              "doesNotExist.ini", "SEEDLinkClient", logger),
                          std::invalid_argument);
        for (const std::string &body : std::vector<std::string> {"port=0\n",
                                       "port=65536\n",
                                       "stateFile=./s.txt\nstateFileUpdateIntervalInPackets=-1\n",
                                       "data_selector_x = UU FORK\n",
                                       "data_selector_0 = UU FORK\n",
                                       "data_selector_1 = UU FORK | UU FORK\n",
                                       "data_selector_1 = UUU FORK\n"})
        {
            CAPTURE(body);
            const TemporaryIniFile ini{"[SEEDLinkClient]\nhost=localhost\n"
                                     + body};
            REQUIRE_THROWS(USD::SEEDLinkClientOptions::fromInitializationFile(
                               ini.path, "SEEDLinkClient", logger));
        }
    }
    SECTION("Renamed key")
    {
        const TemporaryIniFile ini{"[SEEDLinkClient]\nhost=localhost\n"
                                   "stateFile=./s.txt\n"
                                   "stateFileUpdateInterval=30\n"};
        REQUIRE_THROWS_WITH(
            USD::SEEDLinkClientOptions::fromInitializationFile(
                ini.path, "SEEDLinkClient", logger),
            "SEEDLinkClient.stateFileUpdateInterval was renamed "
            "SEEDLinkClient.stateFileUpdateIntervalInPackets");
    }
}
