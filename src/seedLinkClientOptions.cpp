#include <algorithm>
#include <charconv>
#include <format>
#include <map>
#include <set>
#include <string_view>
#include <system_error>
#include <cctype>
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <limits>
#include <memory>
#include <utility>
#include <stdexcept>
#include <string>
#include <vector>
#include <boost/algorithm/string/classification.hpp>
#include <boost/algorithm/string/split.hpp>
#include <boost/property_tree/ptree.hpp>
#include <boost/property_tree/ptree_fwd.hpp>
#include <boost/property_tree/ini_parser.hpp>
#include <spdlog/spdlog.h>
#include "uSEEDLinkToMQTTBridge/seedLinkClientOptions.hpp"
#include "uSEEDLinkToMQTTBridge/streamSelector.hpp"

using namespace USEEDLinkToMQTTBridge;

namespace
{
/// Keys renamed to carry their units.  An old key is an error rather than an
/// ignored key so a stale ini file does not quietly fall back to defaults.
void checkRenamedKeys(const boost::property_tree::ptree &propertyTree,
                      const std::string &sectionName,
                      const std::map<std::string, std::string> &renamedKeys)
{
    auto sectionTree = propertyTree.get_child_optional(sectionName);
    if (!sectionTree){return;}
    for (const auto &item : *sectionTree)
    {
        auto renamed = renamedKeys.find(item.first);
        if (renamed != renamedKeys.end())
        {
            throw std::invalid_argument(
                std::format("{}.{} was renamed {}.{}", sectionName,
                            renamed->first, sectionName, renamed->second));
        }
    }
}

/// Relative paths in an ini file are relative to the ini file's directory
std::filesystem::path resolvePath(const std::filesystem::path &path,
                                  const std::filesystem::path &iniFile)
{
    if (path.empty() || path.is_absolute()){return path;}
    return (std::filesystem::absolute(iniFile).parent_path() / path)
           .lexically_normal();
}
}

class SEEDLinkClientOptions::SEEDLinkClientOptionsImpl
{
public:
    std::string mHost{"rtserve.earthscope.org"};
    std::filesystem::path mStateFile;
    std::vector<StreamSelector> mSelectors;
    std::chrono::seconds mNetworkTimeOutInSeconds{300};
    std::chrono::seconds mNetworkReconnectDelayInSeconds{30};
    bool mDeleteStateFileOnStop{false};
    bool mDeleteStateFileOnStart{false};
    uint16_t mStateFileUpdateIntervalInPackets{100};
    uint16_t mPort{18000};
};

/// Constructor
SEEDLinkClientOptions::SEEDLinkClientOptions() :
    pImpl(std::make_unique<SEEDLinkClientOptionsImpl> ())
{
}

/// Copy constructor
SEEDLinkClientOptions::SEEDLinkClientOptions(
    const SEEDLinkClientOptions &options)
{
    *this = options;
}

/// Move constructor
SEEDLinkClientOptions::SEEDLinkClientOptions(
    SEEDLinkClientOptions &&options) noexcept
{
    *this = std::move(options);
}

/// Copy assignment
SEEDLinkClientOptions& SEEDLinkClientOptions::operator=(
    const SEEDLinkClientOptions &options)
{
    if (&options == this){return *this;}
    pImpl = std::make_unique<SEEDLinkClientOptionsImpl> (*options.pImpl);
    return *this;
}

/// Move assignment
SEEDLinkClientOptions& SEEDLinkClientOptions::operator=(
    SEEDLinkClientOptions &&options) noexcept
{
    if (&options == this){return *this;}
    pImpl = std::move(options.pImpl);
    return *this;
}

/// Destructor
SEEDLinkClientOptions::~SEEDLinkClientOptions() = default;

/// Reset class
void SEEDLinkClientOptions::clear() noexcept
{
    pImpl = std::make_unique<SEEDLinkClientOptionsImpl> ();
}

/// Address
void SEEDLinkClientOptions::setHost(const std::string &hostIn)
{
    auto host = hostIn;
    host.erase(std::remove(host.begin(), host.end(), ' '), host.end());
    std::transform(host.begin(), host.end(), host.begin(), ::tolower);
    if (host.empty()){throw std::invalid_argument("Host is empty");}
    pImpl->mHost = host;
}

std::string SEEDLinkClientOptions::getHost() const noexcept
{
    return pImpl->mHost;
}

/// Port
void SEEDLinkClientOptions::setPort(const uint16_t port) noexcept
{
    pImpl->mPort = port;
}

uint16_t SEEDLinkClientOptions::getPort() const noexcept
{
    return pImpl->mPort;
}

/// Sets a SEEDLink state file
void SEEDLinkClientOptions::setStateFile(const std::filesystem::path &stateFile)
{
    if (stateFile.empty())
    {
        pImpl->mStateFile.clear();
        return;
    }
    auto parentPath = stateFile.parent_path();
    if (!parentPath.empty())
    {
        if (!std::filesystem::exists(parentPath))
        {
            if (!std::filesystem::create_directories(parentPath))
            {
                throw std::runtime_error("Failed to create state file path");
            }
        }
    }
    pImpl->mStateFile = stateFile;
}

std::filesystem::path SEEDLinkClientOptions::getStateFile() const
{
    if (!hasStateFile()){throw std::runtime_error("State file not set");}
    return pImpl->mStateFile;
}

bool SEEDLinkClientOptions::hasStateFile() const noexcept
{
    return !pImpl->mStateFile.empty();
}

/// State file interval
void SEEDLinkClientOptions::setStateFileUpdateIntervalInPackets(
    const uint16_t interval) noexcept
{
    pImpl->mStateFileUpdateIntervalInPackets = interval;
}

uint16_t SEEDLinkClientOptions::getStateFileUpdateIntervalInPackets() const noexcept
{
    return pImpl->mStateFileUpdateIntervalInPackets;
}

void SEEDLinkClientOptions::enableDeleteStateFileOnStop() noexcept
{
    pImpl->mDeleteStateFileOnStop = true;
}

void SEEDLinkClientOptions::disableDeleteStateFileOnStop() noexcept
{
    pImpl->mDeleteStateFileOnStop = false;
}

bool SEEDLinkClientOptions::deleteStateFileOnStop() const noexcept
{
    return pImpl->mDeleteStateFileOnStop;
}

void SEEDLinkClientOptions::enableDeleteStateFileOnStart() noexcept
{
    pImpl->mDeleteStateFileOnStart = true;
}

void SEEDLinkClientOptions::disableDeleteStateFileOnStart() noexcept
{
    pImpl->mDeleteStateFileOnStart = false;
}

bool SEEDLinkClientOptions::deleteStateFileOnStart() const noexcept
{
    return pImpl->mDeleteStateFileOnStart;
}

/// Network timeout
void SEEDLinkClientOptions::setNetworkTimeOutInSeconds(const std::chrono::seconds &timeOut)
{
    if (timeOut < std::chrono::seconds {0})
    {
        throw std::invalid_argument("Network time-out cannot be negative");
    }
    pImpl->mNetworkTimeOutInSeconds = timeOut;
}

std::chrono::seconds SEEDLinkClientOptions::getNetworkTimeOutInSeconds() const noexcept
{
    return pImpl->mNetworkTimeOutInSeconds;
}

void SEEDLinkClientOptions::setNetworkReconnectDelayInSeconds(
    const std::chrono::seconds &delay)
{
    if (delay < std::chrono::seconds {0})
    {
        throw std::invalid_argument("Network delay cannot be negative");
    }
    pImpl->mNetworkReconnectDelayInSeconds = delay;
}

std::chrono::seconds
    SEEDLinkClientOptions::getNetworkReconnectDelayInSeconds() const noexcept
{
    return pImpl->mNetworkReconnectDelayInSeconds;
}

/// Stream selectors
bool SEEDLinkClientOptions::addStreamSelector(
    const StreamSelector &selector)
{
    if (!selector.hasNetwork())
    {
        throw std::invalid_argument("Network not set");
    }
    auto network = selector.getNetwork();
    auto station = selector.getStation();
    auto dataSelector = selector.getSelector();
    for (const auto &mySelector : pImpl->mSelectors)
    {
        if (network == mySelector.getNetwork() &&
            station == mySelector.getStation() &&
            dataSelector == mySelector.getSelector())
        {
            return false;
/*
            throw std::invalid_argument("Duplicate selector for "
                                      + network + " "
                                      + station + " "
                                      + dataSelector);
*/
        }
    }
    pImpl->mSelectors.push_back(selector);
    return true;
}

std::vector<StreamSelector>
    SEEDLinkClientOptions::getStreamSelectors() const noexcept
{
    return pImpl->mSelectors;
}

///--------------------------------------------------------------------------///
///                            From initialization file                      ///
///--------------------------------------------------------------------------///

SEEDLinkClientOptions SEEDLinkClientOptions::fromInitializationFile(
    const std::filesystem::path &iniFile,
    const std::string &sectionIn,
    std::shared_ptr<spdlog::logger> logger)
{
    if (logger == nullptr){logger = spdlog::default_logger();}
    SEEDLinkClientOptions options;
    if (!std::filesystem::exists(iniFile))
    {
        throw std::invalid_argument(iniFile.string() + " does not exist");
    }
    auto sectionName = sectionIn;
    if (sectionName.empty()){sectionName = "SEEDLinkClient";}
    if (sectionName.back() == '.'){sectionName.pop_back();}
    const std::string section{sectionName + "."};

    // Parse the initialization file
    boost::property_tree::ptree propertyTree;
    boost::property_tree::ini_parser::read_ini(iniFile.string(), propertyTree);
    checkRenamedKeys(propertyTree, sectionName,
                     {{"stateFileUpdateInterval",
                       "stateFileUpdateIntervalInPackets"}});

    // Server
    auto host = propertyTree.get<std::string> (section + "host");
    auto port = propertyTree.get<int> (section + "port", 18000);
    if (port < 1 || port > std::numeric_limits<uint16_t>::max())
    {
        throw std::invalid_argument(
            std::format("Port {} must be in range [1,{}]",
                        port, std::numeric_limits<uint16_t>::max()));
    }
    options.setHost(host);
    options.setPort(static_cast<uint16_t> (port));

    // State file (setStateFile creates the parent directory)
    auto stateFile
        = propertyTree.get<std::string> (section + "stateFile", "");
    if (!stateFile.empty())
    {
        options.setStateFile(resolvePath(stateFile, iniFile));

        auto deleteStateFileOnStart
            = propertyTree.get<bool> (section + "deleteStateFileOnStart",
                                      options.deleteStateFileOnStart());
        if (deleteStateFileOnStart)
        {
            options.enableDeleteStateFileOnStart();
        }
        else
        {
            options.disableDeleteStateFileOnStart();
        }

        auto deleteStateFileOnStop
            = propertyTree.get<bool> (section + "deleteStateFileOnStop",
                                      options.deleteStateFileOnStop());
        if (deleteStateFileOnStop)
        {
            options.enableDeleteStateFileOnStop();
        }
        else
        {
            options.disableDeleteStateFileOnStop();
        }

        auto stateFileUpdateInterval
            = propertyTree.get<int> (section + "stateFileUpdateIntervalInPackets",
                                     options.getStateFileUpdateIntervalInPackets());
        if (stateFileUpdateInterval < 0 ||
            stateFileUpdateInterval > std::numeric_limits<uint16_t>::max())
        {
            throw std::invalid_argument(
                std::format("{}stateFileUpdateIntervalInPackets {} must be in range "
                            "[0,{}]",
                            section, stateFileUpdateInterval,
                            std::numeric_limits<uint16_t>::max()));
        }
        options.setStateFileUpdateIntervalInPackets(
            static_cast<uint16_t> (stateFileUpdateInterval));
    }

    // Gather the data_selector_N keys (and flag keys we don't recognize)
    const std::string selectorPrefix{"data_selector_"};
    const std::set<std::string> knownKeys{"host",
                                          "port",
                                          "stateFile",
                                          "deleteStateFileOnStart",
                                          "deleteStateFileOnStop",
                                          "stateFileUpdateIntervalInPackets"};
    std::map<int, std::string> selectorStrings;
    if (auto sectionTree = propertyTree.get_child_optional(sectionName))
    {
        for (const auto &[key, value] : *sectionTree)
        {
            if (!key.starts_with(selectorPrefix))
            {
                if (!knownKeys.contains(key))
                {
                    SPDLOG_LOGGER_WARN(logger,
                                       "Ignoring unknown key {}{} in {}",
                                       section, key, iniFile.string());
                }
                continue;
            }
            const auto suffix
                = std::string_view {key}.substr(selectorPrefix.size());
            int index{0};
            auto [end, errorCode]
                = std::from_chars(suffix.data(),
                                  suffix.data() + suffix.size(),
                                  index);
            if (errorCode != std::errc {} ||
                end != suffix.data() + suffix.size() ||
                index < 1)
            {
                throw std::invalid_argument(
                    std::format("{}{} must be {}N where N is a positive "
                                "integer", section, key, selectorPrefix));
            }
            selectorStrings.emplace(index, value.data());
        }
    }

    int expectedIndex{1};
    for (const auto &[index, selectorString] : selectorStrings)
    {
        if (index != expectedIndex)
        {
            SPDLOG_LOGGER_WARN(logger,
                "{}{}{} follows {}{}{}; check for a missing selector",
                section, selectorPrefix, index,
                section, selectorPrefix, expectedIndex - 1);
        }
        expectedIndex = index + 1;
        // A selector string can hold several selectors - e.g.,
        // UU FORK HH? 01 D | UU CTU EN? 01 D, UU ...
        std::vector<std::string> splitSelectors;
        boost::split(splitSelectors, selectorString,
                     boost::is_any_of(",|"));
        for (const auto &thisSplitSelector : splitSelectors)
        {
            // Tolerate a trailing separator
            if (thisSplitSelector.find_first_not_of(" \t") ==
                std::string::npos)
            {
                continue;
            }
            auto selector = StreamSelector::fromString(thisSplitSelector);
            if (!options.addStreamSelector(selector))
            {
                throw std::invalid_argument(
                    std::format("Duplicate selector detected for {} {} {}",
                                selector.getNetwork(),
                                selector.getStation(),
                                selector.getSelector()));
            }
        } // Loop on selectors
    }

    return options;
}
