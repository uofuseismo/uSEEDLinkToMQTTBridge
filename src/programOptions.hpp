#ifndef PROGRAM_OPTIONS_HPP
#define PROGRAM_OPTIONS_HPP
#include <filesystem>
#include <memory>
#include <stdexcept>
#include <string>
#include <string_view>
#include <boost/property_tree/ptree.hpp>
#include <boost/property_tree/ptree_fwd.hpp>
#include <boost/property_tree/ini_parser.hpp>
#include <spdlog/spdlog.h>
#include "uSEEDLinkToMQTTBridge/bridgeOptions.hpp"
#include "uSEEDLinkToMQTTBridge/mqttPublisherOptions.hpp"
#include "uSEEDLinkToMQTTBridge/seedLinkClientOptions.hpp"

namespace
{

constexpr std::string_view APPLICATION_NAME{"uSEEDLinkToMQTTBridge"};

struct ProgramOptions
{
public:
    void parseInitializationFile(const std::filesystem::path &iniFile,
                                 const std::shared_ptr<spdlog::logger> &logger)
    {   
        using namespace USEEDLinkToMQTTBridge;
        if (!std::filesystem::exists(iniFile))
        {
            throw std::invalid_argument("Initialization file "
                                      + iniFile.string()
                                      + " does not exist");
        }
        // Parse the initialization file
        boost::property_tree::ptree propertyTree;
        boost::property_tree::ini_parser::read_ini(iniFile.string(),
                                                   propertyTree);
        applicationName
            = propertyTree.get<std::string> ("General.applicationName",
                                             applicationName);
        if (applicationName.empty()){applicationName = APPLICATION_NAME;}
        verbosity
            = propertyTree.get<int> ("General.verbosity", verbosity);
        bridgeOptions.setMaximumQueueLengthInRecords(
            propertyTree.get<int> ("General.maximumQueueLengthInRecords",
                                   bridgeOptions
                                      .getMaximumQueueLengthInRecords()));

        bridgeOptions.setSEEDLinkClientOptions(
            SEEDLinkClientOptions::fromInitializationFile(iniFile,
                                                          "SEEDLinkClient",
                                                          logger));
        bridgeOptions.setMQTTPublisherOptions(
            MQTTPublisherOptions::fromInitializationFile(iniFile,
                                                         "MQTT",
                                                         logger));
    }

    /// @result The spdlog level corresponding to the verbosity:
    ///         0 critical, 1 error, 2 warn, 3 info, 4+ debug.
    [[nodiscard]] spdlog::level::level_enum getLogLevel() const noexcept
    {
        if (verbosity <= 0){return spdlog::level::critical;}
        if (verbosity == 1){return spdlog::level::err;}
        if (verbosity == 2){return spdlog::level::warn;}
        if (verbosity == 3){return spdlog::level::info;}
        return spdlog::level::debug;
    }

    std::string applicationName{APPLICATION_NAME};
    USEEDLinkToMQTTBridge::BridgeOptions bridgeOptions;
    int verbosity{3}; 
};

}
#endif
