#include <atomic>
#include <chrono>
#include <csignal>
#include <cstdlib>
#include <exception>
#include <filesystem>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <spdlog/spdlog.h>
#include <spdlog/sinks/stdout_color_sinks.h> //NOLINT
#include "uSEEDLinkToMQTTBridge/bridge.hpp"
#include "uSEEDLinkToMQTTBridge/version.hpp"
#include "parseCommandLineOptions.hpp"
#include "programOptions.hpp"

namespace
{
// Set by SIGINT/SIGTERM (e.g., Ctrl-C or systemctl stop)
std::atomic<bool> mStopRequested{false};
static_assert(std::atomic<bool>::is_always_lock_free);

extern "C" void handleSignal(int /*signal*/)
{
    mStopRequested.store(true);
}

constexpr std::chrono::seconds STATISTICS_INTERVAL{60};
}

int main(int argc, char *argv[])
{
    // The SEEDLink and MQTT threads log too so this must be thread safe
    auto consoleLogger = spdlog::stdout_color_mt("console"); // NOLINT(misc-include-cleaner)
    SPDLOG_LOGGER_INFO(consoleLogger,
                       "Running version {} of uSEEDLinkToMQTTBridge",
                       USEEDLinkToMQTTBridge::Version::getVersionWithTag());

    // Parse the command line arguments
    std::filesystem::path iniFile;
    try
    {
        auto [iniFileName, isHelp] = ::parseCommandLineOptions(argc, argv);
        if (isHelp){return EXIT_SUCCESS;}
        if (iniFileName.empty())
        {
            throw std::runtime_error("No initialization file specified");
        }
        iniFile = iniFileName;
    }
    catch (const std::exception &e)
    {
        SPDLOG_LOGGER_CRITICAL(consoleLogger,
                               "Failed to read command line options because {}",
                               std::string {e.what()});
        return EXIT_FAILURE;
    }

    // Parse the initialization file
    ProgramOptions programOptions;
    try
    {
        programOptions.parseInitializationFile(iniFile, consoleLogger);
    }
    catch (const std::exception &e)
    {
        SPDLOG_LOGGER_CRITICAL(consoleLogger,
                               "Failed to read {} because {}",
                               iniFile.string(), std::string {e.what()});
        return EXIT_FAILURE;
    }
    consoleLogger->set_level(programOptions.getLogLevel());

    // Run until we are told to stop or acquisition fails
    (void) std::signal(SIGINT, handleSignal);
    (void) std::signal(SIGTERM, handleSignal);
    int exitCode{EXIT_SUCCESS};
    try
    {
        USEEDLinkToMQTTBridge::Bridge bridge{programOptions.bridgeOptions,
                                             consoleLogger};
        bridge.start();
        auto lastReport = std::chrono::steady_clock::now();
        while (!mStopRequested.load())
        {
            if (!bridge.isRunning())
            {
                SPDLOG_LOGGER_CRITICAL(consoleLogger,
                                       "SEEDLink acquisition stopped");
                exitCode = EXIT_FAILURE;
                break;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds {250});
            const auto now = std::chrono::steady_clock::now();
            if (now - lastReport >= STATISTICS_INTERVAL)
            {
                lastReport = now;
                const auto statistics = bridge.getStatistics();
                SPDLOG_LOGGER_INFO(consoleLogger,
                    "Records received {}, dropped {}; messages sent {}, "
                    "confirmed {}, dropped {}; {} bytes queued",
                    statistics.recordsReceived, statistics.recordsDropped,
                    statistics.messagesSent, statistics.messagesConfirmed,
                    statistics.messagesDropped, statistics.queuedBytes);
            }
        }
        if (mStopRequested.load())
        {
            SPDLOG_LOGGER_INFO(consoleLogger, "Stop requested; shutting down");
        }
        bridge.stop();
    }
    catch (const std::exception &e)
    {
        SPDLOG_LOGGER_CRITICAL(consoleLogger, "Bridge failed because {}",
                               std::string {e.what()});
        exitCode = EXIT_FAILURE;
    }
    return exitCode;
}
