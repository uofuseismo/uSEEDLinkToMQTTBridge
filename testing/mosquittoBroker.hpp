#ifndef USEEDLINK_TO_MQTT_BRIDGE_TESTING_MOSQUITTO_BROKER_HPP
#define USEEDLINK_TO_MQTT_BRIDGE_TESTING_MOSQUITTO_BROKER_HPP
#include <atomic>
#include <chrono>
#include <csignal>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <functional>
#include <map>
#include <mutex>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <vector>
#include <fcntl.h>
#include <netinet/in.h>
#include <spawn.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <unistd.h>
#include <mosquitto.h>
#include <mqtt_protocol.h>

extern char **environ; // NOLINT

/// Test helpers: a temporary directory, a mosquitto broker in a child
/// process (when MOSQUITTO_BROKER is defined), and an MQTT 5 subscriber.
namespace
{
/// Unique temporary directory that is cleaned up
struct TemporaryDirectory
{
    TemporaryDirectory()
    {
        auto name = (std::filesystem::temp_directory_path()
                   / "mqttPublisherXXXXXX").string();
        if (::mkdtemp(name.data()) == nullptr)
        {
            throw std::runtime_error("mkdtemp failed");
        }
        path = name;
    }
    ~TemporaryDirectory(){std::filesystem::remove_all(path);}
    TemporaryDirectory(const TemporaryDirectory &) = delete;
    TemporaryDirectory& operator=(const TemporaryDirectory &) = delete;
    std::filesystem::path path;
};

void writeFile(const std::filesystem::path &path, const std::string &text)
{
    std::ofstream file(path);
    file << text;
}

/// A port nobody is listening on (yet)
uint16_t getFreePort()
{
    auto fd = ::socket(AF_INET, SOCK_STREAM, 0);
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    socklen_t length = sizeof(address);
    if (::bind(fd, reinterpret_cast<sockaddr *> (&address), length) != 0 ||
        ::getsockname(fd, reinterpret_cast<sockaddr *> (&address), &length) != 0)
    {
        ::close(fd);
        throw std::runtime_error("Could not find a free port");
    }
    ::close(fd);
    return ntohs(address.sin_port);
}

bool isListening(const uint16_t port)
{
    auto fd = ::socket(AF_INET, SOCK_STREAM, 0);
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    address.sin_port = htons(port);
    auto result = ::connect(fd, reinterpret_cast<sockaddr *> (&address),
                            sizeof(address)) == 0;
    ::close(fd);
    return result;
}

bool waitFor(const std::function<bool ()> &condition,
             const std::chrono::milliseconds &timeOut
                 = std::chrono::seconds {10})
{
    const auto deadline = std::chrono::steady_clock::now() + timeOut;
    while (std::chrono::steady_clock::now() < deadline)
    {
        if (condition()){return true;}
        std::this_thread::sleep_for(std::chrono::milliseconds {10});
    }
    return condition();
}

#ifdef MOSQUITTO_BROKER
/// Runs the mosquitto broker in a child process
class Broker
{
public:
    Broker(const std::filesystem::path &directory, const uint16_t port,
           const std::string &extraConfiguration = "") :
        mPort(port)
    {
        mConfiguration = directory / ("mosquitto" + std::to_string(port) + ".conf");
        writeFile(mConfiguration,
                  "listener " + std::to_string(port) + " 127.0.0.1\n"
                + "allow_anonymous true\n" + extraConfiguration);
        start();
    }
    void start()
    {
        posix_spawn_file_actions_t actions;
        posix_spawn_file_actions_init(&actions);
        posix_spawn_file_actions_addopen(&actions, STDOUT_FILENO, "/dev/null",
                                         O_WRONLY, 0);
        posix_spawn_file_actions_addopen(&actions, STDERR_FILENO, "/dev/null",
                                         O_WRONLY, 0);
        std::string program{MOSQUITTO_BROKER};
        std::string flag{"-c"};
        auto configuration = mConfiguration.string();
        std::vector<char *> arguments{program.data(), flag.data(),
                                      configuration.data(), nullptr};
        auto rc = posix_spawn(&mProcess, program.c_str(), &actions, nullptr,
                              arguments.data(), environ);
        posix_spawn_file_actions_destroy(&actions);
        if (rc != 0){throw std::runtime_error("Could not start mosquitto");}
        if (!waitFor([this]{return isListening(mPort);}))
        {
            stop();
            throw std::runtime_error("mosquitto did not start");
        }
    }
    void stop()
    {
        if (mProcess <= 0){return;}
        ::kill(mProcess, SIGKILL);
        int status{0};
        ::waitpid(mProcess, &status, 0);
        mProcess = -1;
    }
    ~Broker(){stop();}
    Broker(const Broker &) = delete;
    Broker& operator=(const Broker &) = delete;
private:
    std::filesystem::path mConfiguration;
    pid_t mProcess{-1};
    uint16_t mPort{0};
};

/// Collects what is published on a topic
/// A received message and its MQTT 5 properties
struct Message
{
    std::string payload;
    std::string contentType;
    std::map<std::string, std::string> userProperties;
};

class Subscriber
{
public:
    Subscriber(const uint16_t port, const std::string &topic)
    {
        mosquitto_lib_init();
        mMosquitto = mosquitto_new(nullptr, true, this);
        mosquitto_int_option(mMosquitto, MOSQ_OPT_PROTOCOL_VERSION,
                             MQTT_PROTOCOL_V5);
        mosquitto_subscribe_callback_set(mMosquitto,
            [](mosquitto *, void *object, int, int, const int *)
            {
                static_cast<Subscriber *> (object)->mSubscribed = true;
            });
        mosquitto_message_v5_callback_set(mMosquitto,
            [](mosquitto *, void *object, const mosquitto_message *message,
               const mosquitto_property *properties)
            {
                auto self = static_cast<Subscriber *> (object);
                Message received;
                received.payload.assign(
                    static_cast<const char *> (message->payload),
                    static_cast<size_t> (message->payloadlen));
                char *value{nullptr};
                if (mosquitto_property_read_string(properties,
                                                   MQTT_PROP_CONTENT_TYPE,
                                                   &value, false) != nullptr)
                {
                    received.contentType = value;
                    std::free(value); // NOLINT
                }
                const mosquitto_property *property = properties;
                bool skipFirst{false};
                while (true)
                {
                    char *name{nullptr};
                    value = nullptr;
                    property = mosquitto_property_read_string_pair(
                        property, MQTT_PROP_USER_PROPERTY, &name, &value,
                        skipFirst);
                    if (property == nullptr){break;}
                    received.userProperties[name] = value;
                    std::free(name);  // NOLINT
                    std::free(value); // NOLINT
                    skipFirst = true;
                }
                const std::scoped_lock lock(self->mMutex);
                self->mMessages.push_back(std::move(received));
            });
        if (mosquitto_connect(mMosquitto, "127.0.0.1", port, 60) !=
            MOSQ_ERR_SUCCESS ||
            mosquitto_subscribe(mMosquitto, nullptr, topic.c_str(), 1) !=
            MOSQ_ERR_SUCCESS ||
            mosquitto_loop_start(mMosquitto) != MOSQ_ERR_SUCCESS)
        {
            throw std::runtime_error("Subscriber failed");
        }
        if (!waitFor([this]{return mSubscribed.load();}))
        {
            throw std::runtime_error("Subscription not acknowledged");
        }
    }
    ~Subscriber()
    {
        mosquitto_disconnect(mMosquitto);
        mosquitto_loop_stop(mMosquitto, false);
        mosquitto_destroy(mMosquitto);
    }
    [[nodiscard]] std::vector<std::string> getPayloads() const
    {
        const std::scoped_lock lock(mMutex);
        std::vector<std::string> payloads;
        for (const auto &message : mMessages)
        {
            payloads.push_back(message.payload);
        }
        return payloads;
    }
    [[nodiscard]] std::vector<Message> getMessages() const
    {
        const std::scoped_lock lock(mMutex);
        return mMessages;
    }
    Subscriber(const Subscriber &) = delete;
    Subscriber& operator=(const Subscriber &) = delete;
private:
    mutable std::mutex mMutex;
    std::vector<Message> mMessages;
    mosquitto *mMosquitto{nullptr};
    std::atomic<bool> mSubscribed{false};
};
#endif
}
#endif
