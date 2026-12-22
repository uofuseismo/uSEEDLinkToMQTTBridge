#ifndef USEEDLINK_TO_MQTT_BRIDGE_TESTING_FAKE_SEEDLINK_SERVER_HPP
#define USEEDLINK_TO_MQTT_BRIDGE_TESTING_FAKE_SEEDLINK_SERVER_HPP
#include <atomic>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <mutex>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <vector>
#include <arpa/inet.h>
#include <netinet/in.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>
namespace
{
/// A minimal loopback SEEDLink server.  Record i has sequence number i + 1.
class FakeServer
{
public:
    FakeServer(const int protocol, const int miniSEEDVersion,
               std::vector<std::string> records) :
        mRecords(std::move(records)),
        mProtocol(protocol),
        mMiniSEEDVersion(miniSEEDVersion)
    {
        mListen = ::socket(AF_INET, SOCK_STREAM, 0);
        sockaddr_in address{};
        address.sin_family = AF_INET;
        address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        socklen_t length = sizeof(address);
        if (mListen < 0 ||
            ::bind(mListen, reinterpret_cast<sockaddr *> (&address), length) != 0 ||
            ::listen(mListen, 4) != 0 ||
            ::getsockname(mListen, reinterpret_cast<sockaddr *> (&address), &length) != 0)
        {
            throw std::runtime_error("Failed to start fake server");
        }
        mPort = ntohs(address.sin_port);
        mThread = std::thread(&FakeServer::run, this);
    }
    ~FakeServer()
    {
        mRunning = false;
        mThread.join();
        ::close(mListen);
    }
    [[nodiscard]] uint16_t getPort() const {return mPort;}
    [[nodiscard]] bool received(const std::string &command) const
    {
        const std::scoped_lock lock(mMutex);
        return std::find(mCommands.begin(), mCommands.end(), command)
            != mCommands.end();
    }
    FakeServer(const FakeServer &) = delete;
    FakeServer& operator=(const FakeServer &) = delete;
private:
    [[nodiscard]] static bool readable(const int fd)
    {
        pollfd p{fd, POLLIN, 0};
        return ::poll(&p, 1, 20) > 0;
    }
    static void send(const int fd, const std::string &message)
    {
        size_t sent{0};
        while (sent < message.size())
        {
            auto n = ::send(fd, message.data() + sent, message.size() - sent,
                            MSG_NOSIGNAL);
            if (n <= 0){return;}
            sent = sent + static_cast<size_t> (n);
        }
    }
    void run()
    {
        while (mRunning)
        {
            if (!readable(mListen)){continue;}
            auto fd = ::accept(mListen, nullptr, nullptr);
            if (fd < 0){continue;}
            serve(fd);
            ::close(fd);
        }
    }
    void serve(const int fd)
    {
        std::string pending;
        bool multiStation{false};
        uint64_t firstSequence{1};
        while (mRunning)
        {
            if (!readable(fd)){continue;}
            char buffer[1024];
            auto n = ::recv(fd, buffer, sizeof(buffer), 0);
            if (n <= 0){return;}
            pending.append(buffer, static_cast<size_t> (n));
            // Commands can end with \r, \n, or \r\n
            for (auto end = pending.find_first_of("\r\n");
                 end != std::string::npos;
                 end = pending.find_first_of("\r\n"))
            {
                auto command = pending.substr(0, end);
                pending.erase(0, end + 1);
                if (command.empty()){continue;}
                {
                const std::scoped_lock lock(mMutex);
                mCommands.push_back(command);
                }
                if (command == "HELLO")
                {
                    send(fd, mProtocol == 4 ?
                         "SeedLink v4.0 (fake) :: SLPROTO:4.0\r\nTest\r\n" :
                         "SeedLink v3.1 (fake) :: SLPROTO:3.1\r\nTest\r\n");
                }
                else if (command == "END")
                {
                    stream(fd, firstSequence);
                }
                else if (command.starts_with("DATA"))
                {
                    if (command.size() > 5)
                    {
                        firstSequence = std::stoull(command.substr(5), nullptr,
                                                    mProtocol == 4 ? 10 : 16);
                    }
                    if (mProtocol == 4 || multiStation)
                    {
                        send(fd, "OK\r\n");
                    }
                    else
                    {
                        stream(fd, firstSequence);
                    }
                }
                else
                {
                    if (command.starts_with("STATION")){multiStation = true;}
                    send(fd, "OK\r\n");
                }
            }
        }
    }
    void stream(const int fd, const uint64_t firstSequence)
    {
        for (uint64_t i = 0; i < mRecords.size(); ++i)
        {
            const uint64_t sequence{i + 1};
            if (sequence < firstSequence){continue;}
            const auto &record = mRecords[i];
            std::string header;
            if (mProtocol == 4)
            {
                // Little endian host assumed
                const std::string station{"UU_FORK"};
                const auto length = static_cast<uint32_t> (record.size());
                header = "SE";
                header.push_back(mMiniSEEDVersion == 3 ? '3' : '2');
                header.push_back('D');
                header.append(reinterpret_cast<const char *> (&length), 4);
                header.append(reinterpret_cast<const char *> (&sequence), 8);
                header.push_back(static_cast<char> (station.size()));
                header.append(station);
            }
            else
            {
                char text[9];
                std::snprintf(text, sizeof(text), "SL%06X",
                              static_cast<unsigned int> (sequence));
                header = text;
            }
            send(fd, header + record);
        }
    }
    mutable std::mutex mMutex;
    std::vector<std::string> mCommands;
    std::vector<std::string> mRecords;
    std::thread mThread;
    std::atomic<bool> mRunning{true};
    int mProtocol{4};
    int mMiniSEEDVersion{2};
    int mListen{-1};
    uint16_t mPort{0};
};
}
#endif
