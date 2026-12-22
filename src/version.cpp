#include <string>
#include "uSEEDLinkToMQTTBridge/version.hpp"

using namespace USEEDLinkToMQTTBridge;

int Version::getMajor() noexcept
{
    return uSEEDLinkToMQTTBridge_MAJOR;
}

int Version::getMinor() noexcept
{
    return uSEEDLinkToMQTTBridge_MINOR;
}

int Version::getPatch() noexcept
{
    return uSEEDLinkToMQTTBridge_PATCH;
}

//NOLINTBEGIN(bugprone-easily-swappable-parameters)
bool Version::isAtLeast(const int major, const int minor,
                        const int patch) noexcept
//NOLINTEND(bugprone-easily-swappable-parameters)
{
    if (uSEEDLinkToMQTTBridge_MAJOR < major){return false;}
    if (uSEEDLinkToMQTTBridge_MAJOR > major){return true;}
    if (uSEEDLinkToMQTTBridge_MINOR < minor){return false;}
    if (uSEEDLinkToMQTTBridge_MINOR > minor){return true;}
    if (uSEEDLinkToMQTTBridge_PATCH < patch){return false;}
    return true;
}

std::string Version::getVersion() noexcept
{
    std::string version{uSEEDLinkToMQTTBridge_VERSION};
    return version;
}

std::string Version::getTag() noexcept
{
    std::string tag{uSEEDLinkToMQTTBridge_GITTAG};
    return tag;
}

std::string Version::getVersionWithTag() noexcept
{
    auto tag = Version::getTag();
    if (tag.empty())
    {
        return Version::getVersion();
    }
    else
    {
        return Version::getVersion() + "-" + tag;
    }
}
