#ifndef USEEDLINK_TO_MQTT_BRIDGE_TESTING_TEST_RECORDS_HPP
#define USEEDLINK_TO_MQTT_BRIDGE_TESTING_TEST_RECORDS_HPP
#include <cstdint>
#include <stdexcept>
#include <string>
#include <vector>
#include <libmseed.h>
namespace
{
/// Packs one real miniSEED record (UU.FORK.01.HHZ) with libmseed.
/// @param index     Shifts the start time and sample values.
/// @param version   2 or 3.
/// @param nSamples  Number of int32 samples.
/// @param reclen    Record length; exact for version 2, a maximum for 3.
[[maybe_unused]]
std::string packMiniSEED(const int index, const int version,
                         const int nSamples, const int reclen)
{
    std::vector<int> samples(nSamples);
    for (int i = 0; i < nSamples; ++i){samples[i] = 1000*index + i;}
    MS3Record *record = msr3_init(nullptr);
    if (record == nullptr){throw std::runtime_error("msr3_init failed");}
    char network[] = "UU";
    char station[] = "FORK";
    char location[] = "01";
    char channel[] = "HHZ";
    ms_nslc2sid(record->sid, LM_SIDLEN, 0, network, station, location, channel);
    record->reclen = reclen;
    record->starttime = 1769631059000000000 + index*500000000LL;
    record->samprate = 100;
    record->numsamples = nSamples;
    record->encoding = DE_INT32;
    record->sampletype = 'i';
    record->datasamples = samples.data();
    std::string result;
    uint32_t flags{MSF_FLUSHDATA};
    if (version == 2){flags |= MSF_PACKVER2;}
    auto nRecords
        = msr3_pack(record,
                    [](char *data, int length, void *buffer)
                    {
                        static_cast<std::string *> (buffer)->append(data, length);
                    },
                    &result, nullptr, flags, 0);
    record->datasamples = nullptr;
    msr3_free(&record);
    if (nRecords != 1){throw std::runtime_error("Expected one record");}
    return result;
}
}
#endif
