#ifndef USEEDLINK_TO_MQTT_BRIDGE_BOUNDED_QUEUE_HPP
#define USEEDLINK_TO_MQTT_BRIDGE_BOUNDED_QUEUE_HPP
// Internal: not installed.
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <mutex>
#include <stdexcept>
#include <utility>
namespace USEEDLinkToMQTTBridge
{
/// @brief A thread-safe FIFO of bounded length for one or more producers
///        and one consumer.  When it is full pushing purges the oldest
///        element so the newest data gets through.
template<typename T>
class BoundedQueue
{
public:
    /// @throws std::invalid_argument if the maximum length is zero.
    explicit BoundedQueue(const size_t maximumLength) :
        mMaximumLength(maximumLength)
    {
        if (mMaximumLength == 0)
        {
            throw std::invalid_argument("Maximum length must be positive");
        }
    }
    /// @brief Appends an element, purging the oldest if the queue is full.
    ///        Elements pushed after close() are discarded.
    void push(T &&element)
    {
        {
        const std::scoped_lock lock(mMutex);
        if (mClosed){return;}
        mQueue.push_back(std::move(element));
        while (mQueue.size() > mMaximumLength)
        {
            mQueue.pop_front();
            mPurged++;
        }
        }
        mConditionVariable.notify_one();
    }
    /// @brief Waits until there is something to take or the queue is closed,
    ///        then moves every element into elements (oldest first).
    /// @param[out] elements  Replaced with the queue's contents.
    /// @param[out] nPurged   Elements purged since the last take.
    /// @result False once the queue is closed and empty - i.e., the consumer
    ///         is done.
    bool waitAndTakeAll(std::deque<T> &elements, uint64_t &nPurged)
    {
        std::unique_lock lock(mMutex);
        mConditionVariable.wait(lock, [this]
        {
            return !mQueue.empty() || mPurged > 0 || mClosed;
        });
        elements.clear();
        elements.swap(mQueue);
        nPurged = std::exchange(mPurged, 0);
        return !(mClosed && elements.empty() && nPurged == 0);
    }
    /// @brief Wakes the consumer; what is queued can still be taken.
    void close()
    {
        {
        const std::scoped_lock lock(mMutex);
        mClosed = true;
        }
        mConditionVariable.notify_all();
    }
    /// @brief Lets push() accept elements again.
    void open()
    {
        const std::scoped_lock lock(mMutex);
        mClosed = false;
    }
    [[nodiscard]] size_t size() const
    {
        const std::scoped_lock lock(mMutex);
        return mQueue.size();
    }
    [[nodiscard]] size_t getMaximumLength() const noexcept
    {
        return mMaximumLength;
    }
private:
    mutable std::mutex mMutex;
    std::condition_variable mConditionVariable;
    std::deque<T> mQueue;
    size_t mMaximumLength{1};
    uint64_t mPurged{0};
    bool mClosed{false};
};
}
#endif
