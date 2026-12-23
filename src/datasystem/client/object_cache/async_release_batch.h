// SPDX-License-Identifier: Apache-2.0

#ifndef DATASYSTEM_CLIENT_OBJECT_CACHE_ASYNC_RELEASE_BATCH_H
#define DATASYSTEM_CLIENT_OBJECT_CACHE_ASYNC_RELEASE_BATCH_H

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <utility>
#include <vector>

namespace datasystem {
namespace object_cache {

// One scheduled pool task owns every batch. Only its not-yet-started tail can grow.
template <typename Key>
class AsyncReleaseBatch {
public:
    using Clock = std::chrono::steady_clock;
    struct Batch {
        uint32_t version;
        bool shm;
        Clock::time_point start;
        Clock::time_point deadline;
        std::vector<Key> keys;
        bool claimed = false;
    };
    struct Counters {
        uint64_t tasks = 0, keys = 0, stale = 0, retained = 0, single = 0;
        uint64_t calls = 0, sent = 0, errors = 0, peak = 0, submitFallback = 0;
        uint64_t queueNs = 0, serviceNs = 0, sendNs = 0;
    };

    explicit AsyncReleaseBatch(size_t limit) : limit_(limit)
    {
    }

    static size_t Parse(const char *value)
    {
        if (value == nullptr || !*value) {
            return 0;
        }
        constexpr size_t maxBatch = 64;
        size_t size = 0;
        for (; *value; ++value) {
            if (*value < '0' || *value > '9') {
                return 0;
            }
            size = size * 10 + static_cast<size_t>(*value - '0');
            if (size > maxBatch) {
                return 0;
            }
        }
        return size;
    }

    template <typename Submit, typename Execute>
    void Dispatch(const Key &key, uint32_t version, bool shm, Clock::time_point now, int64_t remainingUs,
                  Submit submit, Execute execute)
    {
        auto until = now + std::chrono::microseconds(remainingUs);
        std::unique_lock<std::mutex> lock(mutex_);
        if (tail_ && tail_->version == version && tail_->shm == shm && tail_->keys.size() < limit_) {
            tail_->keys.push_back(key);
            tail_->deadline = std::min(tail_->deadline, until);
            return;
        }
        auto batch = std::make_shared<Batch>(Batch{ version, shm, now, until, { key } });
        tail_ = batch;
        ++pending_;
        lock.unlock();
        try {
            submit([this, batch, execute] { Run(batch, execute); });
        } catch (...) {
            // Lazy thread creation can fail after enqueue. Only one contender may release these keys.
            Run(batch, execute, true);
        }
    }

    void Legacy()
    {
        std::lock_guard<std::mutex> lock(mutex_);
        ++total_.single;
    }

    Counters Drain()
    {
        std::unique_lock<std::mutex> lock(mutex_);
        idle_.wait(lock, [this] { return !pending_; });
        return total_;
    }

    template <typename Live, typename Decrease, typename Send>
    static void Release(const Batch &batch, Counters &counts, Live live, Decrease decrease, Send send)
    {
        if (!live(false)) {
            counts.stale += batch.keys.size();
            return;
        }
        std::vector<Key> keys;
        keys.reserve(batch.keys.size());
        for (const auto &key : batch.keys) {
            if (decrease(key)) {
                keys.emplace_back(key);
            } else {
                ++counts.retained;
            }
        }
        if (keys.empty()) {
            return;
        }
        if (!live(true)) {
            counts.stale += keys.size();
            return;
        }
        auto start = Clock::now();
        counts.calls = 1;
        counts.sent = keys.size();
        // The worker can have applied a prefix on error. Replaying the list would over-release.
        counts.errors = send(keys) ? 0 : 1;
        counts.sendNs = Elapsed(start);
    }

private:
    static uint64_t Elapsed(Clock::time_point start)
    {
        return std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() - start).count();
    }

    template <typename Execute>
    void Run(const std::shared_ptr<Batch> &batch, Execute execute, bool fallback = false)
    {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            if (batch->claimed) {
                return;
            }
            batch->claimed = true;
            total_.submitFallback += fallback;
            if (batch == tail_) {
                tail_.reset();
            }
        }
        auto started = Clock::now();
        Counters sample;
        try {
            execute(*batch, sample);
        } catch (...) {
            ++sample.errors;
            Finish(*batch, started, sample);
            throw;
        }
        Finish(*batch, started, sample);
    }

    void Finish(const Batch &batch, Clock::time_point started, const Counters &sample)
    {
        auto serviceNs = Elapsed(started);
        std::lock_guard<std::mutex> lock(mutex_);
        ++total_.tasks;
        total_.keys += batch.keys.size();
        total_.peak = std::max<uint64_t>(total_.peak, batch.keys.size());
        total_.retained += sample.retained;
        total_.stale += sample.stale;
        total_.single += sample.single;
        total_.calls += sample.calls;
        total_.sent += sample.sent;
        total_.errors += sample.errors;
        total_.sendNs += sample.sendNs;
        total_.serviceNs += serviceNs;
        total_.queueNs += std::chrono::duration_cast<std::chrono::nanoseconds>(started - batch.start).count();
        if (!--pending_) {
            idle_.notify_all();
        }
    }

    const size_t limit_;
    std::mutex mutex_;
    std::condition_variable idle_;
    std::shared_ptr<Batch> tail_;
    size_t pending_ = 0;
    Counters total_;
};
}  // namespace object_cache
}  // namespace datasystem

#endif  // DATASYSTEM_CLIENT_OBJECT_CACHE_ASYNC_RELEASE_BATCH_H
