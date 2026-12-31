/**
 * Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 * http://www.apache.org/licenses/LICENSE-2.0
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#ifndef DATASYSTEM_COMMON_RDMA_NATIVE_READ_PLAN_H
#define DATASYSTEM_COMMON_RDMA_NATIVE_READ_PLAN_H

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <charconv>
#include <cstdlib>
#include <string_view>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <list>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <utility>
#include <type_traits>
#include <vector>

#include "datasystem/common/rdma/native_read_events.h"
#include "datasystem/common/rdma/native_read_routes.h"
#include "datasystem/common/rdma/native_read_trace.h"
#include "datasystem/common/rdma/packed_rails.h"

namespace datasystem {
class UrmaConnection;
class Event;

struct NativeReadStats {
    uint32_t eventModeMask = 0;
    uint64_t posts = 0;
    uint64_t wrs = 0;
    uint64_t completed = 0;
    uint64_t bytes = 0;
    uint64_t rails = 0;
    uint64_t completionGroups = 0;
    uint64_t creditStalls = 0;
    uint64_t creditWaitNs = 0;
    uint64_t fairBatches = 0;
    uint64_t earlyCreditPosts = 0;
    uint64_t issuerBatches = 0;
    uint64_t issuerWaits = 0;
    uint64_t issuerWaitNs = 0;
    uint64_t issuerLimitSum = 0;
    uint64_t lazyWakeGroups = 0;
    uint64_t lazyWaits = 0;
    uint64_t sqRingBatches = 0;
    uint64_t sqRingPosts = 0;
    uint64_t sqRingRefills = 0;
    uint64_t sqRingPulls = 0;
    uint64_t sqRingPullPieces = 0;
    uint64_t issuerTeamBatches = 0;
    uint64_t issuerTeamDedicated = 0;
    uint64_t issuerTeamBusy = 0;
    uint64_t callerSqBatches = 0;
    uint64_t callerSqShared = 0;
    uint64_t callerSqLanes = 0;
    uint64_t callerSqFallbacks = 0;
    uint64_t rankMinWr = 0;
    uint64_t rankMaxWr = 0;
    uint64_t burstBatches = 0;
    uint64_t burstReaps = 0;
    uint64_t metricBatchCalls = 0;
    uint64_t metricBatchSamples = 0;
    uint64_t templatePosts = 0;
    uint64_t templateReuses = 0;
    uint64_t fairLimitedBatches = 0;
    uint64_t fairReaders = 0;
    uint64_t fairDepth = 0;
    uint64_t fairCapacity = 0;
    uint64_t autoBatches = 0;
    uint64_t autoPipelined = 0;
    uint64_t autoStriped = 0;
    uint64_t selectedDepth = 0;
    uint64_t peakChains = 0;
    uint64_t peakOutstandingWrs = 0;
    uint64_t readyReaps = 0;
    uint32_t jettyLimit = 0;
    uint32_t selectedJetties = 0;
    uint32_t peakJetties = 0;
    uint32_t peakSqWrs = 0;
    uint32_t minChain = 0;
    uint64_t parallelGroups = 0;
    uint64_t parallelPosts = 0;
    uint32_t peakPosters = 0;
    uint64_t rpcWriteBatches = 0;
    uint64_t rpcWriteNs = 0;
    uint64_t rpcWritePlanNs = 0;
    uint64_t rpcWriteSpans = 0;
    uint32_t pipelineCap = 0;
    uint32_t chainLimit = 0;
    uint32_t issuerWrBudget = 0;
    uint32_t issuerSubmitters = 0;
    uint32_t issuerRailParallel = 0;
    uint64_t activeReads = 0;
    uint64_t dstSges = 0;
    uint64_t postNs = 0;
    uint64_t waitNs = 0;
    bool drained = true;
    std::shared_ptr<urma_read::BatchTrace> trace;
    std::array<uint64_t, MAX_PACKED_RAILS> railBytes{};
};

namespace urma_read {
constexpr size_t CHAIN = 32;
static_assert(CHAIN == ROUTE_WIDTH);
constexpr size_t DEFAULT_PIPELINE = 4;
constexpr size_t MAX_PIPELINE = 64;
constexpr size_t MAX_POST_BURST = 8;
constexpr size_t MAX_DST_SGE = 6;
static_assert(CHAIN <= 32, "completion mask has 32 slots");
constexpr size_t MAX_WR = 65536;
constexpr uint64_t STRIPE_THRESHOLD = 16384;

class RailCursor {
public:
    size_t Next(size_t rails)
    {
        return rails > 1 ? next_.fetch_add(1, std::memory_order_relaxed) % rails : 0;
    }

private:
    alignas(64) std::atomic<uint32_t> next_{ 0 };
};

// Process demand is only a scheduling hint. Transport admission still belongs to each Jetty.
class ReadPressure {
public:
    explicit ReadPressure(bool adaptive) : active_(adaptive ? calls_.fetch_add(1, std::memory_order_relaxed) + 1 : 0)
    {
    }

    ~ReadPressure()
    {
        if (active_) {
            calls_.fetch_sub(1, std::memory_order_relaxed);
        }
    }

    ReadPressure(const ReadPressure &) = delete;
    ReadPressure &operator=(const ReadPressure &) = delete;
    size_t Active() const { return active_; }

private:
    alignas(64) inline static std::atomic<uint32_t> calls_{ 0 };
    const size_t active_;
};

// Admission precedes any SQ reservation. A FIFO waiter never owns credits needed by an active reader.
class IssuerQueue {
public:
    explicit IssuerQueue(size_t limit) : limit_(limit) {}

    class Permit {
    public:
        Permit(IssuerQueue &queue, int64_t ms, NativeReadStats &stats)
            : queue_(queue), admitted_(queue.Acquire(ms, stats))
        {
        }

        ~Permit()
        {
            if (admitted_) {
                std::lock_guard<std::mutex> lock(queue_.mutex_);
                --queue_.active_;
                queue_.WakeNext();
            }
        }

        Permit(const Permit &) = delete;
        Permit &operator=(const Permit &) = delete;
        bool Admitted() const { return admitted_; }

    private:
        IssuerQueue &queue_;
        const bool admitted_;
    };

    size_t Queued()
    {
        std::lock_guard<std::mutex> lock(mutex_);
        return waiting_.size();
    }

private:
    void WakeNext()
    {
        if (active_ < limit_ && !waiting_.empty()) {
            waiting_.front().notify_one();
        }
    }

    bool Acquire(int64_t ms, NativeReadStats &stats)
    {
        if (!limit_ || ms <= 0) {
            return false;
        }
        ++stats.issuerBatches;
        stats.issuerLimitSum += limit_;
        const auto begin = std::chrono::steady_clock::now();
        std::unique_lock<std::mutex> lock(mutex_);
        if (active_ < limit_ && waiting_.empty()) {
            ++active_;
            return true;
        }
        ++stats.issuerWaits;
        auto ticket = waiting_.emplace(waiting_.end());
        const auto deadline = begin + std::chrono::milliseconds(ms);
        bool admitted;
        try {
            admitted = ticket->wait_until(lock, deadline, [&] {
                return active_ < limit_ && waiting_.begin() == ticket;
            });
        } catch (...) {
            waiting_.erase(ticket);
            WakeNext();
            throw;
        }
        waiting_.erase(ticket);
        const auto end = std::chrono::steady_clock::now();
        stats.issuerWaitNs += std::chrono::duration_cast<std::chrono::nanoseconds>(end - begin).count();
        admitted = admitted && end < deadline;
        active_ += admitted;
        WakeNext();
        return admitted;
    }

    const size_t limit_;
    std::mutex mutex_;
    size_t active_ = 0;
    std::list<std::condition_variable> waiting_;
};

struct Endpoint {
    std::string address;
    std::string instanceId;
    uint64_t localBase;
    uint64_t localSize;
    size_t dstSgeLimit = 1;
    bool groupWait = true;
    bool requireRegistered = false;
    bool trace = false;
    bool lazyWake = false;
    bool wrTemplate = false;
    bool scope = false;
    bool queueStats = false;
};

inline size_t ScratchBytes()
{
    static const size_t bytes = [] {
        const char *setting = std::getenv("DS_NATIVE_READ_SCRATCH_KIB");
        if (!setting) {
            return size_t{ 0 };
        }
        const auto end = setting + std::string_view(setting).size();
        size_t kib = 0;
        const auto parsed = std::from_chars(setting, end, kib);
        return parsed.ec == std::errc{} && parsed.ptr == end && kib <= 4096 ? kib * 1024 : size_t{ 0 };
    }();
    return bytes;
}

// One bounded, empty vector set per issuer thread and descriptor type. Never cache a live grant or window.
template <class T, size_t N = 1>
class ReadVectorCache {
public:
    explicit ReadVectorCache(std::vector<T> *rows, size_t bytes = ScratchBytes()) : rows_(rows), limit_(bytes)
    {
        if (limit_) {
            for (size_t i = 0; i < N; ++i) {
                rows_[i].swap(cache_[i]);
            }
        }
    }

    ~ReadVectorCache()
    {
        if (!limit_) {
            return;
        }
        size_t remaining = limit_ / sizeof(T);
        for (size_t i = 0; i < N; ++i) {
            if (rows_[i].capacity() > remaining || cache_[i].capacity()) {
                return;
            }
            remaining -= rows_[i].capacity();
        }
        for (size_t i = 0; i < N; ++i) {
            rows_[i].clear();
            rows_[i].swap(cache_[i]);
        }
    }

    ReadVectorCache(const ReadVectorCache &) = delete;
    ReadVectorCache &operator=(const ReadVectorCache &) = delete;

private:
    std::vector<T> *rows_;
    const size_t limit_;
    inline static thread_local std::array<std::vector<T>, N> cache_{};
};

struct Piece {
    uint64_t segment;
    uint64_t source;
    uint64_t destination;
    uint32_t size;
    uint32_t scaleDelta = 0;
};

// CQEs retain distinct completion bits. The same atomic word arbitrates waiter arming and final publication.
template <class Signal>
class CompletionGroup {
public:
    explicit CompletionGroup(size_t count, std::string address = {}, std::string instance = {}, bool lazy = false)
        : count_(count), mask_(Mask(count <= ROUTE_WIDTH ? count : (count + ROUTE_OFFSET) / ROUTE_WIDTH)),
          lazy_(lazy), signal_(0), address_(std::move(address)), instance_(std::move(instance))
    {
        if (count > ROUTE_WIDTH) {
            for (auto &part : parts_) {
                std::atomic_init(&part, uint64_t{ 0 });
            }
        }
    }

    static std::shared_ptr<CompletionGroup> NewInBlock(size_t count, const Endpoint &peer)
    {
        struct alignas(64) Slot {
            std::optional<CompletionGroup> group;
        };
        struct Block {
            size_t used = 0;
            std::array<Slot, 8> slots;
        };
        static thread_local std::shared_ptr<Block> block;
        if (!block || block->used == block->slots.size() || block->slots[0].group->Address() != peer.address
            || block->slots[0].group->Instance() != peer.instanceId) {
            auto fresh = std::make_shared<Block>();
            fresh->slots[0].group.emplace(count, peer.address, peer.instanceId, peer.lazyWake);
            fresh->used = 1;
            block = std::move(fresh);
            return std::shared_ptr<CompletionGroup>(block, &*block->slots[0].group);
        }
        auto &slot = block->slots[block->used].group.emplace(count, std::string{}, std::string{}, peer.lazyWake);
        // Every alias owns the block. No slot is reset while late completion/error handlers retain it.
        slot.identity_ = &*block->slots[0].group;
        ++block->used;
        return std::shared_ptr<CompletionGroup>(block, &slot);
    }

    const std::string &Address() const { return identity_->address_; }
    const std::string &Instance() const { return identity_->instance_; }
    bool Armed() const { return (bits_.load(std::memory_order_acquire) & ARMED) != 0; }
    bool Ready() const { return (bits_.load(std::memory_order_acquire) & mask_) == mask_; }

    void Complete(size_t index, bool failed)
    {
        if (index < count_) {
            CompletePart(index / ROUTE_WIDTH, (uint64_t{ 1 } << (index % ROUTE_WIDTH)) | (failed ? FAILED : 0));
        }
    }

    void CompleteMask(uint32_t successes, size_t offset = 0)
    {
        if (offset < count_) {
            CompletePart(offset / ROUTE_WIDTH, successes);
        }
    }

    void SpinUntilReady(size_t count, uint32_t us) const
    {
        if (count != count_ || !us || Ready()) {
            return;
        }
        using Clock = std::chrono::steady_clock;
        const auto end = Clock::now() + std::chrono::microseconds(us);
        do {
            for (unsigned i = 0; i < 16; ++i) {
                if (Ready()) {
                    return;
                }
#if defined(__aarch64__)
                asm volatile("yield" ::: "memory");
#elif defined(__x86_64__)
                __builtin_ia32_pause();
#endif
            }
        } while (Clock::now() < end);
    }

    bool Success(size_t count, int64_t timeoutMs, bool *waitCalled = nullptr)
    {
        if (timeoutMs < 0 || count != count_ || !count || count > MAX_CHAIN) {
            return false;
        }
        auto state = bits_.load(std::memory_order_acquire);
        while (lazy_ && (state & mask_) != mask_ && !(state & ARMED)) {
            if (bits_.compare_exchange_weak(state, state | ARMED, std::memory_order_acq_rel)) {
                break;
            }
        }
        if ((state & mask_) != mask_) {
            if (waitCalled) {
                *waitCalled = true;
            }
            if (signal_.WaitFor(std::chrono::milliseconds(timeoutMs)).IsError()) {
                return false;
            }
        }
        return (bits_.load(std::memory_order_acquire) & ~ARMED) == mask_;
    }

private:
    template <typename, typename, typename, typename>
    friend class ReadRoutes;

    // The compact route holds its lock and has checked all IDs, ownership and failure bits.
    bool CoversChain(size_t count) const { return count == count_; }
    void PublishVerifiedChain() { Publish(mask_); }

    static uint64_t Mask(size_t count)
    {
        return (uint64_t{ 1 } << std::min(count, ROUTE_WIDTH)) - 1;
    }

    // Only the last CQE in each route publishes to the chain-wide waiter.
    void CompletePart(size_t part, uint64_t update)
    {
        if (count_ <= ROUTE_WIDTH) {
            Publish(update);
            return;
        }
        if (part >= MAX_CHAIN_PARTS) {
            return;
        }
        const auto expected = Mask(count_ - part * ROUTE_WIDTH);
        const auto before = parts_[part].fetch_or(update, std::memory_order_acq_rel);
        const auto after = before | update;
        if ((before & expected) != expected && (after & expected) == expected) {
            Publish((uint64_t{ 1 } << part) | (after & FAILED));
        }
    }

    void Publish(uint64_t update)
    {
        const auto before = bits_.fetch_or(update, std::memory_order_acq_rel);
        if ((before & mask_) != mask_ && ((before | update) & mask_) == mask_ && (!lazy_ || (before & ARMED))) {
            signal_.NotifyAll();
        }
    }

    static constexpr uint64_t FAILED = uint64_t{ 1 } << CHAIN;
    static constexpr uint64_t ARMED = FAILED << 1;
    const size_t count_;
    const uint64_t mask_;
    std::array<std::atomic<uint64_t>, MAX_CHAIN_PARTS> parts_;
    std::atomic<uint64_t> bits_{ 0 };
    const bool lazy_;
    Signal signal_;
    const std::string address_;
    const std::string instance_;
    const CompletionGroup *identity_ = this;
};

// Each SQ has a budget. Multiple SQs on one context share a completion budget.
class ReadCredits {
public:
    static constexpr size_t LIMIT = 192;
    static constexpr size_t MAX_JETTIES = 8;
    using Queues = std::array<ReadCredits *, MAX_JETTIES>;

    struct Window {
        size_t base;
        size_t width;
        size_t first;
        bool strict = false;
        size_t wrLimit = 0;
    };

    struct Pool {
        explicit Pool(size_t capacity, bool separate = false) : limit(capacity), sharded(separate) {}
        std::mutex mutex;
        std::condition_variable cv;
        const size_t limit;
        const bool sharded;
        size_t used = 0;
        size_t waiters = 0;
        uint64_t epoch = 1;
    };

    // Called before publishing the Jetty. Admit against SQ and shared CQ atomically.
    void Configure(size_t wrLimit, std::shared_ptr<Pool> shared)
    {
        limit_ = wrLimit;
        shared_ = std::move(shared);
    }

    bool TryTake(size_t count, size_t wrLimit = 0, uint32_t *granted = nullptr)
    {
        auto &pool = Shared();
        std::lock_guard<std::mutex> lock(pool.mutex);
        if (closed_ || !Fits(pool, count, wrLimit)) {
            return false;
        }
        Charge(pool, count, granted);
        return true;
    }

    // A nonzero epoch means admission was blocked. Any SQ sharing this CQ can wake the waiter.
    static size_t TryTakeLeast(const Queues &queues, size_t n, Window window, size_t count, uint64_t &epoch,
                               uint32_t *granted = nullptr)
    {
        epoch = 0;
        if (!n || n > queues.size() || !queues[0] || !window.width || window.width > n
            || window.first >= window.width || !count || (window.wrLimit && count > window.wrLimit)) {
            return n;
        }
        auto &pool = queues[0]->Shared();
        if (pool.sharded) {
            return TryTakeSharded(queues, n, window, count, epoch, granted);
        }
        std::lock_guard<std::mutex> lock(pool.mutex);
        size_t selected = n;
        size_t waiting = n;
        for (size_t i = 0; i < n; ++i) {
            if (i == window.width && (window.strict || selected < n)) {
                break;
            }
            const size_t offset = i < window.width ? (window.first + i) % window.width : i;
            const size_t slot = (window.base + offset) % n;
            const auto *q = queues[slot];
            if (!q || q->shared_.get() != &pool) {
                return n;
            }
            if (q->closed_) {
                continue;
            }
            if (waiting == n) {
                waiting = slot;
            }
            if (q->Fits(pool, count, window.wrLimit) && (selected == n || q->used_ < queues[selected]->used_)) {
                selected = slot;
                if (!q->used_) {
                    break;
                }
            }
        }
        if (selected == n) {
            epoch = pool.epoch;
            return waiting;
        }
        queues[selected]->Charge(pool, count, granted);
        return selected;
    }

    bool WaitForRetry(size_t count, int64_t ms, uint64_t epoch = 0, size_t wrLimit = 0)
    {
        if (wrLimit && count > wrLimit) {
            return false;
        }
        auto &pool = Shared();
        std::unique_lock<std::mutex> lock(pool.mutex);
        ++pool.waiters;
        // A release on another independent CQ does not signal this condition variable.
        const bool rescan = pool.sharded && epoch && ms > 0;
        const auto duration = rescan ? std::chrono::microseconds(64) : std::chrono::milliseconds(ms);
        bool ok = ms > 0 && pool.cv.wait_for(lock, duration, [&] {
            return closed_ || Fits(pool, count, wrLimit) || (epoch && pool.epoch != epoch);
        });
        --pool.waiters;
        return ok || rescan;
    }

    void Close()
    {
        auto &pool = Shared();
        {
            std::lock_guard<std::mutex> lock(pool.mutex);
            closed_ = true;
            ++pool.epoch;
        }
        pool.cv.notify_all();
    }

    // A timeout alone cannot return credits. Submitters retain the Jetty until their final wait.
    void AfterJettyDeleted()
    {
        if (shared_ && used_) {
            Release(used_);
        }
    }

    void Release(size_t count)
    {
        auto &pool = Shared();
        std::unique_lock<std::mutex> lock(pool.mutex);
        used_ -= count;
        pool.used -= count;
        ++pool.epoch;
        if (pool.waiters) {
            lock.unlock();
            pool.cv.notify_all();
        }
    }

private:
    // Probe the assigned SQ first. Never nest locks across independent JFCs.
    static size_t TryTakeSharded(const Queues &queues, size_t n, Window window, size_t count, uint64_t &epoch,
                                 uint32_t *granted)
    {
        size_t waiting = n;
        const auto width = window.strict ? window.width : n;
        for (size_t i = 0; i < width; ++i) {
            const auto offset = i < window.width ? (window.first + i) % window.width : i;
            const auto slot = (window.base + offset) % n;
            auto *q = queues[slot];
            if (!q || !q->Shared().sharded) {
                return n;
            }
            auto &pool = q->Shared();
            std::lock_guard<std::mutex> lock(pool.mutex);
            if (q->closed_) {
                continue;
            }
            if (q->Fits(pool, count, window.wrLimit)) {
                q->Charge(pool, count, granted);
                epoch = 0;
                return slot;
            }
            if (waiting == n) {
                waiting = slot;
                epoch = pool.epoch;
            }
        }
        return waiting;
    }

    Pool &Shared() { return shared_ ? *shared_ : local_; }
    bool Fits(const Pool &pool, size_t count, size_t wrLimit) const
    {
        const auto cap = wrLimit ? std::min(wrLimit, limit_) : limit_;
        return used_ <= cap && count <= cap - used_ && count <= pool.limit - pool.used;
    }

    void Charge(Pool &pool, size_t count, uint32_t *granted)
    {
        used_ += count;
        pool.used += count;
        if (granted) {
            *granted = static_cast<uint32_t>(used_);
        }
    }

    Pool local_{ LIMIT };
    std::shared_ptr<Pool> shared_;
    size_t limit_ = LIMIT;
    size_t used_ = 0;
    bool closed_ = false;
};

struct Submitted {
    uint32_t laneCount = 1;
    uint32_t laneBase = 0;
    uint32_t lane = 0;
    uint32_t jettyId = UINT32_MAX;
    bool strictWindow = false;
    bool compactEvents = false;
    bool templatePost = false;
    bool templateReuse = false;
    uint32_t metricSamples = 0;
    bool directEvents = false;
    std::shared_ptr<ChainTrace> trace;
    size_t blockedCredits = 0;
    bool earlyCredit = false;
    uint64_t creditEpoch = 0;
    bool canDrain = false;
    std::shared_ptr<ReadCredits> credits;
    std::shared_ptr<UrmaConnection> owner;
    std::shared_ptr<CompletionGroup<Event>> group;
    uint64_t firstId = 0;
    uint64_t Key(size_t index) const { return firstId + index; }

    size_t count = 0;
    size_t dstSges = 0;
    uint64_t bytes = 0;
    uint32_t sqWrLimit = 0;
    uint32_t sqGranted = 0;
};

// The completion path owns the accepted prefix, including unknown completions after timeout.
template <class Erase>
struct UnpostedRead {
    UnpostedRead(Submitted &work, Erase erase) : work(work), erase(std::move(erase)) {}
    UnpostedRead(const UnpostedRead &) = delete;
    UnpostedRead &operator=(const UnpostedRead &) = delete;
    ~UnpostedRead()
    {
        if (reserved > work.count) {
            work.credits->Release(reserved - work.count);
        }
        for (size_t i = work.count; i < created; ++i) {
            erase(work.Key(i));
        }
    }

    Submitted &work;
    Erase erase;
    size_t reserved = 0;
    size_t created = 0;
};

// The UDMA READ SQE encodes src[0] and an array of local destinations.
inline size_t ScatterCount(const Piece *pieces, size_t remaining, size_t maxSge, uint64_t maxBytes)
{
    const size_t limit = std::min({ remaining, maxSge, MAX_DST_SGE });
    uint64_t bytes = pieces[0].size;
    size_t n = 1;
    while (n < limit && pieces[n].segment == pieces[0].segment
           && pieces[n].source == pieces[0].source + bytes && bytes + pieces[n].size <= maxBytes) {
        bytes += pieces[n++].size;
    }
    return n;
}

constexpr size_t MAX_READ_JETTIES = ReadCredits::MAX_JETTIES;

struct QueueWindow {
    std::array<uint32_t, MAX_READ_JETTIES> ids{};
    std::array<uint8_t, MAX_READ_JETTIES> pending{};
    size_t size = 0;

    void Add(uint32_t id)
    {
        if (id == UINT32_MAX) {
            return;
        }
        size_t i = 0;
        while (i < size && ids[i] != id) {
            ++i;
        }
        if (i == size) {
            if (size == ids.size()) {
                return;
            }
            ids[size] = id;
            pending[size++] = 0;
        }
        ++pending[i];
    }

    void Remove(uint32_t id)
    {
        for (size_t i = 0; i < size; ++i) {
            if (ids[i] == id && --pending[i] == 0) {
                --size;
                ids[i] = ids[size];
                pending[i] = pending[size];
                return;
            }
        }
    }
};

// A scheduling hint shared only by calls on the same local rail. Credits remain authoritative.
struct alignas(128) RailDemand {
    std::atomic<size_t> readers{ 0 };
};

class ReadShares {
public:
    using Limits = std::array<size_t, MAX_PACKED_RAILS>;

    explicit ReadShares(const Limits &capacity, const Limits &limits = {}) : capacity_(capacity), limits_(limits)
    {
        for (size_t i = 0; i < capacity_.size(); ++i) {
            if (capacity_[i]) {
                demand_[i].readers.fetch_add(1, std::memory_order_relaxed);
            }
        }
    }
    ReadShares(const ReadShares &) = delete;
    ReadShares &operator=(const ReadShares &) = delete;

    ~ReadShares()
    {
        for (size_t i = 0; i < capacity_.size(); ++i) {
            if (capacity_[i]) {
                demand_[i].readers.fetch_sub(1, std::memory_order_relaxed);
            }
        }
    }

    void Adjust(Limits &maximum, size_t depth, NativeReadStats &stats) const
    {
        for (size_t i = 0; i < capacity_.size(); ++i) {
            if (!capacity_[i]) {
                continue;
            }
            const auto readers = demand_[i].readers.load(std::memory_order_relaxed);
            const auto share = std::max<size_t>(1, capacity_[i] / readers);
            const auto ceiling = limits_[i] ? std::min(depth, limits_[i]) : depth;
            maximum[i] = std::min(ceiling, share);
            stats.fairLimitedBatches |= share < ceiling;
            stats.fairReaders = std::max<uint64_t>(stats.fairReaders, readers);
            stats.fairDepth = stats.fairDepth ? std::min<size_t>(stats.fairDepth, maximum[i]) : maximum[i];
            stats.fairCapacity = stats.fairCapacity ? std::min<size_t>(stats.fairCapacity, capacity_[i]) : capacity_[i];
            stats.fairBatches = 1;
        }
    }

private:
    inline static std::array<RailDemand, MAX_PACKED_RAILS> demand_{};
    const Limits capacity_;
    const Limits limits_;
};

struct Plan {
    ReadShares::Limits railCapacity{};
    std::array<std::vector<Piece>, MAX_PACKED_RAILS> rails;
    size_t longest = 0;
    bool multipleSegments = false;
    size_t fusedChecks = 0;
    size_t activeReads = 0;
    size_t ports = 1;
    size_t fanout = 1;
    size_t jettyLimit = 0;
    size_t submitters = 1;
    bool parallelRails = false;
    size_t postBurst = 1;
    size_t reapBurst = 1;
    bool sqRing = false;
    bool callerWindow = false;
    size_t ringPull = 0;
    size_t laneBase = 0;
    uint32_t sqWrLimit = 0;
    std::array<size_t, MAX_PACKED_RAILS> lanes{};
    std::array<size_t, MAX_PACKED_RAILS> widths{};

    size_t RailDepth(size_t rail, size_t depth) const
    {
        if (!sqWrLimit || !widths[rail]) {
            return depth;
        }
        return std::min(depth, lanes[rail] * (sqWrLimit / widths[rail]));
    }

    size_t PieceCount() const
    {
        size_t total = 0;
        for (const auto &rail : rails) {
            total += rail.size();
        }
        return total;
    }

    // Partition after compaction so adjacent hits and misses do not inflate queue demand.
    void Schedule(size_t limit, size_t chain, size_t depth, size_t pressure, size_t runTarget,
                  uint64_t byteTarget, size_t start)
    {
        jettyLimit = limit;
        laneBase = start;
        const size_t fair = 1 + (limit - 1) / std::max<size_t>(pressure, 1);
        for (size_t r = 0; r < rails.size(); ++r) {
            auto &list = rails[r];
            if (list.empty()) {
                continue;
            }
            size_t target = std::min(depth, fair);
            if (target > 1 && runTarget && byteTarget) {
                uint64_t bytes = 0;
                for (const auto &piece : list) {
                    bytes += piece.size;
                }
                target = std::min<uint64_t>(target, std::max<uint64_t>({ 1, list.size() / runTarget,
                                                                        bytes / byteTarget }));
            }
            if (target > 1 && list.size() == 1 && !list[0].scaleDelta && list[0].size >= target * 4096) {
                const auto original = list[0];
                uint32_t stripe = static_cast<uint32_t>((original.size / target) & ~uint64_t{ 63 });
                list.resize(target);
                for (size_t i = 0; i < target; ++i) {
                    const auto offset = static_cast<uint32_t>(i * stripe);
                    list[i] = { original.segment, original.source + offset, original.destination + offset,
                                i + 1 == target ? original.size - offset : stripe };
                }
                longest = std::max(longest, target);
            }
            lanes[r] = std::min(target, list.size());
            widths[r] = std::min(chain, list.size() / lanes[r]);
        }
    }

    size_t BoundedDepth(size_t chain, size_t depth, size_t wrBudget) const
    {
        return wrBudget ? std::min(depth, wrBudget / fanout / chain) : depth;
    }

    size_t SelectDepth(size_t chain, size_t ceiling, size_t firstWaveWr) const
    {
        const auto sharing = (activeReads * fanout + ports - 1) / ports;
        const auto chains = (longest + chain - 1) / chain;
        const auto fairShare = chain * ceiling / std::max<size_t>(1, sharing * firstWaveWr);
        return std::max<size_t>(1, std::min({ ceiling, chains, fairShare }));
    }

    bool Add(size_t rail, uint64_t segment, uint64_t source, uint64_t destination, uint64_t bytes, uint32_t limit)
    {
        if (rail >= rails.size() || !bytes || !limit || source < segment || bytes > UINT64_MAX - source
            || bytes > UINT64_MAX - destination) {
            return false;
        }
        auto &list = rails[rail];
        while (bytes) {
            auto *last = list.empty() ? nullptr : &list.back();
            const bool merge = last && last->segment == segment && last->source + last->size == source
                               && last->destination + last->size == destination && last->size < limit;
            const auto cap = merge ? limit - last->size : limit;
            auto n = static_cast<uint32_t>(std::min<uint64_t>(bytes, cap));
            if (merge) {
                last->size += n;
            } else {
                if (list.size() == MAX_WR) {
                    return false;
                }
                list.push_back({ segment, source, destination, n });
            }
            bytes -= n;
            source += n;
            destination += n;
        }
        longest = std::max(longest, list.size());
        return true;
    }
};

// Bindings stay pinned until drain. Each reference identifies one parent in the ordered plan.
template <class Span>
bool BuildC4Planes(const std::vector<Span> &spans, uint64_t destination, uint32_t limit, size_t start,
                   uint64_t stripe, Plan &plan)
{
    if (limit < 584 || spans.size() > MAX_WR) {
        return false;
    }
    for (size_t begin = 0; begin < spans.size();) {
        size_t end = begin + 1;
        while (end < spans.size() && &spans[begin].remote == &spans[end].remote) {
            ++end;
        }
        const auto base = destination + begin * 584;
        for (size_t i = begin; i < end; ++i) {
            const auto &span = spans[i];
            const auto segment = span.remote.seg_va();
            const auto source = segment + span.remote.seg_data_offset() + span.offset;
            if (span.length != 584 || span.offset % 584 || source > UINT64_MAX - 584) {
                return false;
            }
            const auto value = base + (i - begin) * 576;
            const auto scale = base + (end - begin) * 576 + (i - begin) * 8;
            auto &rail = plan.rails[(start + i * 584 / stripe) % plan.ports];
            rail.push_back({ segment, source, value, 584, static_cast<uint32_t>(scale - value) });
            plan.longest = std::max(plan.longest, rail.size());
        }
        begin = end;
    }
    return true;
}

struct ReadPartition {
    size_t active;
    bool balance;
};

inline ReadPartition Partition(size_t count, uint64_t bytes, size_t spans, uint32_t limit, uint64_t threshold,
                               size_t activeReads)
{
    size_t active = bytes < threshold ? 1 : count;
    // Near the plan size limit retain the fixed partition so AUTO cannot exhaust a rail's piece capacity.
    const bool balance = activeReads && active > 1 && spans < MAX_WR / 2 && bytes / limit < MAX_WR / 2;
    if (balance && threshold) {
        active = std::min<uint64_t>(active, bytes / std::max<uint64_t>(1, threshold / 2));
    }
    return { active, balance };
}

template <class Span>
bool SameGrant(const Span &a, const Span &b)
{
    return &a.remote == &b.remote && &a.instanceId == &b.instanceId;
}

// Sampling only selects a planner. Both planners still validate the full batch before issuing any READ.
template <class Span>
bool PreferFusedPlan(const std::vector<Span> &spans)
{
    constexpr size_t maxPairs = 15;
    if (spans.size() < 2) {
        return false;
    }
    const auto pairs = std::min(spans.size() - 1, maxPairs);
    const auto last = spans.size() - 2;
    size_t reused = 0;
    for (size_t i = 0; i < pairs; ++i) {
        const auto index = pairs < maxPairs ? i : i * last / (maxPairs - 1);
        reused += SameGrant(spans[index], spans[index + 1]);
    }
    return 3 * reused >= pairs;
}

// Grants remain immutable until drain. Only consecutive references to the same grant share peer validation.
template <class Span>
bool BuildFlatRows(const std::vector<Span> &spans, uint64_t destination, uint32_t limit, size_t start, Plan &plan)
{
    const auto &first = spans.front();
    const auto &peer = first.remote.request_address();
    const Span *previous = nullptr;
    uint64_t segment = 0;
    uint64_t base = 0;
    size_t i = 0;
    for (size_t r = 0; r < plan.fanout; ++r) {
        const auto rail = (start + r) % plan.ports;
        const auto rows = spans.size() / plan.fanout + (r < spans.size() % plan.fanout);
        const auto end = i + rows;
        plan.rails[rail].reserve(rows);
        for (; i < end; ++i) {
            const auto &span = spans[i];
            const auto &remote = span.remote;
            if (!previous || !SameGrant(span, *previous)) {
                segment = remote.seg_va();
                if (!segment || remote.seg_data_offset() > UINT64_MAX - segment || !remote.client_id().empty()
                    || span.instanceId != first.instanceId || remote.request_address().host() != peer.host()
                    || remote.request_address().port() != peer.port()) {
                    return false;
                }
                base = segment + remote.seg_data_offset();
                plan.multipleSegments |= segment != first.remote.seg_va();
                ++plan.fusedChecks;
                previous = &span;
            }
            if (span.length != first.length || span.offset > UINT64_MAX - base
                || !plan.Add(rail, segment, base + span.offset, destination, span.length, limit)) {
                return false;
            }
            destination += span.length;
        }
    }
    return true;
}

template <class Span>
bool Build(const std::vector<Span> &spans, uint64_t destination, uint64_t capacity, uint32_t limit,
           size_t count, size_t start, Plan &plan, uint64_t threshold = STRIPE_THRESHOLD, size_t activeReads = 0,
           bool c4Planes = false, bool alignRows = false, bool fused = false)
{
    if (spans.empty() || plan.longest || !count || count > MAX_PACKED_RAILS
        || !destination || capacity > UINT64_MAX - destination || !limit || spans.front().instanceId.empty()) {
        return false;
    }
    const auto rowBytes = spans.front().length;
    if (fused && !c4Planes && rowBytes && rowBytes <= limit && capacity / rowBytes == spans.size()
        && capacity % rowBytes == 0) {
        const auto active = Partition(count, capacity, spans.size(), limit, threshold, activeReads).active;
        if (spans.size() >= active && spans.size() <= MAX_WR * active && (alignRows || spans.size() % active == 0)) {
            plan.ports = count;
            plan.fanout = active;
            plan.activeReads = activeReads;
            if (BuildFlatRows(spans, destination, limit, start, plan)) {
                return true;
            }
            // A mixed-length batch can have the same total as uniform rows. Rebuild before any post.
            plan = Plan();
        }
    }
    const auto &peer = spans.front().remote.request_address();
    uint64_t total = 0;
    bool uniform = alignRows && !c4Planes && spans.front().length <= limit;
    for (const auto &span : spans) {
        uniform &= span.length == spans.front().length;
        const auto &remote = span.remote;
        if (!span.length || span.length > capacity - total || span.instanceId != spans.front().instanceId
            || !remote.seg_va() || !remote.client_id().empty() || remote.request_address().host() != peer.host()
            || remote.request_address().port() != peer.port() || remote.seg_data_offset() > UINT64_MAX - remote.seg_va()
            || span.offset > UINT64_MAX - remote.seg_va() - remote.seg_data_offset()) {
            return false;
        }
        plan.multipleSegments |= remote.seg_va() != spans.front().remote.seg_va();
        total += span.length;
    }
    const auto [active, balance] = Partition(count, total, spans.size(), limit, threshold, activeReads);
    const auto stripe = total / active + (total % active != 0);
    plan.activeReads = activeReads;
    plan.ports = count;
    plan.fanout = active;
    for (size_t i = 0; i < active; ++i) {
        plan.rails[(start + i) % count].reserve(std::min(MAX_WR, spans.size() / active + 1));
    }
    if (c4Planes) {
        return total == capacity && BuildC4Planes(spans, destination, limit, start, stripe, plan);
    }
    uint64_t current = 0;
    if (uniform && active > 1 && spans.size() >= active && spans.size() <= MAX_WR * active) {
        size_t i = 0;
        for (size_t r = 0; r < active; ++r) {
            const size_t end = i + spans.size() / active + (r < spans.size() % active);
            const size_t rail = (start + r) % count;
            for (; i < end; ++i) {
                const auto &span = spans[i];
                const auto base = span.remote.seg_va();
                const auto source = base + span.remote.seg_data_offset() + span.offset;
                if (!plan.Add(rail, base, source, destination + current, span.length, limit)) {
                    return false;
                }
                current += span.length;
            }
        }
        return true;
    }
    for (const auto &span : spans) {
        uint64_t left = span.length;
        auto base = span.remote.seg_va();
        auto src = base + span.remote.seg_data_offset() + span.offset;
        while (left) {
            size_t rail = (start + current / stripe) % count;
            auto bytes = std::min(left, stripe - current % stripe);
            // Keep a short row intact when ending at its boundary changes the stripe by at most 1/8.
            if (balance && left - bytes <= stripe / 8) {
                bytes = left;
            }
            if (!plan.Add(rail, base, src, destination + current, bytes, limit)) {
                return false;
            }
            current += bytes;
            src += bytes;
            left -= bytes;
        }
    }
    return true;
}

template <typename Wr>
size_t Accepted(const Wr *first, size_t count, const Wr *bad, bool success)
{
    if (!success && bad != nullptr) {
        for (size_t i = 0; i < count; ++i) {
            if (first + i == bad) {
                return i;
            }
        }
    }
    return count;
}

template <typename Result>
struct PostTask {
    size_t rail = 0;
    Submitted *out = nullptr;
    const Piece *pieces;
    size_t count;
    Result result;
    uint64_t posts = 0;
    uint64_t cpuNs = 0;
    uint64_t enter = 0;
    uint64_t leave = 0;
    PostTask *next = nullptr;
    bool skipped = false;
};

// One cursor per rail. A claim transfers only source descriptors, never SQ/CQ ownership.
struct alignas(128) RailPull {
    std::atomic<size_t> next{ 0 };
    const Piece *first = nullptr;
    size_t count = 0;
    size_t chunk = 0;
    size_t initial = 0;
};

struct QueueSlice {
    const Piece *first = nullptr;
    size_t count = 0;
    size_t rail = 0;
    const std::atomic<bool> *cancel = nullptr;
    RailPull *pull = nullptr;
};

// Keep at most depth chains per rail. A failed post can still own a prefix of its chain.
template <typename Result, typename Post, typename Wait, typename Parallel = std::nullptr_t>
Result Execute(const Plan &plan, NativeReadStats &stats, Post post, Wait wait, size_t chain = CHAIN,
               size_t depth = 1, bool refill = true, bool (*ready)(const Submitted &) = nullptr,
               Parallel parallel = nullptr, const QueueSlice *slice = nullptr)
{
    Result result;
    chain = std::clamp(chain, size_t{ 1 }, MAX_CHAIN);
    depth = std::clamp(depth, size_t{ 1 }, MAX_PIPELINE);
    const auto ceiling = depth;
    stats.pipelineCap = static_cast<uint32_t>(ceiling);
    stats.chainLimit = static_cast<uint32_t>(chain);
    stats.activeReads = plan.activeReads;
    stats.autoBatches = plan.activeReads != 0;
    size_t firstWaveWr = 0;
    struct Flight {
        size_t rail;
        Submitted work;
    };
    std::array<Flight, MAX_PACKED_RAILS * DEFAULT_PIPELINE> local;
    size_t capacity = 0;
    std::array<QueueWindow, MAX_PACKED_RAILS> queues;
    stats.jettyLimit = plan.jettyLimit;
    stats.minChain = chain;
    const auto pieceCount = [&](size_t rail) {
        return slice ? (slice->rail == rail ? slice->count : size_t{ 0 }) : plan.rails[rail].size();
    };
    auto widths = plan.widths;
    auto maximum = plan.lanes;
    for (size_t r = 0; r < plan.rails.size(); ++r) {
        auto &width = widths[r];
        width = width ? width : chain;
        maximum[r] = plan.RailDepth(r, depth);
        capacity += std::min(maximum[r], (pieceCount(r) + width - 1) / width);
        stats.minChain = std::min<uint32_t>(stats.minChain, width);
        stats.selectedJetties = std::max<uint32_t>(stats.selectedJetties, plan.lanes[r]);
    }
    std::unique_ptr<Flight[]> extra(capacity > local.size() ? new Flight[capacity] : nullptr);
    auto *pending = extra ? extra.get() : local.data();
    std::array<uint16_t, MAX_PACKED_RAILS * MAX_PIPELINE> order;
    for (size_t i = 0; i < capacity; ++i) {
        order[i] = static_cast<uint16_t>(i);
    }
    size_t outstanding = 0;
    std::array<size_t, MAX_PACKED_RAILS> active{};
    size_t first = 0;
    size_t size = 0;
    const auto wrap = [&](size_t n) { return n < capacity ? n : n - capacity; };
    auto drain = [&](bool onlyReady = false) {
        if (ready && !ready(pending[order[first]].work)) {
            bool found = false;
            for (size_t i = 1; i < size; ++i) {
                auto &candidate = order[wrap(first + i)];
                if (ready(pending[candidate].work)) {
                    std::swap(order[first], candidate);
                    found = true;
                    ++stats.readyReaps;
                    break;
                }
            }
            if (onlyReady && !found) {
                return false;
            }
        }
        auto &item = pending[order[first]];
        auto rc = wait(item.rail, item.work, stats.completed);
        if (result.IsOk() && rc.IsError()) {
            result = rc;
        }
        if (plan.jettyLimit && !slice) {
            queues[item.rail].Remove(item.work.jettyId);
        }
        outstanding -= item.work.count;
        --active[item.rail];
        --size;
        first = wrap(first + 1);
        return true;
    };
    auto track = [&](size_t rail, const Submitted &out, size_t pos) {
        if (plan.jettyLimit && !slice) {
            queues[rail].Add(out.jettyId);
            stats.peakJetties = std::max<uint32_t>(stats.peakJetties, queues[rail].size);
        }
        ++active[rail];
        ++size;
        outstanding += out.count;
        stats.peakSqWrs = std::max<uint32_t>(stats.peakSqWrs, out.sqGranted);
        stats.peakOutstandingWrs = std::max<uint64_t>(stats.peakOutstandingWrs, outstanding);
        stats.peakChains = std::max<uint64_t>(stats.peakChains, size);
        if (pos == 0) {
            firstWaveWr = std::max(firstWaveWr, out.count);
        }
        stats.rails += pos == 0;
        stats.wrs += out.count;
        stats.templatePosts += out.templatePost;
        stats.templateReuses += out.templateReuse;
        if (out.metricSamples) {
            ++stats.metricBatchCalls;
            stats.metricBatchSamples += out.metricSamples;
        }
        stats.earlyCreditPosts += out.earlyCredit;
        stats.completionGroups += static_cast<bool>(out.group);
        stats.dstSges += out.dstSges;
        stats.railBytes[rail] += out.bytes;
        stats.bytes += out.bytes;
    };
    stats.drained = false;
    bool firstWave = true;
    auto prepare = [&](size_t rail, size_t slot, size_t offset, bool canDrain) -> Submitted & {
        auto &item = pending[order[slot]];
        item.rail = rail;
        auto &out = item.work;
        out = Submitted{};
        out.canDrain = canDrain;
        out.sqWrLimit = plan.sqWrLimit;
        if (plan.jettyLimit) {
            out.strictWindow = slice != nullptr || plan.callerWindow;
            out.laneCount = plan.lanes[rail];
            out.laneBase = plan.laneBase;
            out.lane = (offset / widths[rail]) % out.laneCount;
        }
        return out;
    };
    // Refill a free SQ slot before reaping another ready chain. A credit stall keeps the same source.
    if (slice && plan.sqRing) {
        const auto rail = slice->rail;
        const auto width = widths[rail];
        const Piece *data = slice->first;
        size_t left = slice->count;
        size_t cursor = 0;
        bool refillSlot = false;
        while ((left || slice->pull) && result.IsOk() && !slice->cancel->load(std::memory_order_relaxed)) {
            if (size == capacity) {
                drain();
                refillSlot = true;
                continue;
            }
            if (!left) {
                auto *pull = slice->pull;
                const auto offset = pull->next.fetch_add(pull->chunk, std::memory_order_relaxed);
                if (offset >= pull->count) {
                    break;
                }
                data = pull->first + offset;
                left = std::min(pull->chunk, pull->count - offset);
                ++stats.sqRingPulls;
                stats.sqRingPullPieces += left;
            }
            const auto count = std::min(width, left);
            auto &out = prepare(rail, wrap(first + size), cursor, size != 0);
            auto rc = post(rail, data, count, out);
            if (out.blockedCredits && !out.count) {
                ++stats.creditStalls;
                if (size) {
                    drain();
                    refillSlot = true;
                }
                continue;
            }
            result = rc;
            if (out.count) {
                track(rail, out, cursor);
                stats.sqRingBatches = 1;
                ++stats.sqRingPosts;
                stats.sqRingRefills += refillSlot;
                refillSlot = false;
            }
            cursor += count;
            data += count;
            left -= count;
        }
        while (size) {
            drain();
        }
        stats.selectedDepth = depth;
        stats.drained = stats.completed == stats.wrs;
        return result;
    }
    std::array<size_t, MAX_PACKED_RAILS> next{};
    size_t cursor = 0;
    const size_t burst = std::clamp(plan.postBurst, size_t{ 1 }, MAX_POST_BURST);
    const size_t ordinaryReap = plan.submitters > 1 ? plan.submitters * burst : 1;
    const size_t reapLimit = std::max(ordinaryReap, plan.reapBurst);
    stats.burstBatches = ready && plan.reapBurst > 1;
    static_assert(MAX_READ_JETTIES * MAX_POST_BURST <= 64);
    std::unique_ptr<PostTask<Result>[]> scratch;
    if constexpr (!std::is_same_v<Parallel, std::nullptr_t>) {
        if (burst > 1 && plan.submitters > 1) {
            scratch = std::make_unique<PostTask<Result>[]>(std::min(capacity, burst * MAX_READ_JETTIES));
        }
    }
    std::optional<ReadShares> shares;
    if (std::any_of(plan.railCapacity.begin(), plan.railCapacity.end(), [](auto n) { return n != 0; })) {
        shares.emplace(plan.railCapacity, maximum);
    }
    while (result.IsOk() && (!slice || !slice->cancel->load(std::memory_order_relaxed))) {
        if (shares) {
            shares->Adjust(maximum, depth, stats);
        }
        const auto previousStalls = stats.creditStalls;
        bool pendingWork = false;
        bool progress = false;
        if constexpr (!std::is_same_v<Parallel, std::nullptr_t>) {
            if (plan.parallelRails && plan.fanout > 1 && plan.submitters > 1) {
                std::array<PostTask<Result>, MAX_PACKED_RAILS> localTasks;
                auto *tasks = scratch ? scratch.get() : localTasks.data();
                size_t n = 0;
                const auto begin = first + size;
                for (size_t i = 0; i < plan.rails.size() && n < plan.submitters; ++i) {
                    const auto r = (cursor + i) % plan.rails.size();
                    if (next[r] >= plan.rails[r].size() || active[r] >= std::min(depth, maximum[r])) {
                        continue;
                    }
                    auto &task = tasks[n];
                    if (scratch) {
                        task = {};
                    }
                    task.rail = r;
                    task.out = &prepare(r, (begin + n) % capacity, next[r], true);
                    task.pieces = plan.rails[r].data() + next[r];
                    task.count = std::min(widths[r], plan.rails[r].size() - next[r]);
                    ++n;
                }
                if (n > 1) {
                    size_t slots = n;
                    // Each poster owns a sequence on one rail. It never waits for credits in the arena.
                    if (scratch && !(firstWave && plan.activeReads)) {
                        for (size_t i = 0; i < n; ++i) {
                            auto *tail = tasks + i;
                            const size_t r = tail->rail;
                            const auto &pieces = plan.rails[r];
                            const auto room = std::min(burst, std::min(depth, maximum[r]) - active[r]);
                            for (size_t j = 1; j < room && next[r] + j * widths[r] < pieces.size(); ++j) {
                                const auto offset = next[r] + j * widths[r];
                                tail->next = tasks + slots;
                                tail = tail->next;
                                *tail = {};
                                tail->rail = r;
                                tail->out = &prepare(r, (begin + slots) % capacity, offset, true);
                                tail->pieces = pieces.data() + offset;
                                tail->count = std::min(widths[r], pieces.size() - offset);
                                ++slots;
                            }
                        }
                    }
                    parallel(tasks[0].rail, tasks, n);
                    cursor = (tasks[n - 1].rail + 1) % plan.rails.size();
                    ++stats.parallelGroups;
                    for (size_t i = 0; i < slots; ++i) {
                        auto &task = tasks[i];
                        auto &out = *task.out;
                        stats.posts += task.posts;
                        stats.parallelPosts += task.posts;
                        if (task.skipped) {
                            continue;
                        }
                        if (out.blockedCredits && !out.count) {
                            ++stats.creditStalls;
                            continue;
                        }
                        if (result.IsOk() && task.result.IsError()) {
                            result = task.result;
                        }
                        if (out.count) {
                            std::swap(order[(first + size) % capacity], order[(begin + i) % capacity]);
                            track(task.rail, out, next[task.rail]);
                            next[task.rail] += task.count;
                            progress = true;
                        }
                    }
                }
            }
        }
        // With no admission the ordinary path handles blocking or draining an outstanding chain.
        const bool issuedRails = progress;
        pendingWork = issuedRails;
        const auto endRail = slice && slice->rail < plan.rails.size() ? slice->rail + 1 : plan.rails.size();
        for (size_t rail = slice ? slice->rail : 0; !issuedRails && rail < endRail && result.IsOk(); ++rail) {
            const auto count = pieceCount(rail);
            const auto *pieces = slice ? slice->first : plan.rails[rail].data();
            auto &pos = next[rail];
            if (pos >= count) {
                continue;
            }
            pendingWork = true;
            const auto railDepth = std::min(depth, maximum[rail]);
            if (ready && active[rail] >= railDepth) {
                continue;
            }
            while (active[rail] >= railDepth && result.IsOk()) {
                drain();
            }
            if (result.IsError()) {
                break;
            }
            const auto width = widths[rail];
            size_t slots = 1;
            uint64_t retry = 1;
            if constexpr (!std::is_same_v<Parallel, std::nullptr_t>) {
                if (plan.submitters > 1 && plan.lanes[rail] > 1) {
                    slots = std::min({ plan.submitters, plan.lanes[rail], railDepth - active[rail],
                                       (count - pos + width - 1) / width, MAX_READ_JETTIES });
                }
                if (slots > 1) {
                    std::array<PostTask<Result>, MAX_READ_JETTIES> localTasks;
                    auto *tasks = scratch ? scratch.get() : localTasks.data();
                    const size_t posters = slots;
                    if (scratch && !(firstWave && plan.activeReads)) {
                        slots = std::min({ posters * burst, railDepth - active[rail],
                                           (count - pos + width - 1) / width });
                    }
                    const auto begin = first + size;
                    for (size_t i = 0; i < slots; ++i) {
                        const auto offset = pos + i * width;
                        if (scratch) {
                            tasks[i] = {};
                            if (i >= posters) {
                                tasks[i - posters].next = tasks + i;
                            }
                        }
                        tasks[i].rail = rail;
                        tasks[i].out = &prepare(rail, (begin + i) % capacity, offset, true);
                        tasks[i].pieces = pieces + offset;
                        tasks[i].count = std::min(width, count - offset);
                    }
                    parallel(rail, tasks, posters);
                    ++stats.parallelGroups;
                    retry = 0;
                    // Compact accepted slots before retrying holes. Even a failed post may own a prefix.
                    for (size_t i = 0; i < slots; ++i) {
                        auto &task = tasks[i];
                        auto &out = *task.out;
                        stats.posts += task.posts;
                        stats.parallelPosts += task.posts;
                        if (task.skipped || (out.blockedCredits && !out.count)) {
                            stats.creditStalls += !task.skipped;
                            retry |= uint64_t{ 1 } << i;
                            continue;
                        }
                        if (result.IsOk() && task.result.IsError()) {
                            result = task.result;
                        }
                        if (out.count) {
                            std::swap(order[(first + size) % capacity], order[(begin + i) % capacity]);
                            track(rail, out, pos + i * width);
                        }
                    }
                }
            }
            // Retry only zero-WR stalls. The calling thread owns all drain and timeout decisions.
            for (size_t i = 0; retry && result.IsOk() && i < slots; ++i) {
                if (!(retry & (uint64_t{ 1 } << i))) {
                    continue;
                }
                const auto offset = pos + i * width;
                while (result.IsOk() && (!slice || !slice->cancel->load(std::memory_order_relaxed))) {
                    auto &out = prepare(rail, (first + size) % capacity, offset, size != 0);
                    auto rc = post(rail, pieces + offset, std::min(width, count - offset), out);
                    if (!out.blockedCredits || out.count) {
                        result = rc;
                        if (out.count) {
                            track(rail, out, offset);
                        }
                        retry &= ~(uint64_t{ 1 } << i);
                        break;
                    }
                    ++stats.creditStalls;
                    if (size && ready && slots == 1) {
                        break;
                    }
                    if (size) {
                        drain();
                    }
                }
            }
            if (!retry) {
                pos += slots * width;
                progress = true;
            }
        }
        if (!pendingWork) {
            break;
        }
        // The first actual post already paid for source ordering and scatter packing.
        if (firstWave && plan.activeReads) {
            depth = result.IsOk() ? plan.SelectDepth(chain, ceiling, firstWaveWr) : 1;
            if (result.IsOk() && plan.jettyLimit) {
                depth = std::max<size_t>(depth, stats.selectedJetties);
            }
        }
        firstWave = false;
        if (!progress && size) {
            drain();
            for (size_t i = 1; ready && i < reapLimit && size && result.IsOk(); ++i) {
                if (!drain(true)) {
                    break;
                }
                stats.burstReaps += i >= ordinaryReap;
            }
        } else if (ready && plan.reapBurst > 1 && previousStalls != stats.creditStalls) {
            for (size_t i = 0; i < plan.reapBurst && size && result.IsOk() && drain(true); ++i) {
                ++stats.burstReaps;
            }
        }
        if ((!refill || (depth == 1 && !ready)) && *std::max_element(active.begin(), active.end()) >= depth) {
            while (size) {
                drain();
            }
        }
    }
    stats.selectedDepth = depth;
    stats.autoPipelined = plan.activeReads && depth > 1;
    stats.autoStriped = plan.activeReads && stats.rails > 1;
    while (size) {
        drain();
    }
    stats.drained = stats.completed == stats.wrs;
    return result;
}
}  // namespace urma_read
}  // namespace datasystem
#endif
