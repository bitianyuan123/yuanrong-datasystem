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

#ifndef DATASYSTEM_COMMON_RDMA_NATIVE_READ_ROUTES_H
#define DATASYSTEM_COMMON_RDMA_NATIVE_READ_ROUTES_H

#include <algorithm>
#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>

namespace datasystem {
namespace urma_read {
constexpr size_t ROUTE_WIDTH = 32;
constexpr size_t MAX_CHAIN = 128;
constexpr size_t MAX_CHAIN_PARTS = MAX_CHAIN / ROUTE_WIDTH;
static_assert(MAX_CHAIN_PARTS * ROUTE_WIDTH == MAX_CHAIN);
constexpr uint64_t ROUTE_OFFSET = ROUTE_WIDTH - 1;

// Every producer, including ordinary non-READ WRs, reserves from the same monotonic ID source.
inline uint64_t ReserveRouteIds(std::atomic<uint64_t> &sequence, size_t count, uint64_t mask = UINT64_MAX,
                                bool aligned = true, bool chain = false)
{
    const uint64_t padding = aligned ? (chain ? MAX_CHAIN - 1 : ROUTE_OFFSET) : 0;
    uint64_t next = sequence.load(std::memory_order_relaxed);
    uint64_t base;
    do {
        base = (next + padding) & ~padding;
        // A provider generation must contain the entire range, including the tail.
        if ((base & mask) > mask - (count - 1)) {
            base = (base | mask) + 1;
        }
    } while (!sequence.compare_exchange_weak(next, base + count, std::memory_order_relaxed));
    return base & mask;
}

template <typename Event, typename Owner, typename Group, typename Trace>
class ReadRoutes {
public:
    static constexpr size_t CAPACITY = 512;
    static_assert((CAPACITY & (CAPACITY - 1)) == 0 && (MAX_CHAIN & (MAX_CHAIN - 1)) == 0);

    explicit ReadRoutes(bool chain = false)
        : offsetMask_(chain ? MAX_CHAIN - 1 : ROUTE_OFFSET),
          details_(std::make_unique<Details[]>(CAPACITY * (chain ? MAX_CHAIN_PARTS : 1)))
    {
    }

    enum class Registration { REGISTERED, BUSY, INVALID };

    struct Item {
        uint32_t bytes = 0;
        uint32_t chip = UINT32_MAX;
        uint16_t port = UINT16_MAX;
    };

    template <typename Length>
    Registration Insert(uint64_t base, size_t count, const std::shared_ptr<Owner> &owner,
                        const std::shared_ptr<Group> &group, const std::shared_ptr<Trace> &trace, uint64_t createdUs,
                        Length length)
    {
        if ((base & offsetMask_) || count < 2 || count > MAX_CHAIN || !group || !owner) {
            return Registration::INVALID;
        }
        if (count <= offsetMask_ + 1) {
            return InsertPart(base, count, 0, owner, group, trace, createdUs, length);
        }
        for (size_t offset = 0; offset < count; offset += ROUTE_WIDTH) {
            auto status = InsertPart(base + offset, std::min(ROUTE_WIDTH, count - offset), offset, owner, group,
                                     trace, createdUs, length);
            if (status != Registration::REGISTERED) {
                if (offset) {
                    EraseChain(base, offset);
                }
                return status;
            }
        }
        return Registration::REGISTERED;
    }

    bool Contains(uint64_t id)
    {
        auto &slot = Lookup(id);
        std::lock_guard<std::mutex> guard(slot.mutex);
        return Matches(slot, id);
    }

    std::optional<bool> ObservePort(uint64_t id, uint16_t port, uint32_t chip)
    {
        auto &slot = Lookup(id);
        std::lock_guard<std::mutex> guard(slot.mutex);
        if (!Matches(slot, id)) {
            return std::nullopt;
        }
        auto &part = Chunk(slot, id);
        auto index = id & ROUTE_OFFSET;
        auto bit = uint32_t{ 1 } << index;
        if (part.seen & bit) {
            return false;
        }
        part.seen |= bit;
        auto &data = Detail(id);
        data.port[index] = port;
        data.chip[index] = chip;
        if (auto *event = slot.Individual(id & offsetMask_)) {
            event->SetLocalPortId(port);
            event->SetLocalPortChipId(chip);
        }
        return true;
    }

    template <typename Timing>
    bool Dispatch(uint64_t id, bool failed, const Timing &timing)
    {
        auto &slot = Lookup(id);
        std::lock_guard<std::mutex> guard(slot.mutex);
        const auto index = id & offsetMask_;
        auto &part = Chunk(slot, id);
        if (!Matches(slot, id)) {
            return false;
        }
        auto bit = uint32_t{ 1 } << (id & ROUTE_OFFSET);
        if (part.dispatched & bit) {
            return true;
        }
        part.dispatched |= bit;
        if (failed || slot.Individual(index)) {
            return false;
        }
        part.completed |= bit;
        if (slot.trace) {
            slot.trace->Complete(slot.offset + index, timing);
        }
        slot.group->Complete(slot.offset + index, false);
        return true;
    }

    // Failed polls and overflow are replayed by the caller. No partial publication before grouping succeeds.
    template <typename Timing, typename Set>
    size_t DispatchFolded(const uint64_t *keys, size_t count, const Timing &timing, Set &legacy, bool failed,
                          uint64_t &published)
    {
        if (failed || count < 8 || offsetMask_ != MAX_CHAIN - 1) {
            return 0;
        }
        struct Chain {
            uint64_t base;
            std::array<uint32_t, MAX_CHAIN_PARTS> masks;
        };
        std::array<Chain, 8> groups;
        size_t used = 0;
        const auto first = keys[0] & ~offsetMask_;
        if ((keys[count - 1] & ~offsetMask_) == first && keys[count - 1] - keys[0] == count - 1) {
            size_t verified = 1;
            while (verified < count && keys[verified] == keys[0] + verified) {
                ++verified;
            }
            if (verified == count) {
                groups[used++] = Chain{ first, {} };
                for (size_t pos = 0; pos < count;) {
                    const auto offset = keys[pos] & ROUTE_OFFSET;
                    const auto n = std::min<size_t>(ROUTE_WIDTH - offset, count - pos);
                    groups[0].masks[(keys[pos] & offsetMask_) / ROUTE_WIDTH] = Mask(n) << offset;
                    pos += n;
                }
            }
        }
        for (size_t i = used ? count : 0; i < count; ++i) {
            const auto base = keys[i] & ~offsetMask_;
            size_t index = 0;
            while (index < used && groups[index].base != base) {
                ++index;
            }
            if (index == used) {
                if (used == groups.size()) {
                    return 0;
                }
                groups[used++] = Chain{ base, {} };
            }
            groups[index].masks[(keys[i] & offsetMask_) / ROUTE_WIDTH] |= uint32_t{ 1 } << (keys[i] & ROUTE_OFFSET);
        }
        for (size_t i = 0; i < used; ++i) {
            const auto &group = groups[i];
            auto &slot = Lookup(group.base);
            std::lock_guard<std::mutex> guard(slot.mutex);
            if (PublishChainLocked(slot, group.base, group.masks, timing)) {
                ++published;
                continue;
            }
            for (size_t j = 0; j < MAX_CHAIN_PARTS; ++j) {
                const auto start = group.base + j * ROUTE_WIDTH;
                const auto mask = group.masks[j];
                if (mask) {
                    auto pending = mask & ~PublishLocked(slot, start, mask, timing);
                    while (pending) {
                        legacy.insert(start + __builtin_ctz(pending));
                        pending &= pending - 1;
                    }
                }
            }
        }
        return used;
    }

    // Verify every returned ID before publishing any bit. A tail alone never completes a prefix.
    template <typename Timing, typename Set>
    bool DispatchRun(const uint64_t *keys, size_t count, const Timing &timing, Set &legacy)
    {
        if (count < 8 || keys[count - 1] - keys[0] != count - 1) {
            return false;
        }
        for (size_t i = 1; i < count; ++i) {
            if (keys[i] != keys[0] + i) {
                return false;
            }
        }
        for (size_t i = 0; i < count;) {
            auto &slot = Lookup(keys[i]);
            std::lock_guard<std::mutex> guard(slot.mutex);
            do {
                const auto base = keys[i] & ~ROUTE_OFFSET;
                const auto offset = keys[i] & ROUTE_OFFSET;
                const auto n = std::min<size_t>(ROUTE_WIDTH - offset, count - i);
                const uint32_t mask = Mask(n) << offset;
                auto pending = mask & ~PublishLocked(slot, base, mask, timing);
                while (pending) {
                    legacy.insert(base + __builtin_ctz(pending));
                    pending &= pending - 1;
                }
                i += n;
            } while (i < count && (keys[i] & offsetMask_));
        }
        return true;
    }

    template <typename Timing, typename Set>
    void DispatchBatch(const uint64_t *keys, size_t count, const Timing &timing, Set &legacy, bool hasFailures)
    {
        if (hasFailures) {
            legacy.insert(keys, keys + count);
            return;
        }
        // The JFC may interleave unordered CQEs from multiple chains. Keep one mask per route.
        if (count >= 8 && (keys[0] & ~ROUTE_OFFSET) != (keys[count - 1] & ~ROUTE_OFFSET)) {
            if (offsetMask_ != ROUTE_OFFSET && (keys[0] & ~offsetMask_) == (keys[count - 1] & ~offsetMask_)
                && DispatchOneChain(keys, count, timing, legacy)) {
                return;
            }
            std::array<uint64_t, 8> bases{};
            std::array<uint32_t, 8> masks{};
            auto publish = [&](size_t i) {
                auto pending = masks[i] & ~Publish(bases[i], masks[i], timing);
                while (pending) {
                    legacy.insert(bases[i] + __builtin_ctz(pending));
                    pending &= pending - 1;
                }
            };
            for (size_t i = 0; i < count; ++i) {
                auto base = keys[i] & ~ROUTE_OFFSET;
                auto bucket = (base / ROUTE_WIDTH) % masks.size();
                if (masks[bucket] && bases[bucket] != base) {
                    publish(bucket);
                    masks[bucket] = 0;
                }
                bases[bucket] = base;
                masks[bucket] |= uint32_t{ 1 } << (keys[i] & ROUTE_OFFSET);
            }
            for (size_t i = 0; i < masks.size(); ++i) {
                if (masks[i]) {
                    publish(i);
                }
            }
            return;
        }
        for (size_t begin = 0; begin < count;) {
            const uint64_t base = keys[begin] & ~ROUTE_OFFSET;
            uint32_t mask = 0;
            auto end = begin;
            do {
                mask |= uint32_t{ 1 } << (keys[end] & ROUTE_OFFSET);
                ++end;
            } while (end < count && (keys[end] & ~ROUTE_OFFSET) == base);
            const uint32_t unhandled = mask & ~Publish(base, mask, timing);
            if (unhandled) {
                for (auto i = begin; i < end; ++i) {
                    if (unhandled & (uint32_t{ 1 } << (keys[i] & ROUTE_OFFSET))) {
                        legacy.insert(keys[i]);
                    }
                }
            }
            begin = end;
        }
    }

    // The same lock serializes lazy promotion with CQ dispatch. An earlier CQE must leave the waiter ready.
    template <typename Factory>
    bool Materialize(uint64_t id, std::shared_ptr<Event> &out, Factory make)
    {
        auto &slot = Lookup(id);
        std::lock_guard<std::mutex> guard(slot.mutex);
        if (!Matches(slot, id)) {
            return false;
        }
        if (!slot.events) {
            slot.events = std::make_unique<Events>();
        }
        const auto index = id & offsetMask_;
        auto &event = (*slot.events)[index];
        if (!event) {
            const auto &part = Chunk(slot, id);
            const auto pos = id & ROUTE_OFFSET;
            const auto &data = Detail(id);
            Item item;
            item.bytes = slot.uniformBytes ? slot.uniformBytes : data.bytes[pos];
            if (part.seen & (uint32_t{ 1 } << pos)) {
                item.chip = data.chip[pos];
                item.port = data.port[pos];
            }
            event = make(slot.owner.lock(), item, slot.createdUs);
            event->AttachReadGroup(slot.group, slot.offset + index);
            if (slot.trace) {
                event->AttachReadTrace(slot.trace, slot.offset + index);
            }
            if (part.completed & (uint32_t{ 1 } << pos)) {
                event->NotifyAll();
            }
        }
        out = event;
        return true;
    }

    // Called only for a drained chain or a registration rolled back before posting.
    bool EraseChain(uint64_t base, size_t count)
    {
        if ((base & offsetMask_) || !count || count > MAX_CHAIN) {
            return false;
        }
        if (count <= offsetMask_ + 1) {
            return Erase(base, count, 0);
        }
        for (size_t offset = 0; offset < count; offset += ROUTE_WIDTH) {
            if (!Erase(base + offset, std::min(ROUTE_WIDTH, count - offset), offset)) {
                return false;
            }
        }
        return true;
    }

    bool Erase(uint64_t id, size_t count = 1, size_t offset = MAX_CHAIN)
    {
        const auto index = id & offsetMask_;
        if (!count || count > (offsetMask_ + 1) - index) {
            return false;
        }
        auto &slot = Lookup(id);
        std::lock_guard<std::mutex> guard(slot.mutex);
        if (!Matches(slot, id) || (offset != MAX_CHAIN && slot.offset != offset)) {
            return false;
        }
        if (!index && slot.live == count && slot.prefix == count) {
            slot.live = 0;
        } else {
            // Partial posts and timeout cleanup can leave holes. Check every bit before erasing any.
            for (size_t i = 0; i < count; ++i) {
                if (!Matches(slot, id + i)) {
                    return false;
                }
            }
            for (size_t i = 0; i < count; ++i) {
                Chunk(slot, id + i).live &= ~(uint32_t{ 1 } << ((id + i) & ROUTE_OFFSET));
                if (slot.events) {
                    (*slot.events)[index + i].reset();
                }
            }
            slot.live -= count;
            slot.prefix = std::min<uint32_t>(slot.prefix, index);
        }
        if (!slot.live) {
            slot.events.reset();
            slot.trace.reset();
            slot.group.reset();
            slot.owner.reset();
        }
        size_.fetch_sub(count, std::memory_order_relaxed);
        return true;
    }

    size_t Size() const
    {
        return size_.load(std::memory_order_relaxed);
    }

private:
    struct Part {
        uint32_t live = 0;
        uint32_t completed = 0;
        uint32_t dispatched = 0;
        uint32_t seen = 0;
    };

    struct Details {
        std::array<uint32_t, ROUTE_WIDTH> bytes;
        std::array<uint16_t, ROUTE_WIDTH> port;
        std::array<uint32_t, ROUTE_WIDTH> chip;
    };

    // All masks, including port observations and promotions, share the chain's single lock.
    using Events = std::array<std::shared_ptr<Event>, MAX_CHAIN>;
    struct alignas(64) Slot {
        std::mutex mutex;
        uint64_t base = 0;
        uint64_t createdUs = 0;
        uint32_t offset = 0;
        uint32_t live = 0;
        uint32_t prefix = 0;
        uint32_t uniformBytes = 0;
        std::shared_ptr<Group> group;
        std::shared_ptr<Trace> trace;
        std::weak_ptr<Owner> owner;
        std::unique_ptr<Events> events;
        std::array<Part, MAX_CHAIN_PARTS> parts;

        Event *Individual(size_t index)
        {
            return events ? (*events)[index].get() : nullptr;
        }
    };

    template <typename Length>
    Registration InsertPart(uint64_t base, size_t count, size_t offset, const std::shared_ptr<Owner> &owner,
                            const std::shared_ptr<Group> &group, const std::shared_ptr<Trace> &trace, uint64_t createdUs,
                            Length &length)
    {
        auto &slot = Lookup(base);
        std::lock_guard<std::mutex> guard(slot.mutex);
        if (slot.live) {
            return slot.base == base ? Registration::INVALID : Registration::BUSY;
        }
        slot.base = base;
        slot.offset = static_cast<uint32_t>(offset);
        slot.owner = owner;
        slot.group = group;
        slot.trace = trace;
        slot.createdUs = createdUs;
        slot.live = slot.prefix = static_cast<uint32_t>(count);
        slot.uniformBytes = 0;
        if (offsetMask_ != ROUTE_OFFSET) {
            slot.uniformBytes = length(0);
            for (size_t i = 1; i < count; ++i) {
                if (length(i) != slot.uniformBytes) {
                    slot.uniformBytes = 0;
                    break;
                }
            }
        }
        for (size_t i = 0; i <= offsetMask_; i += ROUTE_WIDTH) {
            auto &part = slot.parts[i / ROUTE_WIDTH];
            if (i >= count) {
                part.live = 0;
                continue;
            }
            const size_t n = std::min(ROUTE_WIDTH, count - i);
            part.completed = part.dispatched = part.seen = 0;
            part.live = Mask(n);
            if (!slot.uniformBytes) {
                auto &data = Detail(base + i);
                for (size_t j = 0; j < n; ++j) {
                    data.bytes[j] = length(offset + i + j);
                }
            }
        }
        size_.fetch_add(count, std::memory_order_relaxed);
        return Registration::REGISTERED;
    }

    template <typename Timing, typename Set>
    bool DispatchOneChain(const uint64_t *keys, size_t count, const Timing &timing, Set &legacy)
    {
        const auto base = keys[0] & ~offsetMask_;
        std::array<uint32_t, MAX_CHAIN_PARTS> masks{};
        for (size_t i = 0; i < count; ++i) {
            if ((keys[i] & ~offsetMask_) != base) {
                return false;
            }
            masks[(keys[i] & offsetMask_) / ROUTE_WIDTH] |= uint32_t{ 1 } << (keys[i] & ROUTE_OFFSET);
        }
        auto &slot = Lookup(base);
        std::lock_guard<std::mutex> guard(slot.mutex);
        for (size_t i = 0; i < masks.size(); ++i) {
            if (!masks[i]) {
                continue;
            }
            const auto start = base + i * ROUTE_WIDTH;
            auto pending = masks[i] & ~PublishLocked(slot, start, masks[i], timing);
            while (pending) {
                legacy.insert(start + __builtin_ctz(pending));
                pending &= pending - 1;
            }
        }
        return true;
    }

    template <typename Timing>
    bool PublishChainLocked(Slot &slot, uint64_t base, const std::array<uint32_t, MAX_CHAIN_PARTS> &masks,
                            const Timing &timing)
    {
        if (slot.base != base || !slot.live || slot.live != slot.prefix || slot.events || slot.offset
            || !slot.group->CoversChain(slot.live)) {
            return false;
        }
        bool fresh = false;
        for (size_t i = 0; i < MAX_CHAIN_PARTS; ++i) {
            const auto &part = slot.parts[i];
            if (!part.live) {
                if (masks[i]) {
                    return false;
                }
                continue;
            }
            if (part.dispatched != part.completed || (part.completed | masks[i]) != part.live) {
                return false;
            }
            fresh |= part.completed != part.live;
        }
        if (!fresh) {
            return false;
        }
        for (size_t i = 0; i < MAX_CHAIN_PARTS; ++i) {
            auto &part = slot.parts[i];
            if (part.live) {
                if (slot.trace) {
                    slot.trace->CompleteMask(part.live & ~part.completed, timing, i * ROUTE_WIDTH);
                }
                part.completed = part.dispatched = part.live;
            }
        }
        slot.group->PublishVerifiedChain();
        return true;
    }

    template <typename Timing>
    uint32_t Publish(uint64_t base, uint32_t mask, const Timing &timing)
    {
        auto &slot = Lookup(base);
        std::lock_guard<std::mutex> guard(slot.mutex);
        return PublishLocked(slot, base, mask, timing);
    }

    template <typename Timing>
    uint32_t PublishLocked(Slot &slot, uint64_t base, uint32_t mask, const Timing &timing)
    {
        if (slot.base != (base & ~offsetMask_) || !slot.live) {
            return 0;
        }
        auto &part = Chunk(slot, base);
        const auto start = base & offsetMask_;
        mask &= part.live;
        if (slot.events) {
            for (auto pending = mask; pending; pending &= pending - 1) {
                const auto i = __builtin_ctz(pending);
                if (slot.Individual(start + i)) {
                    mask &= ~(uint32_t{ 1 } << i);
                }
            }
        }
        const auto fresh = mask & ~part.dispatched;
        if (fresh) {
            part.dispatched |= fresh;
            part.completed |= fresh;
            if (slot.trace) {
                slot.trace->CompleteMask(fresh, timing, slot.offset + start);
            }
            slot.group->CompleteMask(fresh, slot.offset + start);
        }
        return mask;
    }

    static uint32_t Mask(size_t count)
    {
        return static_cast<uint32_t>((uint64_t{ 1 } << count) - 1);
    }

    Slot &Lookup(uint64_t id)
    {
        return slots_[(offsetMask_ == ROUTE_OFFSET ? id / ROUTE_WIDTH : id / MAX_CHAIN) % CAPACITY];
    }

    Part &Chunk(Slot &slot, uint64_t id)
    {
        return slot.parts[(id & offsetMask_) / ROUTE_WIDTH];
    }

    Details &Detail(uint64_t id)
    {
        return details_[(id & ((offsetMask_ + 1) * CAPACITY - 1)) / ROUTE_WIDTH];
    }

    bool Matches(Slot &slot, uint64_t id)
    {
        return slot.live && slot.base == (id & ~offsetMask_)
               && (Chunk(slot, id).live & (uint32_t{ 1 } << (id & ROUTE_OFFSET)));
    }

    const uint64_t offsetMask_;
    std::unique_ptr<Details[]> details_;
    std::array<Slot, CAPACITY> slots_;
    std::atomic<size_t> size_{ 0 };
};
}  // namespace urma_read
}  // namespace datasystem
#endif
