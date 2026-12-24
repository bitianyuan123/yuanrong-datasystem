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

#ifndef DATASYSTEM_WORKER_OBJECT_CACHE_PACKED_INTERVALS_H
#define DATASYSTEM_WORKER_OBJECT_CACHE_PACKED_INTERVALS_H

#include <array>
#include <atomic>
#include <future>
#include <iterator>
#include <cstring>
#include <unordered_set>
#include "datasystem/common/object_cache/shm_guard.h"
#include "datasystem/worker/object_cache/object_kv.h"
#include "datasystem/worker/object_cache/interval_owner_hints.h"

namespace datasystem {
namespace object_cache {
namespace packed {
constexpr int MAX_RANGES = 10000;
constexpr uint32_t MAX_PER_KEY = 256;
constexpr uint64_t MAX_BYTES = 64ULL << 20;
constexpr uint32_t VERSION = 1;

struct Group {
    int first;
    int count;
    uint64_t bytes;
    uint64_t objectSize;
};

constexpr size_t MAX_PARALLEL_OWNERS = 8;

template <typename Routes, typename Enqueue, typename Fetch>
Status FetchOwners(Routes &routes, size_t limit, Enqueue enqueue, Fetch fetch)
{
    limit = std::min(limit, MAX_PARALLEL_OWNERS);
    std::array<std::future<Status>, MAX_PARALLEL_OWNERS - 1> pending;
    try {
        auto it = routes.begin();
        while (it != routes.end()) {
            size_t count = 0;
            while (count + 1 < limit && std::next(it) != routes.end()) {
                auto work = std::make_shared<std::packaged_task<Status()>>([&fetch, it] { return fetch(*it, true); });
                pending[count] = work->get_future();
                if (!enqueue([work] { (*work)(); })) {
                    pending[count] = {};
                    break;
                }
                ++count;
                ++it;
            }
            auto rc = fetch(*it++, false);
            for (size_t i = 0; i < count; ++i) {
                auto remote = pending[i].get();
                if (rc.IsOk()) {
                    rc = std::move(remote);
                }
            }
            RETURN_IF_NOT_OK(rc);
        }
        return Status::OK();
    } catch (...) {
        // Posted work borrows request buffers. Even enqueue can throw after transferring ownership.
        for (auto &task : pending) {
            if (task.valid()) {
                task.wait();
            }
        }
        RETURN_STATUS(K_RUNTIME_ERROR, "Packed owner dispatch failed");
    }
}

template <typename Counts, typename Values, typename Key>
Status Validate(int keys, const Counts &counts, const Values &offsets, const Values &sizes, Key key,
                std::vector<Group> &groups)
{
    CHECK_FAIL_RETURN_STATUS(keys > 0 && keys == counts.size() && offsets.size() == sizes.size()
                                 && offsets.size() <= MAX_RANGES && keys <= offsets.size(),
                             K_INVALID, "Invalid interval counts");
    int pos = 0;
    uint64_t total = 0;
    groups.reserve(keys);
    std::unordered_set<std::string_view> unique;
    unique.reserve(keys);
    for (int i = 0; i < keys; ++i) {
        std::string_view name = key(i);
        auto bound = IndexedMemorySize(name);
        auto n = counts[i];
        CHECK_FAIL_RETURN_STATUS(bound && unique.insert(name).second && n > 0 && n <= MAX_PER_KEY
                                     && static_cast<int>(n) <= offsets.size() - pos,
                                 K_INVALID, "Invalid packed key or group size");
        Group group{ pos, static_cast<int>(n), 0, bound };
        uint64_t end = 0;
        for (int j = 0; j < group.count; ++j, ++pos) {
            auto start = offsets[pos];
            auto len = sizes[pos];
            CHECK_FAIL_RETURN_STATUS(start >= end && start < bound && len > 0 && len <= bound - start
                                         && len <= MAX_BYTES - total,
                                     K_INVALID, "Invalid packed range or budget");
            end = start + len;
            group.bytes += len;
            total += len;
        }
        groups.emplace_back(group);
    }
    CHECK_FAIL_RETURN_STATUS(pos == offsets.size(), K_INVALID, "Trailing packed ranges");
    return Status::OK();
}

struct Source {
    std::shared_ptr<ShmGuard> guard;
    std::shared_ptr<ShmUnit> unit;
    uint64_t version = 0;
    uint64_t meta = 0;
};

inline Status Pin(const std::shared_ptr<SafeObjType> &entry, const Group &group, uint64_t version, bool latch,
                  Source &source, bool retry = true)
{
    CHECK_FAIL_RETURN_STATUS(entry, K_WORKER_PULL_OBJECT_NOT_FOUND, "Packed source not resident");
    RETURN_IF_NOT_OK(entry->TryRLock());
    Raii release([&entry] { entry->RUnlock(); });
    auto *object = entry->Get();
    CHECK_FAIL_RETURN_STATUS(object && !object->IsAppend() && !object->IsInvalid() && object->IsPublished() && object->IsBinary()
                                 && !object->stateInfo.IsCacheInvalid() && object->IsShmUnitExistsAndComplete()
                                 && object->modeInfo.GetWriteMode() == WriteMode::NONE_L2_CACHE
                                 && (!version || version == object->GetCreateTime())
                                 && object->GetDataSize() == group.objectSize,
                             K_WORKER_PULL_OBJECT_NOT_FOUND, "Invalid or stale packed source");
    source.version = object->GetCreateTime();
    source.meta = object->GetMetadataSize();
    source.unit = object->GetShmUnit();
    CHECK_FAIL_RETURN_STATUS(source.meta <= source.unit->size
                                 && object->GetDataSize() <= source.unit->size - source.meta,
                             K_INVALID, "Packed source outside allocation");
    source.guard = std::make_shared<ShmGuard>(source.unit, object->GetDataSize(), source.meta);
    if (latch) {
        RETURN_IF_NOT_OK(source.guard->TryRLatch(retry));
    }
    return Status::OK();
}

inline Status Pin(ObjectTable &table, const std::string &key, const Group &group, uint64_t version, bool latch,
                  Source &source)
{
    return Pin(table.FindIfPresent(key), group, version, latch, source);
}

template <typename Values>
Status Copy(const Source &source, const Group &group, const Values &offsets, const Values &sizes, RpcMessage &message)
{
    RETURN_IF_NOT_OK(message.AllocMem(group.bytes));
    auto *dst = static_cast<uint8_t *>(message.Data());
    auto *src = static_cast<const uint8_t *>(source.unit->GetPointer()) + source.meta;
    for (int p = group.first; p < group.first + group.count; ++p) {
        std::memcpy(dst, src + offsets[p], sizes[p]);
        dst += sizes[p];
    }
    return Status::OK();
}

// A failed transport may still access memory. Fence this path until the process is drained.
template <typename T>
class Fence {
public:
    static bool Closed()
    {
        return closed_.load(std::memory_order_acquire);
    }
    static void Hold(std::shared_ptr<T> value)
    {
        closed_.store(true, std::memory_order_release);
        static auto *held = new std::vector<std::shared_ptr<T>>();
        static std::mutex lock;
        std::lock_guard<std::mutex> guard(lock);
        held->emplace_back(std::move(value));
    }
private:
    inline static std::atomic<bool> closed_{false};
};
}  // namespace packed
}  // namespace object_cache
}  // namespace datasystem
#endif
