/**
 * Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#ifndef DATASYSTEM_COMMON_OBJECT_CACHE_NATIVE_READ_H
#define DATASYSTEM_COMMON_OBJECT_CACHE_NATIVE_READ_H

#include <chrono>
#include <mutex>
#include <unordered_map>
#include <unordered_set>
#include "datasystem/common/rdma/fast_transport_manager_wrapper.h"
#include "datasystem/common/util/uuid_generator.h"
#include "datasystem/protos/object_posix.pb.h"

namespace datasystem {
namespace object_cache {
namespace native_read {
using Op = NativeReadRequestPb;
using Clock = std::chrono::steady_clock;
inline uint64_t Elapsed(Clock::time_point start)
{
    return std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() - start).count();
}

inline bool ValidShmWindow(const GetRspPb::ObjectInfoPb &view, uint64_t bytes)
{
    if (view.shm_id().empty() || view.offset() < 0 || view.metadata_size() < 0 || view.data_size() <= 0
        || static_cast<uint64_t>(view.data_size()) != bytes || view.mmap_size() < view.offset()) {
        return false;
    }
    const auto available = view.mmap_size() - view.offset();
    return view.metadata_size() <= available && view.data_size() <= available - view.metadata_size();
}

struct Window {
    std::shared_ptr<void> owner;
    std::shared_ptr<void> mapping;
    uintptr_t base = 0;
    uint64_t length = 0;
    const uint8_t *data = nullptr;
    std::vector<uint64_t> sizes;
};

// Recheck after Pin so an in-flight request cannot undo a newer drop.
struct GrantFence {
    uint64_t sequence = 0;
    Op::Operation last = Op::UNSPECIFIED;
    bool Advance(uint64_t next, Op::Operation op)
    {
        if (!next || next < sequence || (next == sequence && op != last)
            || ((last == Op::RELEASE || last == Op::CLOSE) && last != op)) {
            return false;
        }
        sequence = next;
        last = op;
        return true;
    }
};

// Protected by Session::mutex. Shared keys have one physical pin per session.
class GrantSets {
public:
    void Add(const std::string &id, const std::vector<std::string> &keys)
    {
        auto &members = groups_[id];
        for (const auto &key : keys) {
            if (members.insert(key).second) {
                ++refs_[key];
            }
        }
    }

    std::vector<std::string> LastHolders(const std::string &id, const std::vector<std::string> &subset = {}) const
    {
        std::vector<std::string> keys;
        if (!subset.empty()) {
            for (const auto &key : subset) {
                if (Contains(id, key) && refs_.at(key) == 1) {
                    keys.push_back(key);
                }
            }
            return keys;
        }
        auto it = groups_.find(id);
        if (it != groups_.end()) {
            for (const auto &key : it->second) {
                if (refs_.at(key) == 1) {
                    keys.push_back(key);
                }
            }
        }
        return keys;
    }

    bool Contains(const std::string &id, const std::string &key) const
    {
        auto it = groups_.find(id);
        return it != groups_.end() && it->second.count(key) != 0;
    }

    void Remove(const std::string &id, const std::string &key)
    {
        auto it = groups_.find(id);
        if (it == groups_.end() || !it->second.erase(key)) {
            return;
        }
        if (--refs_.at(key) == 0) {
            refs_.erase(key);
        }
        if (it->second.empty()) {
            groups_.erase(it);
        }
    }

    void Forget(const std::string &id)
    {
        auto it = groups_.find(id);
        if (it == groups_.end()) {
            return;
        }
        for (const auto &key : it->second) {
            if (--refs_.at(key) == 0) {
                refs_.erase(key);
            }
        }
        groups_.erase(it);
    }

    bool Held(const std::string &key) const { return refs_.count(key) != 0; }
    size_t Keys() const { return refs_.size(); }
    size_t Count() const { return groups_.size(); }

private:
    std::unordered_map<std::string, std::unordered_set<std::string>> groups_;
    std::unordered_map<std::string, size_t> refs_;
};

struct Session {
    std::mutex mutex;
    std::unordered_map<std::string, NativeReadGrantPb> bindings;
    std::unordered_map<std::string, std::string> peers;
    std::unordered_set<std::string> proxyKeys;
    std::unordered_set<std::string> pendingDrops;
    std::unordered_map<std::string, std::unordered_set<std::string>> pendingPeers;
    std::string id;
    std::string mode;
    std::string firstKey;
    GrantSets grants;
    GrantFence inbound;
    uint64_t sequence = 0;
    uint64_t NextSequence() { return ++sequence; }
    bool Has(const std::string &key) const
    {
        return mode == "worker" ? proxyKeys.count(key) != 0 : bindings.count(key) != 0;
    }
    void UpdateGauge()
    {
        residentKeys = mode == "worker" ? proxyKeys.size() : bindings.size();
        counters["resident_keys"] = residentKeys;
        counters["peak_keys"] = std::max(counters["peak_keys"], residentKeys);
        counters["pending_drops"] = pendingDrops.size();
        counters["held_keys"] = grants.Keys();
        counters["grant_sets"] = grants.Count();
    }
    void Invalidate(const std::vector<std::string> &keys)
    {
        for (const auto &key : keys) {
            bindings.erase(key);
            proxyKeys.erase(key);
            pendingDrops.insert(key);
        }
        UpdateGauge();
    }

    void ConfirmDrop(const std::vector<std::string> &keys)
    {
        for (const auto &key : keys) {
            pendingDrops.erase(key);
        }
        counters["pending_drops"] = pendingDrops.size();
        counters["dropped_keys"] += keys.size();
    }

    std::string principal;
    std::string tenant;
    bool closed = false;
    uint64_t residentKeys = 0;
    std::shared_ptr<void> quarantine;
    std::unordered_map<std::string, uint64_t> counters;

    ~Session()
    {
        // A lost completion cannot authorize allocator reuse during client teardown.
        if (quarantine) {
            static auto *held = new std::vector<std::shared_ptr<void>>();
            static std::mutex guard;
            std::lock_guard<std::mutex> lock(guard);
            held->emplace_back(std::move(quarantine));
        }
    }

    bool MatchRegistration(const std::string &clientId, const std::string &scope)
    {
        if (clientId.empty()) {
            return false;
        }
        if (principal.empty()) {
            principal = clientId;
            tenant = scope;
        }
        return principal == clientId && tenant == scope;
    }

    bool Rotate(size_t count, uint64_t limit) const
    {
        return residentKeys && (residentKeys >= limit || count > limit - residentKeys);
    }

    void Reset()
    {
        residentKeys = 0;
        counters["resident_keys"] = 0;
        proxyKeys.clear();
        pendingDrops.clear();
        pendingPeers.clear();
        bindings.clear();
        grants = {};
        inbound = {};
        counters["pending_drops"] = 0;
        counters["held_keys"] = 0;
        counters["grant_sets"] = 0;
        peers.clear();
        id.clear();
        firstKey.clear();
        principal.clear();
        tenant.clear();
        mode.clear();
    }

    void Record(const NativeReadReplyPb &stats)
    {
        residentKeys = mode == "worker" ? proxyKeys.size() : bindings.size();
        counters["resident_keys"] = residentKeys;
        counters["peak_keys"] = std::max(counters["peak_keys"], residentKeys);
        counters["hits"] += stats.hits();
        counters["binds"] += stats.binds();
        counters["bytes"] += stats.bytes();
        counters["wrs"] += stats.wrs();
        counters["posts"] += stats.posts();
        counters["completed"] += stats.completed();
        counters["rails"] = std::max(counters["rails"], stats.rails());
        counters["bind_ns"] += stats.bind_ns();
        counters["read_ns"] += stats.read_ns();
        counters["intervals"] += stats.intervals();
        counters["completion_groups"] += stats.completion_groups();
        counters["dst_sges"] += stats.dst_sges();
        counters["post_ns"] += stats.post_ns();
        counters["wait_ns"] += stats.wait_ns();
        ++counters["batches"];
    }
};

inline Status CheckGrant(const NativeReadGrantPb &grant)
{
    CHECK_FAIL_RETURN_STATUS(grant.version() && grant.size() && grant.has_urma_info()
                                 && grant.urma_info().seg_va() && !grant.instance_id().empty()
                                 && grant.urma_info().has_request_address()
                                 && grant.urma_info().client_id().empty(),
                             K_INVALID, "Incomplete native read binding");
    return Status::OK();
}

template <typename Ranges, typename Key, typename Offset, typename Length, typename Submit>
Status Execute(Session &state, const Ranges &ranges, Key key, Offset offset, Length length, uint64_t capacity,
               const std::shared_ptr<void> &destination, NativeReadReplyPb &reply, Submit submit)
{
    CHECK_FAIL_RETURN_STATUS(!state.closed && !state.quarantine && destination && !ranges.empty(),
                             K_INVALID, "Unavailable native read session");
    std::vector<NativeReadSpan> spans;
    spans.reserve(ranges.size());
    uint64_t total = 0;
    auto it = state.bindings.end();
    for (const auto &row : ranges) {
        const auto &name = key(row);
        if (it == state.bindings.end() || it->first != name) {
            it = state.bindings.find(name);
            CHECK_FAIL_RETURN_STATUS(it != state.bindings.end(), K_NOT_FOUND, "Missing native read grant");
        }
        const auto &grant = it->second;
        const auto off = offset(row);
        const auto len = length(row);
        CHECK_FAIL_RETURN_STATUS(off < grant.size() && len && len <= grant.size() - off && len <= capacity - total,
                                 K_INVALID, "Invalid native read span");
        spans.push_back({ grant.urma_info(), off, len, grant.instance_id() });
        total += len;
    }
    CHECK_FAIL_RETURN_STATUS(total == capacity, K_INVALID, "Incomplete native read window");
    auto start = Clock::now();
    state.quarantine = destination;
    NativeReadStats stats;
    auto rc = submit(spans, stats);
    if (stats.drained) {
        state.quarantine.reset();
    }
    RETURN_IF_NOT_OK(rc);
    CHECK_FAIL_RETURN_STATUS(stats.drained && stats.bytes == total && stats.wrs && stats.completed == stats.wrs,
                             K_RUNTIME_ERROR, "Missing native READ completion");
    reply.set_read_ns(Elapsed(start));
    reply.set_intervals(ranges.size());
    reply.set_completion_groups(stats.completionGroups);
    reply.set_dst_sges(stats.dstSges);
    reply.set_post_ns(stats.postNs);
    reply.set_wait_ns(stats.waitNs);
    reply.set_bytes(total);
    reply.set_wrs(stats.wrs);
    reply.set_posts(stats.posts);
    reply.set_completed(stats.completed);
    reply.set_rails(stats.rails);
    return Status::OK();
}
}  // namespace native_read
}  // namespace object_cache
}  // namespace datasystem
#endif
