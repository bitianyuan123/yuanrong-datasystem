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

#ifndef DATASYSTEM_WORKER_OBJECT_CACHE_NATIVE_READ_EXPORTS_H
#define DATASYSTEM_WORKER_OBJECT_CACHE_NATIVE_READ_EXPORTS_H

#include "datasystem/common/flags/flags.h"
#include "datasystem/common/object_cache/native_read.h"
#include "datasystem/worker/object_cache/packed_intervals.h"

DS_DECLARE_uint32(native_read_pool_mb);
DS_DECLARE_bool(native_read_trusted_client);

namespace datasystem {
namespace object_cache {
namespace native_read {
struct Pinned {
    packed::Source source;
    NativeReadGrantPb grant;
};

class Exports {
public:
    Status Apply(ObjectTable &objects, const HostPort &address, bool latch, const std::string &principal,
                 const NativeReadRequestPb &request, const std::vector<std::string> &keys,
                 const std::vector<uint64_t> &versions, NativeReadReplyPb &reply)
    {
        CHECK_FAIL_RETURN_STATUS(request.session().size() == UUID_SIZE && !principal.empty(), K_INVALID,
                                 "Missing native reader identity");
        auto id = principal + request.session();
        reply.set_session(request.session());
        if (request.operation() == Op::RELEASE) {
            return Release(id);
        }
        CHECK_FAIL_RETURN_STATUS(request.operation() == Op::BIND && FLAGS_native_read_pool_mb && IsUrmaEnabled()
                                     && IsRegisterWholeArenaEnabled(), K_NOT_SUPPORTED,
                                 "Native export requires enabled, pre-registered trusted DS pool");
        CHECK_FAIL_RETURN_STATUS(!keys.empty() && keys.size() == versions.size() && keys.size() <= packed::MAX_RANGES,
                                 K_INVALID, "Invalid native bind count");
        std::string instance;
        RETURN_IF_NOT_OK(GetLocalTransportInstanceId(instance));
        const uint64_t limit = uint64_t{ FLAGS_native_read_pool_mb } << 20;
        std::unordered_map<std::string, Pinned> additions;
        uint64_t extra = 0;
        for (size_t i = 0; i < keys.size(); ++i) {
            const auto size = IndexedMemorySize(keys[i]);
            CHECK_FAIL_RETURN_STATUS(size && size <= limit - extra && !additions.count(keys[i]), K_INVALID,
                                     "Invalid or oversized immutable binding");
            auto &pin = additions[keys[i]];
            RETURN_IF_NOT_OK(packed::Pin(objects, keys[i], packed::Group{ 0, 1, size, size }, versions[i],
                                         latch, pin.source));
            auto &src = pin.source;
            auto &grant = pin.grant;
            grant.set_version(src.version);
            grant.set_size(size);
            grant.set_instance_id(instance);
            RETURN_IF_NOT_OK(FillRequestUrmaInfo(address, src.unit->GetPointer(), src.unit->GetOffset(),
                                                 src.meta, grant, src.unit->GetNumaId()));
            RETURN_IF_NOT_OK(CheckGrant(grant));
            extra += size;
        }
        std::lock_guard<std::mutex> guard(mutex_);
        auto found = sessions_.find(id);
        for (const auto &key : keys) {
            auto &pin = additions.at(key);
            if (found != sessions_.end() && found->second.count(key)) {
                const auto &old = found->second.at(key).grant;
                CHECK_FAIL_RETURN_STATUS(old.version() == pin.grant.version()
                                             && old.instance_id() == instance, K_INVALID, "Native version changed");
                extra -= old.size();
                *reply.add_grants() = old;
            } else {
                *reply.add_grants() = pin.grant;
            }
        }
        CHECK_FAIL_RETURN_STATUS(extra <= limit && bytes_ <= limit - extra, K_OUT_OF_MEMORY,
                                 "Native read lease budget exhausted");
        CHECK_FAIL_RETURN_STATUS(additions.size() <= MAX_KEYS && keys_ <= MAX_KEYS - additions.size(),
                                 K_OUT_OF_MEMORY, "Too many exported bindings");
        const auto count = additions.size();
        sessions_[id].merge(additions);
        keys_ += count - additions.size();
        bytes_ += extra;
        return Status::OK();
    }

private:
    Status Release(const std::string &id)
    {
        std::unordered_map<std::string, Pinned> retired;
        {
            std::lock_guard<std::mutex> guard(mutex_);
            auto entry = sessions_.find(id);
            if (entry == sessions_.end()) {
                return Status::OK();
            }
            retired.swap(entry->second);
            sessions_.erase(entry);
            keys_ -= retired.size();
            for (const auto &item : retired) {
                bytes_ -= item.second.grant.size();
            }
        }
        return Status::OK();
    }

    std::mutex mutex_;
    std::unordered_map<std::string, std::unordered_map<std::string, Pinned>> sessions_;
    static constexpr size_t MAX_KEYS = 1U << 20;
    size_t keys_ = 0;
    uint64_t bytes_ = 0;
};

struct ProxyTable {
    std::mutex mutex;
    std::unordered_map<std::string, std::shared_ptr<Session>> sessions;
};
}  // namespace native_read
}  // namespace object_cache
}  // namespace datasystem
#endif
