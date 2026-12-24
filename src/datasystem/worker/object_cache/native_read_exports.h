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

#include "datasystem/common/ak_sk/hasher.h"
#include "datasystem/common/flags/flags.h"
#include "datasystem/common/object_cache/native_read.h"
#include "datasystem/worker/client_manager/client_info.h"
#include "datasystem/worker/object_cache/packed_intervals.h"

DS_DECLARE_uint32(native_read_pool_mb);
DS_DECLARE_bool(native_read_trusted_client);
DS_DECLARE_bool(native_read_offline_recovery);

namespace datasystem {
namespace object_cache {
namespace native_read {
struct Pinned {
    packed::Source source;
    NativeReadGrantPb grant;
};

inline Status VerifyCommit(std::string_view key, const char *payload, uint64_t size)
{
    CHECK_FAIL_RETURN_STATUS(payload && IsIndexedData3(key, size), K_INVALID,
                             "Commit verification requires a digest-bearing object");
    Hasher hasher;
    std::unique_ptr<unsigned char[]> bytes;
    unsigned int length = 0;
    RETURN_IF_NOT_OK(hasher.HashSHA256(payload, size, bytes, length));
    CHECK_FAIL_RETURN_STATUS(MatchesData3Digest(key, size, bytes.get(), length), K_INVALID,
                             "Published immutable payload differs from digest");
    return Status::OK();
}

class Exports {
public:
    void Disconnect(const std::string &registration)
    {
        const auto prefix = ClientPrefix(registration);
        size_t sessions = 0;
        size_t keys = 0;
        uint64_t bytes = 0;
        {
            std::lock_guard<std::mutex> guard(mutex_);
            for (auto &[id, pins] : sessions_) {
                if (id.compare(0, prefix.size(), prefix) != 0) {
                    continue;
                }
                fences_.at(id).detached = true;
                ++sessions;
                keys += pins.size();
                for (const auto &item : pins) {
                    bytes += item.second.grant.size();
                }
            }
        }
        if (sessions) {
            LOG(WARNING) << "Native READ quarantined after disconnect: sessions=" << sessions << " keys=" << keys
                         << " bytes=" << bytes << ". External DMA fencing required before offline recovery.";
        }
    }

    Status Recover(const std::string &tenant, const NativeReadRequestPb &request)
    {
        CHECK_FAIL_RETURN_STATUS(FLAGS_native_read_trusted_client && FLAGS_native_read_offline_recovery
                                     && !request.retired_registration().empty()
                                     && request.retired_registration().size() <= 256, K_NOT_SUPPORTED,
                                 "External DMA fencing and trusted offline recovery required");
        auto id = ClientPrefix(request.retired_registration()) + tenant + request.session();
        std::unordered_map<std::string, Pinned> retired;
        {
            std::lock_guard<std::mutex> guard(mutex_);
            auto fence = fences_.find(id);
            CHECK_FAIL_RETURN_STATUS(fence != fences_.end() && fence->second.detached, K_NOT_READY,
                                     "Native session is not a detached registration in this tenant");
            Detach(id, nullptr, retired);
        }
        LOG(WARNING) << "Native READ externally fenced, reclaimed keys=" << retired.size();
        return Status::OK();
    }

    Status Apply(ObjectTable &objects, const HostPort &address, bool latch, const std::string &principal,
                 const NativeReadRequestPb &request, const std::vector<std::string> &keys,
                 const std::vector<uint64_t> &versions, NativeReadReplyPb &reply, bool verifyCommit = false,
                 const std::shared_ptr<worker::ClientInfo> &client = nullptr,
                 const std::shared_ptr<ShmUnit> &createdUnit = nullptr)
    {
        CHECK_FAIL_RETURN_STATUS(request.session().size() == UUID_SIZE && !principal.empty(), K_INVALID,
                                 "Missing native reader identity");
        auto id = principal + request.session();
        reply.set_session(request.session());
        reply.set_sequence(request.sequence());
        if (request.operation() == Op::RELEASE || request.operation() == Op::DROP
            || request.operation() == Op::CLEAR) {
            std::unordered_map<std::string, Pinned> retired;
            std::lock_guard<std::mutex> guard(mutex_);
            RETURN_IF_NOT_OK(Advance(id, request, client));
            Detach(id, request.operation() == Op::DROP ? &keys : nullptr, retired);
            return Status::OK();
        }
        CHECK_FAIL_RETURN_STATUS(request.operation() == Op::BIND && FLAGS_native_read_pool_mb && IsUrmaEnabled()
                                     && IsRegisterWholeArenaEnabled(), K_NOT_SUPPORTED,
                                 "Native export requires enabled, pre-registered trusted DS pool");
        CHECK_FAIL_RETURN_STATUS(!keys.empty() && keys.size() == versions.size() && keys.size() <= packed::MAX_RANGES,
                                 K_INVALID, "Invalid native bind count");
        {
            std::lock_guard<std::mutex> guard(mutex_);
            RETURN_IF_NOT_OK(Advance(id, request, client));
        }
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
            if (verifyCommit && createdUnit) {
                // Publish drops the object lock before Pin. Require the exact allocation and generation.
                CHECK_FAIL_RETURN_STATUS(versions[i] && createdUnit == src.unit, K_INVALID,
                                         "Published allocation changed before binding");
            } else if (verifyCommit) {
                auto *data = reinterpret_cast<const char *>(src.unit->GetPointer()) + src.meta;
                RETURN_IF_NOT_OK(VerifyCommit(keys[i], data, size));
            }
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
        RETURN_IF_NOT_OK(Advance(id, request, client));
        auto found = sessions_.find(id);
        size_t newKeys = 0;
        for (const auto &key : keys) {
            auto &pin = additions.at(key);
            if (found != sessions_.end() && found->second.count(key)) {
                const auto &old = found->second.at(key).grant;
                CHECK_FAIL_RETURN_STATUS(old.version() == pin.grant.version()
                                             && old.instance_id() == instance, K_INVALID, "Native version changed");
                if (verifyCommit) {
                    const auto &before = old.urma_info();
                    const auto &after = pin.grant.urma_info();
                    CHECK_FAIL_RETURN_STATUS(before.seg_va() == after.seg_va()
                                                 && before.seg_data_offset() == after.seg_data_offset(),
                                             K_INVALID, "Verified allocation differs from held grant");
                }
                extra -= old.size();
                *reply.add_grants() = old;
            } else {
                ++newKeys;
                *reply.add_grants() = pin.grant;
            }
        }
        CHECK_FAIL_RETURN_STATUS(extra <= limit && bytes_ <= limit - extra, K_OUT_OF_MEMORY,
                                 "Native read lease budget exhausted");
        CHECK_FAIL_RETURN_STATUS(newKeys <= MAX_KEYS && keys_ <= MAX_KEYS - newKeys,
                                 K_OUT_OF_MEMORY, "Too many exported bindings");
        const auto count = additions.size();
        sessions_[id].merge(additions);
        keys_ += count - additions.size();
        bytes_ += extra;
        return Status::OK();
    }

private:
    Status Advance(const std::string &id, const NativeReadRequestPb &request,
                   const std::shared_ptr<worker::ClientInfo> &client)
    {
        CHECK_FAIL_RETURN_STATUS(!client || client->AcceptsNativeReads(), K_NOT_READY, "Native client retired");
        CHECK_FAIL_RETURN_STATUS(fences_.count(id) || fences_.size() < MAX_KEYS, K_OUT_OF_MEMORY,
                                 "Native session fence budget exhausted");
        CHECK_FAIL_RETURN_STATUS(fences_[id].Advance(request.sequence(), request.operation()), K_INVALID,
                                 "Stale native grant control");
        return Status::OK();
    }

    void Detach(const std::string &id, const std::vector<std::string> *keys,
                std::unordered_map<std::string, Pinned> &retired)
    {
        auto entry = sessions_.find(id);
        if (entry == sessions_.end()) {
            return;
        }
        if (keys != nullptr) {
            for (const auto &key : *keys) {
                retired.insert(entry->second.extract(key));
            }
        } else {
            retired.swap(entry->second);
        }
        if (entry->second.empty()) {
            sessions_.erase(entry);
        }
        keys_ -= retired.size();
        for (const auto &item : retired) {
            bytes_ -= item.second.grant.size();
        }
    }

    std::unordered_map<std::string, GrantFence> fences_;
    std::mutex mutex_;
    std::unordered_map<std::string, std::unordered_map<std::string, Pinned>> sessions_;
    static constexpr size_t MAX_KEYS = 1U << 20;
    size_t keys_ = 0;
    uint64_t bytes_ = 0;
};

struct ProxyTable {
    std::mutex mutex;
    std::unordered_map<std::string, std::shared_ptr<Session>> sessions;
    std::unordered_set<std::string> closed;
};
}  // namespace native_read
}  // namespace object_cache
}  // namespace datasystem
#endif
