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

#include "datasystem/worker/object_cache/service/worker_oc_service_read_lease.h"

#include "datasystem/common/rdma/fast_transport_manager_wrapper.h"
#ifdef USE_URMA
#include "datasystem/common/rdma/urma_manager.h"
#endif
#include "datasystem/common/util/timer.h"
#include "datasystem/common/util/uuid_generator.h"
#include "datasystem/worker/object_cache/packed_intervals.h"
#include "datasystem/worker/object_cache/service/worker_oc_service_get_impl.h"
#include "datasystem/worker/object_cache/worker_worker_oc_api.h"

DS_DECLARE_uint64(hisparse_worker_read_lease_bytes);
DS_DECLARE_uint32(hisparse_worker_read_lease_entries);
DS_DECLARE_bool(hisparse_owner_hint_trace);

namespace datasystem {
namespace object_cache {
namespace packed {
static void AddLeaseRequest(BatchGetObjectRemoteReqPb &batch, const ReadGrant &grant)
{
    const auto &meta = grant.snapshot->meta();
    auto *item = batch.add_requests();
    item->set_object_key(meta.object_key());
    item->set_version(meta.version());
    item->set_data_size(meta.data_size());
    item->set_read_offset(meta.data_size());
    item->set_read_size(1);
    batch.add_read_interval_counts(0);
    batch.add_packed_lease_tokens(grant.token);
    batch.add_packed_lease_serials(grant.serial);
}
}  // namespace packed

Status WorkerOcServiceGetImpl::LeaseRpc(const std::string &address, BatchGetObjectRemoteReqPb &batch,
                                        BatchGetObjectRemoteRspPb &rsp, bool &refused)
{
    refused = true;
    std::shared_ptr<WorkerRemoteWorkerOCApi> stub;
    RETURN_IF_NOT_OK(CreateRemoteWorkerApi(address, localAddress_, stub));
    batch.set_packed_lease_peer(localAddress_.ToString());
    std::string instance;
    RETURN_IF_NOT_OK(GetLocalTransportInstanceId(instance));
    CHECK_FAIL_RETURN_STATUS(!instance.empty(), K_NOT_SUPPORTED, "Missing reader instance");
    batch.set_urma_instance_id(instance);
    for (int attempt = 0; attempt < 2; ++attempt) {
        rsp.Clear();
        std::unique_ptr<ClientUnaryWriterReader<BatchGetObjectRemoteReqPb, BatchGetObjectRemoteRspPb>> rpc;
        RETURN_IF_NOT_OK(stub->BatchGetObjectRemote(&rpc));
        refused = false;
        RETURN_IF_NOT_OK(stub->BatchGetObjectRemoteWrite(rpc, batch));
        auto rc = rpc->Read(rsp);
        if (rc.IsOk()) {
            std::vector<RpcMessage> payload;
            RETURN_IF_NOT_OK(rpc->ReceivePayload(payload));
            CHECK_FAIL_RETURN_STATUS(payload.empty() && rsp.read_interval_version() == packed::VERSION,
                                     K_NOT_SUPPORTED, "Missing Worker read lease protocol");
            if (rsp.responses_size() == 1 && rsp.responses(0).error().error_code()) {
                const auto &error = rsp.responses(0).error();
                rc = Status(static_cast<StatusCode>(error.error_code()), error.error_msg());
                refused = true;
            }
        }
        if (rc.GetCode() == K_URMA_NEED_CONNECT && !attempt) {
            auto reconnect = TryReconnectRemoteWorker(address, rc);
            if (reconnect.GetCode() != K_TRY_AGAIN) {
                return reconnect.IsError() ? reconnect : Status(K_URMA_NEED_CONNECT, "Missing Worker connection");
            }
            refused = true;
            continue;
        }
        RETURN_IF_NOT_OK(rc);
        const int expected = batch.packed_lease_mode() == packed::ACQUIRE_READ ? batch.requests_size() : 0;
        const int direct = batch.packed_lease_mode() == packed::DIRECT_PREPARE ? batch.requests_size() : 0;
        CHECK_FAIL_RETURN_STATUS(!rsp.responses_size() && !rsp.packed_owner_epoch().empty()
                                     && (batch.packed_owner_epoch().empty()
                                         || batch.packed_owner_epoch() == rsp.packed_owner_epoch())
                                     && rsp.packed_lease_mode() == batch.packed_lease_mode()
                                     && rsp.packed_lease_tokens_size() == expected + direct
                                     && rsp.direct_read_grants_size() == direct
                                     && rsp.packed_lease_sources_size() == expected,
                                 K_NOT_SUPPORTED, "Invalid Worker read lease acknowledgement");
        return Status::OK();
    }
    RETURN_STATUS(K_URMA_NEED_CONNECT, "Worker read lease reconnect failed");
}

Status WorkerOcServiceGetImpl::RetireDisconnectedClient(const std::string &client)
{
    if (!readConsumer_) {
        return Status::OK();
    }
    auto isolated = readConsumer_->directSessions.Disconnect(client, [&](const auto &session) {
        return readConsumer_->HasScope(client + '\0' + session);
    });
    LOG_IF(WARNING, isolated) << "Direct READ client disconnected, isolated sessions=" << isolated;
    std::vector<std::string> keys;
    CHECK_FAIL_RETURN_STATUS(readConsumer_->EnterClient(client, keys), K_TRY_AGAIN, "Worker read lease busy");
    Raii leave([&] { readConsumer_->Leave(client, keys); });
    Status firstError;
    for (size_t first = 0; first < keys.size(); first += packed::MAX_RANGES) {
        const auto last = std::min(keys.size(), first + packed::MAX_RANGES);
        std::vector<std::string> part(keys.begin() + first, keys.begin() + last);
        GetReqPb req;
        req.set_client_id(client);
        for (const auto &key : part) {
            req.add_object_keys(key);
            req.add_read_interval_counts(0);
        }
        auto rc = RetirePacked(req, part);
        if (rc.IsError() && firstError.IsOk()) {
            firstError = rc;
        }
    }
    return firstError;
}

Status WorkerOcServiceGetImpl::RetirePacked(const GetReqPb &req, const std::vector<std::string> &keys)
{
    CHECK_FAIL_RETURN_STATUS(!req.read_offset_list_size() && !req.read_size_list_size()
                                 && !keys.empty() && req.read_interval_counts_size() == req.object_keys_size(),
                             K_INVALID, "Invalid Worker read lease release");
    const auto scope = packed::ReadScope(req);
    const bool direct = req.packed_read_mode() == packed::DIRECT_RELEASE;
    using Records = std::vector<std::shared_ptr<packed::ReadGrant>>;
    Status firstError;
    std::map<std::pair<std::string, std::string>, Records> routes;
    std::unordered_set<std::string_view> names;
    for (int i = 0; i < req.object_keys_size(); ++i) {
        CHECK_FAIL_RETURN_STATUS(!req.read_interval_counts(i) && IndexedMemorySize(keys[i])
                                     && names.insert(keys[i]).second,
                                 K_INVALID, "Invalid Worker read lease key");
        auto record = readConsumer_->Find({ scope, keys[i] });
        if (record && record->state == packed::ReadState::QUARANTINED) {
            firstError = Status(K_RUNTIME_ERROR, "Worker READ completion unknown");
        } else if (record) {
            routes[{ record->address, record->epoch }].emplace_back(record);
        }
    }
    for (auto &[route, records] : routes) {
        CHECK_FAIL_RETURN_STATUS(packed::BeginRetire(records), K_RUNTIME_ERROR, "Worker READ completion unknown");
        BatchGetObjectRemoteReqPb batch;
        batch.set_packed_lease_mode(direct ? packed::DIRECT_RELEASE : packed::RELEASE_READ);
        if (direct) {
            batch.set_direct_read_session(req.direct_read_session());
            batch.set_direct_read_rails(req.direct_read_rails());
        }
        batch.set_packed_owner_epoch(route.second);
        for (const auto &record : records) {
            packed::AddLeaseRequest(batch, *record);
        }
        BatchGetObjectRemoteRspPb rsp;
        bool refused;
        auto rc = LeaseRpc(route.first, batch, rsp, refused);
        if (rc.IsError()) {
            if (firstError.IsOk()) {
                firstError = rc;
            }
            continue;
        }
        for (const auto &record : records) {
            readConsumer_->Erase({ scope, record->snapshot->meta().object_key() }, record);
        }
    }
    return firstError;
}

Status WorkerOcServiceGetImpl::FetchLeased(const GetReqPb &req, const std::string &address,
                                          const BatchGetObjectRemoteReqPb &batch,
                                          const std::vector<packed::Snapshot> &metadata,
                                          std::vector<RpcMessage> &out, bool &rejected)
{
#ifndef USE_URMA
    (void)req;
    (void)address;
    (void)batch;
    (void)metadata;
    (void)out;
    (void)rejected;
    RETURN_STATUS(K_NOT_SUPPORTED, "Worker READ requires URMA");
#else
    using namespace packed;
    const bool direct = req.packed_read_mode() == DIRECT_PREPARE;
    const auto client = ReadScope(req);
    CHECK_FAIL_RETURN_STATUS(direct || !Fence<ReadConsumer>::Closed(), K_RUNTIME_ERROR, "Worker READ quarantined");
    bool useFastTransport = true;
    RETURN_IF_NOT_OK(CheckRemoteReadAdmission(address, ReadTransportFallback::FORBIDDEN, useFastTransport));
    CHECK_FAIL_RETURN_STATUS(useFastTransport, K_NOT_SUPPORTED, "Remote Worker READ denied");
    std::vector<std::shared_ptr<ReadGrant>> grants;
    std::vector<std::shared_ptr<ReadGrant>> fresh;
    grants.reserve(batch.requests_size());
    fresh.reserve(batch.requests_size());
    bool discard = true;
    Raii rollback([&] {
        if (discard) {
            for (const auto &entry : fresh) {
                readConsumer_->Erase({ client, entry->snapshot->meta().object_key() }, entry);
            }
        }
    });
    BatchGetObjectRemoteReqPb acquire;
    acquire.set_packed_lease_mode(direct ? DIRECT_PREPARE : ACQUIRE_READ);
    if (direct) {
        acquire.set_direct_read_session(req.direct_read_session());
        acquire.set_direct_read_rails(req.direct_read_rails());
    }
    uint64_t total = 0;
    Timer cost;
    for (int i = 0; i < batch.requests_size(); ++i) {
        const auto &item = batch.requests(i);
        ReadConsumer::Key id{ client, item.object_key() };
        auto record = readConsumer_->Find(id);
        if (!record) {
            record = std::make_shared<ReadGrant>();
            record->charge = item.data_size();
            record->snapshot = metadata[i];
            record->address = address;
            static std::atomic<uint64_t> nextSerial{ 1 };
            record->serial = nextSerial.fetch_add(1, std::memory_order_relaxed);
            record->token = GetStringUuid();
            CHECK_FAIL_RETURN_STATUS(!record->token.empty(), K_RUNTIME_ERROR, "Cannot allocate read token");
            fresh.emplace_back(record);
            CHECK_FAIL_RETURN_STATUS(readConsumer_->Insert(id, record, FLAGS_hisparse_worker_read_lease_bytes,
                                                           FLAGS_hisparse_worker_read_lease_entries),
                                     K_OUT_OF_MEMORY, "Worker read lease budget exhausted");
            AddLeaseRequest(acquire, *record);
        } else {
            CHECK_FAIL_RETURN_STATUS(record->state == ReadState::READY && record->address == address
                                         && record->snapshot->meta().version() == item.version(),
                                     K_TRY_AGAIN, "Release the previous Worker read lease first");
        }
        grants.emplace_back(record);
        total += item.read_size();
    }
    if (!fresh.empty()) {
        BatchGetObjectRemoteRspPb rsp;
        bool refused;
        discard = false;
        auto rc = LeaseRpc(address, acquire, rsp, refused);
        // A partial direct registration may need a later revoke even when setup failed.
        discard = refused && !direct;
        rejected = discard && rc.GetCode() == K_WORKER_PULL_OBJECT_NOT_FOUND;
        RETURN_IF_NOT_OK(rc);
        for (int i = 0; i < acquire.requests_size(); ++i) {
            if (direct) {
                const auto &wire = rsp.direct_read_grants(i);
                const auto &item = acquire.requests(i);
                CHECK_FAIL_RETURN_STATUS(wire.owner() == address && wire.epoch() == rsp.packed_owner_epoch()
                                             && wire.key() == item.object_key() && wire.has_object_index()
                                             && wire.object_index() == static_cast<uint32_t>(i)
                                             && wire.version() == item.version() && wire.size() == item.data_size()
                                             && wire.token().size() == 36
                                             && wire.rails_size() == static_cast<int>(req.direct_read_rails())
                                             && rsp.packed_lease_tokens(i) == fresh[i]->token,
                                         K_INVALID, "Invalid direct READ grant identity");
                for (int j = 0; j < wire.rails_size(); ++j) {
                    const auto &rail = wire.rails(j);
                    CHECK_FAIL_RETURN_STATUS(rail.index() == static_cast<uint32_t>(j) && rail.jetty_id()
                                                 && rail.jetty_token() && rail.segment().size() == 48,
                                             K_INVALID, "Invalid direct READ endpoint");
                }
                fresh[i]->epoch = rsp.packed_owner_epoch();
                fresh[i]->direct = std::make_unique<DirectReadGrantPb>(wire);
                continue;
            }
            const auto &loc = rsp.packed_lease_sources(i);
            const auto &peer = loc.request_address();
            CHECK_FAIL_RETURN_STATUS(HostPort(peer.host(), peer.port()).ToString() == address
                                         && loc.client_id().empty() && loc.seg_va() && loc.seg_data_offset() <= UINT64_MAX
                                             - loc.seg_va() && fresh[i]->charge <= UINT64_MAX - loc.seg_va()
                                             - loc.seg_data_offset() && rsp.packed_lease_tokens(i) == fresh[i]->token,
                                     K_INVALID, "Invalid Worker read lease location");
            fresh[i]->epoch = rsp.packed_owner_epoch();
            fresh[i]->location = loc;
        }
        for (const auto &entry : fresh) {
            entry->state = ReadState::READY;
        }
    }
    const auto grantUs = cost.ElapsedMicroSecond();
    auto &manager = UrmaManager::Instance();
    for (const auto &entry : grants) {
        CHECK_FAIL_RETURN_STATUS(entry->epoch == grants.front()->epoch, K_URMA_NEED_CONNECT,
                                 "Mixed Worker read lease generations");
    }
    RETURN_IF_NOT_OK(manager.CheckUrmaConnectionStable(address, grants.front()->epoch));
    if (direct) {
        CHECK_FAIL_RETURN_STATUS(!batch.interval_sizes_size() && !total, K_INVALID, "Direct READ is prepare-only");
        if (FLAGS_hisparse_owner_hint_trace) {
            LOG(INFO) << "HiSparse direct_prepare keys=" << grants.size() << " acquired=" << fresh.size()
                      << " rails=" << req.direct_read_rails() << " grant_us=" << grantUs;
        }
        return Status::OK();
    }
    if (batch.interval_sizes_size() == 0) {
        CHECK_FAIL_RETURN_STATUS(!total, K_INVALID, "Empty Worker READ spans");
        if (FLAGS_hisparse_owner_hint_trace) {
            LOG(INFO) << "HiSparse worker_prepare keys=" << grants.size() << " acquired=" << fresh.size()
                      << " grant_us=" << grantUs;
        }
        return Status::OK();
    }
    auto destination = std::make_shared<ShmUnit>();
    RETURN_IF_NOT_OK(AllocateMemoryForObject(batch.requests(0).object_key(), total, 0, false, evictionManager_,
                                             *destination));
    uint64_t target = reinterpret_cast<uint64_t>(destination->GetPointer());
    uint64_t base = 0;
    uint64_t length = 0;
    GetSegmentInfoFromShmUnit(destination, target, base, length);
    CHECK_FAIL_RETURN_STATUS(target >= base && target - base <= length && total <= length - (target - base),
                             K_INVALID, "Worker read target exceeds registered range");
    const auto allocUs = cost.ElapsedMicroSecond() - grantUs;
    bool pending = false;
    bool uncertain = false;
    Raii quarantine([&] {
        if (pending || uncertain) {
            for (const auto &entry : grants) {
                entry->pendingTarget = destination;
                entry->state = ReadState::QUARANTINED;
            }
            Fence<ReadConsumer>::Hold(readConsumer_);
        }
    });
    int object = -1;
    int end = 0;
    UrmaRemoteAddrPb source;
    Status error;
    uint64_t events = 0;
    auto submit = [&](int i, std::vector<uint64_t> &keys) {
        if (i == end) {
            ++object;
            end += batch.read_interval_counts(object);
            source = grants[object]->location;
        }
        const auto &entry = grants[object];
        source.set_seg_data_offset(entry->location.seg_data_offset() + batch.interval_offsets(i));
        uint64_t bytes = batch.interval_sizes(i);
        bool attempted = false;
        error = manager.ReadFromWorkerEpoch(source, base, length, target, bytes, 0, keys, entry->epoch, &attempted);
        pending |= !keys.empty();
        uncertain |= attempted && (error.IsError() || keys.empty());
        target += bytes;
        events += keys.size();
        return error.IsOk();
    };
    auto drain = [&](std::vector<uint64_t> &keys) {
        auto rc = manager.WaitGatherEvents(keys);
        if (rc.IsError()) {
            error = rc;
        } else {
            pending = false;
        }
        return rc.IsOk();
    };
    constexpr size_t depth = 16;
    if (!ReadWaves(batch.interval_sizes_size(), depth, submit, drain)) {
        RETURN_IF_NOT_OK(error);
        RETURN_STATUS(K_RUNTIME_ERROR, "Worker READ returned no completion");
    }
    pending = false;
    uint64_t cursor = 0;
    out.reserve(grants.size());
    for (const auto &item : batch.requests()) {
        ShmGuard guard(destination, total, 0);
        RETURN_IF_NOT_OK(guard.TransferTo(out, cursor, item.read_size()));
        cursor += item.read_size();
    }
    CHECK_FAIL_RETURN_STATUS(out.size() == grants.size(), K_RUNTIME_ERROR, "Worker READ payload count mismatch");
    if (FLAGS_hisparse_owner_hint_trace) {
        LOG(INFO) << "HiSparse worker_read keys=" << grants.size() << " acquired=" << fresh.size()
                  << " intervals=" << batch.interval_sizes_size() << " bytes=" << total << " events=" << events
                  << " grant_us=" << grantUs << " alloc_us=" << allocUs << " elapsed_us=" << cost.ElapsedMicroSecond();
    }
    return Status::OK();
#endif
}

}  // namespace object_cache
}  // namespace datasystem
