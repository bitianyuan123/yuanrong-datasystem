/**
 * Copyright (c) Huawei Technologies Co., Ltd. 2022. All rights reserved.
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

/**
 * Description: Defines the worker worker service processing main class.
 */
#include "datasystem/worker/object_cache/obj_cache_shm_unit.h"
#include "datasystem/worker/object_cache/packed_intervals.h"
#include "datasystem/worker/object_cache/packed_read_lease.h"
#include "datasystem/common/rdma/packed_read_export.h"
#include "datasystem/common/util/uuid_generator.h"
#include "datasystem/worker/object_cache/packed_multirail.h"
#include <atomic>
#include "datasystem/common/flags/flags.h"
#include "datasystem/worker/object_cache/worker_worker_oc_service_impl.h"
#include "datasystem/worker/object_cache/interval_owner_hints.h"

#include <cstdint>
#include <thread>
#include <type_traits>
#include <utility>

#include "datasystem/common/util/request_context.h"
#include "datasystem/common/util/thread_local.h"
#include "datasystem/utils/status.h"
#include "tbb/blocked_range.h"
#include "tbb/parallel_for.h"

#include "datasystem/common/inject/inject_point.h"
#include "datasystem/common/log/latency_phase.h"
#include "datasystem/common/log/log.h"
#include "datasystem/common/log/trace.h"
#include "datasystem/common/util/request_context.h"
#include "datasystem/common/metrics/kv_metrics.h"
#include "datasystem/common/object_cache/shm_guard.h"
#include "datasystem/common/os_transport_pipeline/os_transport_pipeline_worker_api.h"
#include "datasystem/common/rdma/fast_transport_manager_wrapper.h"
#include "datasystem/common/rdma/packed_rails.h"
#ifdef USE_URMA
#include "datasystem/common/rdma/urma_manager.h"
#endif
#ifdef USE_NPU
#include "datasystem/common/rdma/npu/remote_h2d_manager.h"
#endif
#include "datasystem/common/util/deadlock_util.h"
#include "datasystem/common/util/format.h"
#include "datasystem/common/util/raii.h"
#include "datasystem/common/util/status_helper.h"
#include "datasystem/common/util/strings_util.h"
#include "datasystem/common/util/timer.h"
#include "datasystem/protos/utils.pb.h"
#include "datasystem/worker/object_cache/object_kv.h"
#include "datasystem/worker/object_cache/worker_oc_spill.h"
#include "datasystem/common/perf/perf_manager.h"
#include "datasystem/worker/object_cache/worker_oc_service_impl.h"

DS_DECLARE_bool(hisparse_owner_hint_trace);
DS_DECLARE_bool(hisparse_direct_read_partition);
DS_DEFINE_uint64(hisparse_direct_read_preregister_bytes, 0, "Extra byte budget for unclaimed read-only registrations.");
DS_DEFINE_uint32(hisparse_direct_read_preregister_rails, 0, "Pre-register the first N physical rails (0: all).");
DS_DEFINE_bool(hisparse_direct_read_exports, false, "Allow scoped, read-only URMA exports to DS clients.");
DS_DECLARE_uint64(hisparse_worker_read_lease_bytes);
DS_DECLARE_uint32(hisparse_worker_read_lease_entries);
DS_DEFINE_uint32(hisparse_packed_stripe_bytes, 8192, "Minimum packed bytes to stripe on independent UDMA devices.");
DS_DEFINE_uint32(hisparse_packed_sge, 13, "Maximum local SGE per packed URMA WRITE (1..13).");
DS_DEFINE_uint32(hisparse_packed_chain, 20, "Maximum WRITE requests per packed URMA post (1..32, up to 256 SGE).");
DS_DEFINE_uint32(hisparse_packed_merge, 0, "Packed URMA ranges: 0 legacy, 1 no folding, 2 fold adjacent per object.");
DS_DECLARE_string(worker_address);
DS_DECLARE_int32(oc_worker_worker_direct_port);
DS_DECLARE_int32(oc_worker_worker_parallel_nums);
DS_DECLARE_int32(oc_worker_worker_parallel_min);
DS_DECLARE_uint64(oc_worker_aggregate_single_max);
DS_DECLARE_uint64(oc_worker_aggregate_merge_size);

namespace datasystem {
namespace {
constexpr uint32_t K_URMA_WARNING_LOG_EVERY_N = 100;
constexpr char URMA_WARMUP_KEY_PREFIX[] = "_urma_";
constexpr uint64_t URMA_WARMUP_OBJECT_SIZE = 1;

constexpr double US_PER_MS = 1000.0;

bool IsUrmaWarmupRequest(const GetObjectRemoteReqPb &req)
{
    return req.has_urma_info() && req.object_key().rfind(URMA_WARMUP_KEY_PREFIX, 0) == 0 && !req.try_lock()
           && req.version() == 0 && req.read_offset() == 0 && req.read_size() == URMA_WARMUP_OBJECT_SIZE
           && req.data_size() == URMA_WARMUP_OBJECT_SIZE && req.comm_id().empty();
}
}  // namespace

inline std::ostream &operator<<(std::ostream &os, const GetObjectRemoteReqPb &req)
{
    os << "(";
    os << req.object_key() << ",";
    os << req.request_id() << ",";
    os << req.read_offset() << ",";
    os << req.read_size();
    os << ")";
    return os;
}
namespace object_cache {
namespace {
void MovePayload(std::vector<RpcMessage> &src, std::vector<RpcMessage> &dst)
{
    dst.insert(dst.end(), std::make_move_iterator(src.begin()), std::make_move_iterator(src.end()));
}

void SetBatchGetError(BatchGetObjectRemoteRspPb &rsp, uint64_t first, uint64_t count, const Status &status)
{
    for (uint64_t i = 0; i < count; ++i) {
        auto *error = rsp.mutable_responses()->at(first + i).mutable_error();
        error->set_error_code(status.GetCode());
        error->set_error_msg(status.GetMsg());
    }
}

std::string GetRemoteAddressForLog(const GetObjectRemoteReqPb &req)
{
    if (req.has_urma_info()) {
        return FormatString("%s:%d", req.urma_info().request_address().host(),
                            req.urma_info().request_address().port());
    }
    if (req.has_ucp_info()) {
        return FormatString("%s:%d", req.ucp_info().remote_ip_addr().host(), req.ucp_info().remote_ip_addr().port());
    }
    return "";
}

Status GetRemoteAddressFromBatchGetReq(const BatchGetObjectRemoteReqPb &req, HostPort &requestAddress)
{
    CHECK_FAIL_RETURN_STATUS(req.requests_size() > 0, K_INVALID, "BatchGetObjectRemote request is empty");
    const auto &firstReq = req.requests(0);
    std::string host;
    int port = -1;
    if (firstReq.has_urma_info()) {
        host = firstReq.urma_info().request_address().host();
        port = firstReq.urma_info().request_address().port();
    } else if (firstReq.has_ucp_info()) {
        host = firstReq.ucp_info().remote_ip_addr().host();
        port = firstReq.ucp_info().remote_ip_addr().port();
    } else {
        RETURN_STATUS(K_INVALID, "BatchGetObjectRemote request has no remote address");
    }
    requestAddress = HostPort(host, port);
    return Status::OK();
}
}  // namespace

namespace packed {
struct PhysicalPin {
    std::string key;
    std::string readerEpoch;
    uint64_t serial = 0;
    Source source;
    uint64_t charge = 0;
    std::string directSession;
    std::string publicId;
    uint32_t rails = 0;
    bool partition = false;
    bool prepared = false;
    std::unique_ptr<ReadExportRegion> image;

    bool Revoke()
    {
        return !image || image->Revoke();
    }
};

struct OwnerTransactions {
    std::mutex transaction;
    std::map<std::string, std::pair<std::string, RetiredSerials>> retired;
};

struct ReadOwner {
    OwnerTransactions worker;
    OwnerTransactions direct;
    ReadLedger<PhysicalPin> pins;
    std::array<std::shared_ptr<ReadExportEndpoint>, ReadExportRegion::MAX_RAILS> endpoints;
};

#ifdef USE_URMA
static void PrepareReadPartition(ShmUnit &unit, uint64_t bytes, uint64_t meta)
{
    if (!unit.IsReadPartition(bytes, meta) || !IsUrmaEnabled() || !IsRegisterWholeArenaEnabled()) {
        return;
    }
    auto &manager = UrmaManager::Instance();
    const auto rails = FLAGS_hisparse_direct_read_preregister_rails ? FLAGS_hisparse_direct_read_preregister_rails
                                                                 : manager.PackedRailCount();
    const auto cost = ReadExportRegion::Cost(bytes, rails);
    if (!cost || rails > manager.PackedRailCount() || cost > FLAGS_hisparse_worker_read_lease_bytes) {
        return;
    }
    static const auto budget = std::make_shared<ReadReservationBudget>();
    auto credit = budget->Reserve(cost, FLAGS_hisparse_direct_read_preregister_bytes,
                                  FLAGS_hisparse_worker_read_lease_entries);
    if (!credit) {
        return;
    }
    auto start = FLAGS_hisparse_owner_hint_trace ? std::make_unique<Timer>() : nullptr;
    auto reservation = std::make_shared<ReadReservation>([] {
        LOG(ERROR) << "Unconfirmed READ preregistration revoke, retaining allocation and credit";
    });
    const auto *data = static_cast<const uint8_t *>(unit.GetPointer()) + meta;
    const bool ready = reservation->Prepare(data, bytes, rails, unit.ReadPartitionOwner(), std::move(credit),
        [&manager](uint32_t i) { return manager.PackedRail(i).CreateReadExportEndpoint(); });
    if (ready) {
        unit.SetReadReservation(std::move(reservation));
    }
    if (start) {
        LOG(INFO) << "HiSparse direct_preregister ready=" << ready << " rails=" << rails << " logical=" << bytes
                  << " charged=" << cost << " total_us=" << start->ElapsedMicroSecond();
    }
}

struct ExportStats {
    std::unique_ptr<Timer> timer;
    double lockUs = 0;
    double copyUs = 0;
    double registerUs = 0;
    double revokeUs = 0;
    uint64_t logical = 0;
    uint64_t prepared = 0;
    uint64_t registered = 0;
    uint64_t revoked = 0;
    uint64_t copied = 0;
    uint64_t charged = 0;

    double Now() const
    {
        return timer ? timer->ElapsedMicroSecond() : 0;
    }
};

static Status ExportSource(PhysicalPin &pin, uint64_t bytes, ReadOwner &owner, ExportStats &stats)
{
    const auto &unit = pin.source.unit;
    const auto *data = static_cast<const uint8_t *>(unit->GetPointer()) + pin.source.meta;
    pin.publicId = GetStringUuid();
    CHECK_FAIL_RETURN_STATUS(!pin.publicId.empty(), K_RUNTIME_ERROR, "Cannot generate grant identity");
    stats.logical += bytes;
    stats.charged += pin.charge;
    pin.partition = FLAGS_hisparse_direct_read_partition;
    if (pin.partition) {
        CHECK_FAIL_RETURN_STATUS(unit->MatchesReadPartition(pin.key, bytes, pin.source.meta), K_NOT_SUPPORTED,
                                 "Direct READ requires a matching isolated allocation");
        auto backing = unit->ReadPartitionOwner();
        auto reservation = unit->GetReadReservation();
        if (reservation) {
            pin.image = reservation->Take(data, bytes, pin.rails, backing, pin.source.guard);
            if (pin.image) {
                pin.source.guard.reset();
                pin.source.unit.reset();
                pin.prepared = true;
                ++stats.prepared;
                return Status::OK();
            }
        }
        pin.image = std::make_unique<ReadExportRegion>();
        CHECK_FAIL_RETURN_STATUS(pin.image->Borrow(data, bytes, pin.rails, std::move(backing), pin.source.guard),
                                 K_INVALID, "Invalid direct READ partition");
    } else {
        const auto start = stats.Now();
        pin.image = std::make_unique<ReadExportRegion>();
        CHECK_FAIL_RETURN_STATUS(pin.image->Copy(data, bytes, pin.rails), K_OUT_OF_MEMORY, "READ snapshot failed");
        stats.copyUs += stats.Now() - start;
        stats.copied += bytes;
    }
    pin.source.guard.reset();
    pin.source.unit.reset();
    auto &manager = UrmaManager::Instance();
    const auto registering = stats.Now();
    for (uint32_t i = 0; i < pin.rails; ++i) {
        auto &endpoint = owner.endpoints[i];
        if (!endpoint) {
            endpoint = manager.PackedRail(i).CreateReadExportEndpoint();
        }
        CHECK_FAIL_RETURN_STATUS(endpoint, K_NOT_SUPPORTED, "Dedicated URMA READ endpoint unavailable");
        CHECK_FAIL_RETURN_STATUS(pin.image->Register(endpoint), K_URMA_ERROR, "READ registration rejected");
        ++stats.registered;
    }
    stats.registerUs += stats.Now() - registering;
    return Status::OK();
}

static Status DescribeSource(const PhysicalPin &pin, DirectReadGrantPb &grant)
{
    CHECK_FAIL_RETURN_STATUS(pin.image, K_INVALID, "Missing direct READ region");
    grant.set_read_partition(pin.partition);
    grant.set_preregistered(pin.prepared);
    grant.set_token(pin.publicId);
    grant.set_key(pin.key);
    grant.set_version(pin.source.version);
    for (uint32_t j = 0; j < pin.rails; ++j) {
        const auto *wire = pin.image->Wire(j);
        CHECK_FAIL_RETURN_STATUS(wire, K_TRY_AGAIN, "Direct READ region requires revocation");
        auto *rail = grant.add_rails();
        rail->set_index(j);
        rail->set_jetty_id(wire->jettyId);
        rail->set_jetty_token(wire->jettyToken);
        rail->set_segment(wire->segment);
    }
    return Status::OK();
}
#endif
}  // namespace packed

Status WorkerWorkerOCServiceImpl::ManagePackedLeases(const BatchGetObjectRemoteReqPb &req,
                                                     BatchGetObjectRemoteRspPb &rsp)
{
#ifndef USE_URMA
    (void)req;
    (void)rsp;
    RETURN_STATUS(K_NOT_SUPPORTED, "Worker READ requires URMA");
#else
    using namespace packed;
    const bool direct = req.packed_lease_mode() == DIRECT_PREPARE || req.packed_lease_mode() == DIRECT_RELEASE;
    const bool acquire = req.packed_lease_mode() == ACQUIRE_READ || req.packed_lease_mode() == DIRECT_PREPARE;
    const auto &peer = req.packed_lease_peer();
    const int count = req.requests_size();
    CHECK_FAIL_RETURN_STATUS(akSkManager_ && akSkManager_->SystemAuthEnabled() && IsUrmaEnabled() && IsRegisterWholeArenaEnabled()
                                 && readOwner_ && FLAGS_hisparse_worker_read_lease_bytes,
                             K_NOT_SUPPORTED, "Worker READ requires authenticated Workers and registered arenas");
    CHECK_FAIL_RETURN_STATUS(!direct || !acquire || (FLAGS_hisparse_direct_read_exports
                                 && req.direct_read_rails() <= UrmaManager::Instance().PackedRailCount()),
                             K_NOT_SUPPORTED, "Direct READ export is disabled or rails unavailable");
    CHECK_FAIL_RETURN_STATUS(direct ? (count <= MAX_DIRECT_KEYS
                                 && ValidDirectSession(req.direct_read_session(), req.direct_read_rails()))
                                 : (req.direct_read_session().empty() && !req.direct_read_rails()),
                             K_INVALID, "Invalid direct READ session");
    CHECK_FAIL_RETURN_STATUS((direct || acquire || req.packed_lease_mode() == RELEASE_READ)
                                 && count > 0 && count <= MAX_RANGES && count == req.read_interval_counts_size()
                                 && count == req.packed_lease_tokens_size() && count == req.packed_lease_serials_size()
                                 && !req.interval_offsets_size()
                                 && !req.interval_sizes_size() && !req.packed_rail_count() && req.comm_id().empty()
                                 && !req.urma_instance_id().empty() && !peer.empty() && peer != localAddress_.ToString(),
                             K_INVALID, "Invalid Worker read lease operation");
    CHECK_FAIL_RETURN_STATUS(clusterManager_ && !clusterManager_->GetWorkerIdByWorkerAddr(peer).empty(),
                             K_INVALID, "Reader is not a cluster member");

    std::string instance;
    RETURN_IF_NOT_OK(GetLocalTransportInstanceId(instance));
    CHECK_FAIL_RETURN_STATUS(!instance.empty() && (req.packed_owner_epoch().empty()
                                 || req.packed_owner_epoch() == instance), K_INVALID, "Owner epoch changed");

    ExportStats stats;
    if (direct && FLAGS_hisparse_owner_hint_trace) {
        stats.timer = std::make_unique<Timer>();
    }
    auto &control = direct ? readOwner_->direct : readOwner_->worker;
    std::unique_lock<std::mutex> transaction(control.transaction);
    stats.lockUs = stats.Now();
    RETURN_IF_NOT_OK(UrmaManager::Instance().CheckUrmaConnectionStable(peer, req.urma_instance_id()));
    auto &sessions = control.retired;
    CHECK_FAIL_RETURN_STATUS(sessions.count(peer) || sessions.size() < FLAGS_hisparse_worker_read_lease_entries,
                             K_OUT_OF_MEMORY, "Worker READ peer budget exhausted");
    auto &session = sessions[peer];
    if (session.first != req.urma_instance_id()) {
        session = { req.urma_instance_id(), RetiredSerials{} };
    }
    auto &pins = readOwner_->pins;
    using Item = std::pair<ReadLedger<PhysicalPin>::Key, std::shared_ptr<PhysicalPin>>;
    std::vector<Item> changes;
    changes.reserve(count);
    bool accepted = false;
    Raii cancel([&] {
        if (acquire && !accepted) {
            for (const auto &change : changes) {
                if (change.second->Revoke()) {
                    pins.Erase(change.first, change.second);
                } else {
                    LOG(ERROR) << "Failed to revoke a partial direct READ registration, retained for retry";
                }
            }
        }
    });
    std::unordered_set<std::string_view> names;
    std::unordered_set<std::string_view> tokens;
    for (int i = 0; i < count; ++i) {
        const auto &item = req.requests(i);
        const auto &token = req.packed_lease_tokens(i);
        const auto serial = req.packed_lease_serials(i);
        CHECK_FAIL_RETURN_STATUS(serial, K_INVALID, "Missing read lease serial");
        CHECK_FAIL_RETURN_STATUS(!req.read_interval_counts(i) && item.version() && item.read_size() == 1
                                     && item.read_offset() == item.data_size() && item.comm_id().empty()
                                     && !item.has_ucp_info() && !item.has_urma_info()
                                     && IsIndexedMemoryObject(item.object_key(), item.data_size())
                                     && names.insert(item.object_key()).second && !token.empty() && token.size() <= 64
                                     && tokens.insert(token).second,
                                 K_INVALID, "Invalid Worker read lease descriptor");
        ReadLedger<PhysicalPin>::Key id{ peer, token };
        auto pin = pins.Find(id);
        CHECK_FAIL_RETURN_STATUS(!pin || (pin->directSession == req.direct_read_session()
                                             && pin->rails == req.direct_read_rails() && pin->key == item.object_key()
                                             && pin->source.version == item.version()
                                             && pin->serial == serial && pin->readerEpoch == req.urma_instance_id()),
                                 K_INVALID, "Wrong read lease identity");
        if (!acquire) {
            if (pin) {
                changes.emplace_back(id, pin);
            }
            continue;
        }
        if (!pin) {
            CHECK_FAIL_RETURN_STATUS(!session.second.Contains(serial), K_TRY_AGAIN, "Retired Worker read serial");
            pin = std::make_shared<PhysicalPin>();
            pin->serial = serial;
            pin->key = item.object_key();
            pin->readerEpoch = req.urma_instance_id();
            pin->directSession = req.direct_read_session();
            pin->rails = req.direct_read_rails();
            const Group group{ 0, 0, 0, item.data_size() };
            auto object = ocClientWorkerSvc_->objectTable_->FindIfPresent(pin->key);
            RETURN_IF_NOT_OK(Pin(object, group, item.version(), WorkerOcServiceCrudCommonApi::ShmEnable(),
                                 pin->source, false));
            const auto &allocation = pin->source.unit->GetBackingAllocation();
            pin->charge = direct ? ReadExportRegion::Cost(item.data_size(), pin->rails) : allocation.size;
            changes.emplace_back(id, pin);
            CHECK_FAIL_RETURN_STATUS(pins.Insert(id, pin, FLAGS_hisparse_worker_read_lease_bytes,
                                                  FLAGS_hisparse_worker_read_lease_entries,
                                                  direct ? nullptr : &allocation),
                                     K_OUT_OF_MEMORY, "Physical read lease budget exhausted");
            if (direct) {
                RETURN_IF_NOT_OK(ExportSource(*pin, item.data_size(), *readOwner_, stats));
            }
        }
        if (direct) {
            auto *grant = rsp.add_direct_read_grants();
            grant->set_owner(localAddress_.ToString());
            grant->set_epoch(instance);
            grant->set_object_index(i);
            grant->set_size(item.data_size());
            RETURN_IF_NOT_OK(DescribeSource(*pin, *grant));
            rsp.add_packed_lease_tokens(token);
            continue;
        }
        auto &unit = pin->source.unit;
        GetObjectRemoteReqPb location;
        RETURN_IF_NOT_OK(FillRequestUrmaInfo(localAddress_, unit->GetPointer(), unit->GetOffset(), pin->source.meta,
                                            location, unit->GetNumaId()));
        *rsp.add_packed_lease_sources() = location.urma_info();
        rsp.add_packed_lease_tokens(token);
    }
    if (!acquire) {
        for (auto serial : req.packed_lease_serials()) {
            session.second.Mark(serial);
        }
        const auto revoking = stats.Now();
        bool complete = true;
        for (const auto &change : changes) {
            if (change.second->Revoke()) {
                pins.Erase(change.first, change.second);
                ++stats.revoked;
            } else {
                complete = false;
            }
        }
        stats.revokeUs = stats.Now() - revoking;
        CHECK_FAIL_RETURN_STATUS(complete, K_TRY_AGAIN, "Unconfirmed direct READ revocation, retry release");
    }
    rsp.set_read_interval_version(packed::VERSION);
    rsp.set_packed_lease_mode(req.packed_lease_mode());
    rsp.set_packed_owner_epoch(instance);
    accepted = true;
    transaction.unlock();
    if (stats.timer) {
        LOG(INFO) << "HiSparse direct_export mode=" << req.packed_lease_mode() << " keys=" << count
                  << " changed=" << changes.size() << " rails=" << req.direct_read_rails()
                  << " source=" << (FLAGS_hisparse_direct_read_partition ? "partition" : "snapshot")
                  << " logical=" << stats.logical << " prepared=" << stats.prepared
                  << " registered=" << stats.registered << " revoked=" << stats.revoked
                  << " copied=" << stats.copied << " charged=" << stats.charged
                  << " lock_us=" << stats.lockUs << " copy_us=" << stats.copyUs << " register_us=" << stats.registerUs
                  << " revoke_us=" << stats.revokeUs << " total_us=" << stats.Now();
    }
    VLOG(1) << "HiSparse Worker READ operation=" << req.packed_lease_mode() << " keys=" << count
            << " changed=" << changes.size();
    return Status::OK();
#endif
}

WorkerWorkerOCServiceImpl::WorkerWorkerOCServiceImpl(
    std::shared_ptr<datasystem::object_cache::WorkerOCServiceImpl> clientSvc, std::shared_ptr<AkSkManager> akSkManager,
    EtcdStore *etcdStore, topology::ICoordinationBackend *coordinationBackend, ClusterManager *clusterManager)
    : WorkerWorkerOCService(clientSvc == nullptr ? HostPort() : clientSvc->GetLocalAddr()),
      ocClientWorkerSvc_(std::move(clientSvc)),
      akSkManager_(std::move(akSkManager)),
      etcdStore_(etcdStore),
      coordinationBackend_(coordinationBackend),
      clusterManager_(clusterManager)
{
}

WorkerWorkerOCServiceImpl::~WorkerWorkerOCServiceImpl()
{
    if (readOwner_ && FLAGS_hisparse_direct_read_preregister_bytes) {
        SetReadPartitionInitializer(nullptr);
    }
    communicatorThreadPool_.reset();
    LOG(INFO) << "WorkerWorkerOCServiceImpl exit";
}

Status WorkerWorkerOCServiceImpl::Init()
{
    if (FLAGS_hisparse_worker_read_lease_bytes) {
        readOwner_ = std::make_shared<packed::ReadOwner>();
#ifdef USE_URMA
        if (FLAGS_hisparse_direct_read_exports && FLAGS_hisparse_direct_read_partition
            && FLAGS_hisparse_direct_read_preregister_bytes) {
            SetReadPartitionInitializer(packed::PrepareReadPartition);
        }
#endif
    }
    CHECK_FAIL_RETURN_STATUS(ocClientWorkerSvc_ != nullptr, StatusCode::K_NOT_READY,
                             "ClientWorkerService must be initialized before WorkerWorkerService construction");
    RETURN_IF_EXCEPTION_OCCURS(communicatorThreadPool_ = std::make_shared<ThreadPool>(0, 4, "CommInit"));
    return WorkerWorkerOCService::Init();
}

Status WorkerWorkerOCServiceImpl::GetObjectRemote(
    std::shared_ptr<::datasystem::ServerUnaryWriterReader<GetObjectRemoteRspPb, GetObjectRemoteReqPb>> serverApi)
{
    ScopedRequestContext ctx;
    Timer timer;
    METRIC_TIMER(metrics::KvMetricId::WORKER_RPC_REMOTE_GET_INBOUND_LATENCY);
    PerfPoint point(PerfKey::WORKER_SERVER_GET_REMOTE);
    GetObjectRemoteReqPb req;
    GetObjectRemoteRspPb rsp;
    std::vector<RpcMessage> payload;
    auto config = GetServerLatencyTraceConfig();
    const bool traceEnabled = ShouldCollectLatencyTrace(config);
    PerfPoint pointImpl(PerfKey::WORKER_SERVER_GET_REMOTE_READ);
    RETURN_IF_NOT_OK_PRINT_ERROR_MSG(serverApi->Read(req), "GetObjectRemote read error");
    if (traceEnabled) {
        Trace::Instance().AddLatencyTick(LatencyTickKey::DATA_REMOTEGET_START);
    }
    pointImpl.RecordAndReset(PerfKey::WORKER_SERVER_GET_REMOTE_IMPL);
    INJECT_POINT("worker.GetObjectRemote.afterRead");
    RETURN_IF_NOT_OK(CheckConnectionStable(req));
    // K_OC_REMOTE_GET_NOT_ENOUGH error happens only when URMA is used for RDMA and size of the object
    // is different from the request
    RETURN_IF_NOT_OK_EXCEPT(GetObjectRemote(req, rsp, payload), StatusCode::K_OC_REMOTE_GET_NOT_ENOUGH);
    TryEncodeRemoteGetLatencySummary(config, traceEnabled, rsp);
    pointImpl.RecordAndReset(PerfKey::WORKER_SERVER_GET_REMOTE_WRITE);
    RETURN_IF_NOT_OK_PRINT_ERROR_MSG(serverApi->Write(rsp), "GetObjectRemote write error");
    pointImpl.RecordAndReset(PerfKey::WORKER_SERVER_GET_REMOTE_SENDPAYLOAD);

    if (rsp.data_source() == DataTransferSource::DATA_ALREADY_TRANSFERRED
        || rsp.data_source() == DataTransferSource::DATA_DELAY_TRANSFER
        || rsp.data_source() == DataTransferSource::DATA_ALREADY_TRANSFERRED_MEMSET_META) {
        RETURN_IF_NOT_OK_PRINT_ERROR_MSG(serverApi->SendAndTagPayload({}, FLAGS_oc_worker_worker_direct_port > 0),
                                         "GetObjectRemote send payload error");
    } else if (rsp.data_source() == DataTransferSource::DATA_IN_PAYLOAD) {
        RETURN_IF_NOT_OK_PRINT_ERROR_MSG(serverApi->SendAndTagPayload(payload, FLAGS_oc_worker_worker_direct_port > 0),
                                         "GetObjectRemote send payload error");
    }

    pointImpl.Record();
    const auto elapsedUs = static_cast<uint64_t>(timer.ElapsedMicroSecond());
    const double elapsedMs = static_cast<double>(elapsedUs) / US_PER_MS;
    SLOW_LOG_IF_OR_VLOG(
        INFO, config.processSlowerThanUs > 0 && elapsedUs >= config.processSlowerThanUs, 1,
        AppendSrcDstForLog(FormatString("[GetObjectRemote] finish, objectKey: %s, payload size: %zu, cost: %.3fms",
                                        req.object_key(), payload.size(), elapsedMs),
                           GetRemoteAddressForLog(req), FLAGS_worker_address));
    point.Record();
    return Status::OK();
}

Status WorkerWorkerOCServiceImpl::GetObjectRemote(GetObjectRemoteReqPb &req, GetObjectRemoteRspPb &rsp,
                                                  std::vector<RpcMessage> &payload)
{
    // Inherit the SDK traceID from the worker thread's thread_local Trace (set by
    // WorkerEntryImpl's SetTraceContextFromMeta) into the per-request context so
    // that any access recorder or log emitted inside the pull handler scope carries
    // the same traceID as the original SDK request. Without this, the pull handler
    // runs without an active RequestContext and nested recorders fall back to a
    // detached UUID that does not correlate with the SDK request.
    ScopedRequestContext ctx;
    METRIC_TIMER(metrics::KvMetricId::WORKER_RPC_REMOTE_GET_INBOUND_LATENCY);
    RETURN_IF_NOT_OK_PRINT_ERROR_MSG(akSkManager_->VerifySignatureAndTimestamp(req), "AK/SK failed.");
    const std::string callerAddress = GetRemoteAddressForLog(req);
    LOG(INFO) << AppendSrcDstForLog(FormatString("Processing pull object[%s] offset[%ld] size[%ld]", req.object_key(),
                                                 req.read_offset(), req.read_size()),
                                    callerAddress, FLAGS_worker_address);
    std::vector<uint64_t> eventKeys;
    RETURN_IF_NOT_OK(GetObjectRemoteHandler(req, rsp, payload, true, eventKeys));
    return Status::OK();
}

Status WorkerWorkerOCServiceImpl::GetObjectRemoteBatchWrite(uint32_t paraIndex, const GetObjectRemoteReqPb &subReq,
                                                            BatchGetObjectRemoteRspPb &rsp,
                                                            std::vector<ParallelRes> &parallelRes,
                                                            std::shared_ptr<AggregateMemory> batchPtr,
                                                            BatchRh2dContext *batchRh2dContext)
{
    PerfPoint point(PerfKey::WORKER_SERVER_BATCH_GET_REMOTE_BATCH_WRITE);
    GetObjectRemoteRspPb &subRsp = parallelRes[paraIndex].respPbs.emplace_back();
    uint64_t &subIndex = parallelRes[paraIndex].subIndex;

    std::vector<RpcMessage> subPayload;
    std::vector<uint64_t> eventKeys;
    auto isGatherWrite = IsFastTransportEnabled() && batchPtr != nullptr;
    const std::string callerAddress = GetRemoteAddressForLog(subReq);
    VLOG(1) << AppendSrcDstForLog(FormatString("Processing pull object[%s] offset[%ld] size[%ld]", subReq.object_key(),
                                               subReq.read_offset(), subReq.read_size()),
                                  callerAddress, FLAGS_worker_address);
    Status fallbackStatus;
    auto status =
        GetObjectRemoteHandler(subReq, subRsp, subPayload, false, eventKeys, batchPtr, rsp.mutable_root_info(),
                               isGatherWrite ? nullptr : &fallbackStatus, batchRh2dContext);
    // payload means need to FallbackTcp/NormalTcp transport
    if ((status.IsError() && subPayload.empty()) || (status.IsError() && !FLAGS_enable_transport_fallback)) {
        subRsp.mutable_error()->set_error_code(status.GetCode());
        subRsp.mutable_error()->set_error_msg(status.GetMsg());
    }

    if (isGatherWrite) {
        // pre save subPayload to fallbackPayloads, for fallback when GatherWrite failed
        batchPtr->fallbackPayloads.insert(batchPtr->fallbackPayloads.end(), std::make_move_iterator(subPayload.begin()),
                                          std::make_move_iterator(subPayload.end()));
        return Status::OK();
    }

    // empty requestIds means failed fastTransport or tcp mode.
    // Note: Pipeline RH2D sub-requests are completed by MLCacheDirect pipeline sender and must not be waited by
    // normal fast-transport event logic.
    std::vector<uint64_t> requestIds;
    if (!(subReq.has_urma_info() && OsXprtPipln::IsPiplnH2DRequest(subReq.urma_info()))) {
        requestIds = std::move(eventKeys);
    }

    parallelRes[paraIndex].kps.emplace_back(subIndex, std::make_pair(std::move(requestIds), std::move(subPayload)));
    parallelRes[paraIndex].fallbackStatuses.emplace_back(fallbackStatus);
    subIndex++;
    point.Record();
    return Status::OK();
}

Status WorkerWorkerOCServiceImpl::PrepareAggregateMemory(BatchGetObjectRemoteReqPb &req, AggregateInfo &info)
{
    uint64_t reqSize = req.requests_size();

    info.canBatchHandler = true;
    // ceil data;
    info.batchReqSize.clear();
    info.batchStartIndex.clear();
    info.batchSizes.clear();

    uint64_t batchReqSize = 0;
    uint64_t batchCap = 0;
    uint64_t batchStartIndex = 0;
    const uint64_t batchLimitKeys = 1024;  // must same as obj_cache_shm_unit in req side.
    uint64_t metadataSize = ocClientWorkerSvc_->GetMetadataSize();

    if (OsXprtPipln::IsPiplnH2DRequest(req)) {
        // pipeline rh2d doesn't support aggregate memory now
        info.canBatchHandler = false;
        return Status::OK();
    }

    for (uint64_t i = 0; i < reqSize; i++) {
        const auto &item = req.requests(i);
        const uint64_t dataSize = item.data_size();
        // A gather SGE includes metadata and full-object padding. Ranges need individual writes.
        if (item.read_offset() != 0 || (item.read_size() != 0 && item.read_size() != dataSize)
            || dataSize > FLAGS_oc_worker_aggregate_single_max) {
            info.canBatchHandler = false;
            return Status::OK();
        }
        uint64_t needSize = dataSize + metadataSize;
        uint64_t ceilingSize = Align4BitsCeiling(needSize);
        if (batchCap + ceilingSize > FLAGS_oc_worker_aggregate_merge_size || batchReqSize >= batchLimitKeys) {
            info.batchStartIndex.emplace_back(batchStartIndex);
            info.batchSizes.emplace_back(batchCap);
            info.batchReqSize.emplace_back(batchReqSize);

            batchCap = 0;
            batchReqSize = 0;
            batchStartIndex = i;
        }

        batchReqSize++;
        batchCap += ceilingSize;
    }

    if (batchReqSize > 0) {
        info.batchStartIndex.emplace_back(batchStartIndex);
        info.batchSizes.emplace_back(batchCap);
        info.batchReqSize.emplace_back(batchReqSize);
    }

    return Status::OK();
}

Status WorkerWorkerOCServiceImpl::GatherWrite(uint64_t subIndex, AggregateInfo &info,
                                              std::shared_ptr<AggregateMemory> aggregatedMem,
                                              std::vector<ParallelRes> &parallelRes, BatchGetObjectRemoteReqPb &req)
{
    if (!info.canBatchHandler) {
        return Status::OK();
    }
    auto startPos = info.batchStartIndex[subIndex];
    auto *subReq = req.mutable_requests(startPos);
    ParallelRes &loc = parallelRes[subIndex];

    Status rc = Status::OK();
    if (IsUrmaEnabled() && subReq->has_urma_info()) {
        auto &urmaInfo = subReq->urma_info();
        RemoteSegInfo remoteSegInfo{
            .segAddr = urmaInfo.seg_va(),
            .segOffset = urmaInfo.seg_data_offset() - ocClientWorkerSvc_->GetMetadataSize(),
            .host = urmaInfo.request_address().host(),
            .port = urmaInfo.request_address().port(),
            .dstChipId = urmaInfo.has_chip_id() ? static_cast<uint8_t>(urmaInfo.chip_id()) : INVALID_CHIP_ID,
        };
        rc = UrmaGatherWrite(remoteSegInfo, aggregatedMem->localSgeInfos, false, loc.eventKeys, aggregatedMem);
    } else if (IsUcpEnabled() && subReq->has_ucp_info()) {
        rc = UcpGatherPut(subReq->ucp_info(), ocClientWorkerSvc_->GetMetadataSize(), aggregatedMem->localSgeInfos,
                          false, loc.eventKeys);
    }

    const bool unconfirmed = IsUrmaEnabled() && subReq->has_urma_info() && !loc.eventKeys.empty();
    if (rc.IsError() && (!FLAGS_enable_transport_fallback || unconfirmed || aggregatedMem->fallbackPayloads.empty())) {
        for (auto &response : loc.respPbs) {
            response.mutable_error()->set_error_code(rc.GetCode());
            response.mutable_error()->set_error_msg(rc.GetMsg());
        }
        loc.kps.emplace_back(loc.subIndex, std::make_pair(std::vector<uint64_t>(), std::vector<RpcMessage>()));
        loc.fallbackStatuses.emplace_back(rc);
        return Status::OK();
    }
    if (rc.IsOk() && IsUrmaEnabled() && subReq->has_urma_info() && !loc.eventKeys.empty()) {
        loc.urmaGatherSource = std::move(aggregatedMem);
    } else {
        loc.fallbackPayloads = std::move(aggregatedMem->fallbackPayloads);
    }

    std::vector<uint64_t> subKeys;
    // if error, set fallback flag
    if (rc.IsError()) {
        LOG_IF_ERROR(rc, "GatherWrite failed, all objects will fallback to payload");
        // Set empty subkeys and empty payload, and get failed payload in objectFallbackPayload
        loc.kps.emplace_back(loc.subIndex, std::make_pair(std::move(subKeys), std::vector<RpcMessage>()));
        for (auto &response : loc.respPbs) {
            response.set_data_source(datasystem::DataTransferSource::DATA_IN_PAYLOAD);
        }
        return Status::OK();
    }

    subKeys = std::move(loc.eventKeys);
    loc.kps.emplace_back(loc.subIndex, std::make_pair(std::move(subKeys), std::vector<RpcMessage>()));
    return Status::OK();
}

Status WorkerWorkerOCServiceImpl::PrepareBatchRh2dContext(const GetObjectRemoteReqPb &req,
                                                          BatchRh2dContext &batchRh2dContext)
{
#ifdef USE_NPU
    if (!IsRemoteH2DEnabled() || req.comm_id().empty()) {
        return Status::OK();
    }

    RETURN_IF_NOT_OK(RemoteH2DManager::Instance().GetDevIdForComm(req.comm_id(), batchRh2dContext.devId));
    RETURN_IF_NOT_OK(RemoteH2DManager::Instance().SetDeviceIdx(batchRh2dContext.devId));
    batchRh2dContext.prepared = true;
#else
    (void)req;
    (void)batchRh2dContext;
#endif
    return Status::OK();
}

Status WorkerWorkerOCServiceImpl::GetObjectRemoteHandler(const GetObjectRemoteReqPb &req, GetObjectRemoteRspPb &rsp,
                                                         std::vector<RpcMessage> &payload, bool blocking,
                                                         std::vector<uint64_t> &eventKeys,
                                                         std::shared_ptr<AggregateMemory> batchPtr,
                                                         RemoteH2DRootInfoPb *batchRootInfo, Status *fallbackStatus,
                                                         BatchRh2dContext *batchRh2dContext)
{
    PerfPoint point(PerfKey::WORKER_SERVER_BATCH_GET_REMOTE_HANDLER);
    const std::string &objectKey = req.object_key();
    const std::string &requestId = req.request_id();
    INJECT_POINT("worker.worker_worker_remote_get_sleep");
    INJECT_POINT("worker.worker_worker_remote_get_failure");
    CHECK_FAIL_RETURN_STATUS(!objectKey.empty(), K_INVALID, "objectKey is empty.");
    Status status = GetObjectRemoteImpl(req, rsp, payload, blocking, eventKeys, batchPtr, batchRootInfo, fallbackStatus,
                                        batchRh2dContext);
    if (status.GetCode() == K_INVALID || status.GetCode() == K_NOT_FOUND) {
        status = Status(K_WORKER_PULL_OBJECT_NOT_FOUND, status.GetMsg());
    }
    if (status.GetCode() == K_WORKER_PULL_OBJECT_NOT_FOUND && IsUrmaWarmupRequest(req)) {
        rsp.mutable_error()->set_error_code(K_OK);
        rsp.set_data_source(DataTransferSource::DATA_ALREADY_TRANSFERRED);
        return Status::OK();
    }
    RETURN_IF_NOT_OK_PRINT_ERROR_MSG(
        status, FormatString("[ObjectKey %s] Get object remote failed, requestId: %s, workerAddr: %s", objectKey,
                             requestId, localAddress_.ToString()));
    point.Record();
    return Status::OK();
}

Status WorkerWorkerOCServiceImpl::GetSafeObjectEntry(const std::string &objectKey, bool tryLock, uint64_t version,
                                                     std::shared_ptr<SafeObjType> &safeEntry)
{
    bool insert = false;
    auto func = [this, &objectKey, &safeEntry, &insert]() {
        return ocClientWorkerSvc_->objectTable_->ReserveGetAndLock(objectKey, safeEntry, insert, false, false);
    };
    RETURN_IF_NOT_OK(RetryWhenDeadlock(func));
    if (insert) {
        Raii innerUnlock([&safeEntry]() { safeEntry->WUnlock(); });
        if (!tryLock) {
            // get data from L2 cache if worker is primary copy
            return ocClientWorkerSvc_->GetDataFromL2CacheForPrimaryCopy(objectKey, version, safeEntry);
        }
        // tryLock it is the local master call, we need to avoid deadlock.
        RETURN_STATUS(StatusCode::K_UNKNOWN_ERROR, "Object not found");
    }
    return Status::OK();
}

Status WorkerWorkerOCServiceImpl::EstablishConnAndFillSeg(const std::string &commId, const uint64_t &localSegAddress,
                                                          const uint64_t &localSegSize,
                                                          std::shared_ptr<ShmUnit> shmUnit, uint64_t metadataSize,
                                                          GetObjectRemoteRspPb &rsp, RemoteH2DRootInfoPb *batchRootInfo,
                                                          BatchRh2dContext *batchRh2dContext)
{
    (void)commId;
    (void)localSegAddress;
    (void)localSegSize;
    (void)shmUnit;
    (void)metadataSize;
    (void)rsp;
    (void)batchRootInfo;
    (void)batchRh2dContext;
#ifdef USE_NPU
    PerfPoint point(PerfKey::WORKER_REMOTE_GET_PREPARE_RH2D_HOST_INFO);

    int32_t devId = -1;
    if (batchRh2dContext != nullptr && batchRh2dContext->prepared) {
        devId = batchRh2dContext->devId;
    } else {
        RETURN_IF_NOT_OK(RemoteH2DManager::Instance().GetDevIdForComm(commId, devId));
        RETURN_IF_NOT_OK(RemoteH2DManager::Instance().SetDeviceIdx(devId));
    }

    // Send root info to client
    auto *rootInfo = batchRootInfo ? batchRootInfo : rsp.mutable_host_info()->mutable_root_info();
    if (rootInfo->internal().empty()) {
        RETURN_IF_NOT_OK(RemoteH2DManager::Instance().P2PGetRootInfo(commId, rootInfo));
    }

    // Initialize communicator connection (accept client).
    std::shared_ptr<RemoteH2DContext> p2pComm;
    RETURN_IF_NOT_OK(RemoteH2DManager::Instance().P2PCommInitRootInfo(commId, *rootInfo, P2P_SENDER, p2pComm, devId,
                                                                      communicatorThreadPool_));
    // Send segment info to client
    auto *segmentPb = rsp.mutable_host_info()->mutable_remote_host_segment();
    RETURN_IF_NOT_OK(RemoteH2DManager::Instance().FillSegmentInfo(localSegSize, shmUnit->GetOffset() + metadataSize,
                                                                  localSegAddress, *segmentPb, devId));

    // Send offset info to client
    uint64_t *dataPtr = reinterpret_cast<uint64_t *>(static_cast<uint8_t *>(shmUnit->GetPointer()) + metadataSize);
    auto *dataInfoPb = rsp.mutable_host_info()->mutable_data_info();
    RETURN_IF_NOT_OK(RemoteH2DManager::Instance().FillDataInfo(dataPtr, *dataInfoPb));
    point.Record();
#endif
    return Status::OK();
}

Status WorkerWorkerOCServiceImpl::LoadPayloadAndFillResponse(
    const GetObjectRemoteReqPb &req, GetObjectRemoteRspPb &rsp, SafeObjType &entry, std::vector<RpcMessage> &outPayload,
    const std::string &objectKey, uint64_t offset, uint64_t size, bool blocking, std::vector<uint64_t> &eventKeys,
    const std::shared_ptr<AggregateMemory> &batchPtr, RemoteH2DRootInfoPb *batchRootInfo,
    BatchRh2dContext *batchRh2dContext, Status *fallbackStatus, bool isFastTransportEnabled, bool isUrmaFastTransport,
    bool isPipelineH2DRequest, PerfPoint &batchImplPoint)
{
    PerfPoint loadDataPoint(PerfKey::WORKER_LOAD_OBJECT_DATA);
    PerfPoint pointImpl(PerfKey::WORKER_REMOTE_GET_READ_KEY);
    ReadObjectKV objKv(ReadKey(objectKey, offset, size), entry);
    RETURN_IF_NOT_OK_PRINT_ERROR_MSG(objKv.CheckReadOffset(), "Read offset verify failed");
    CHECK_FAIL_RETURN_STATUS(!isFastTransportEnabled || size <= entry->GetDataSize() - offset, K_OUT_OF_RANGE,
                             "Remote transfer range exceeds the source object");
    if (entry->IsSpilled() && entry->GetShmUnit() == nullptr) {
        pointImpl.RecordAndReset(PerfKey::WORKER_REMOTE_GET_PAYLOAD_FROM_DISK);
        RETURN_IF_NOT_OK(
            WorkerOcSpill::Instance()->Get(objectKey, outPayload, objKv.GetReadSize(), objKv.GetReadOffset()));
        pointImpl.RecordAndReset(PerfKey::WORKER_REMOTE_GET_RESP);
    } else {
        pointImpl.RecordAndReset(PerfKey::WORKER_REMOTE_GET_PAYLOAD_SHM_UNIT);
        CHECK_FAIL_RETURN_STATUS(entry->IsShmUnitExistsAndComplete(), K_WORKER_PULL_OBJECT_NOT_FOUND,
                                 "Cannot serve a remote read from incomplete shared memory");
        ShmGuard shmGuard(entry->GetShmUnit(), entry->GetDataSize(), entry->GetMetadataSize());
        if (WorkerOcServiceCrudCommonApi::ShmEnable()) {
            RETURN_IF_NOT_OK(shmGuard.TryRLatch());
        }
        INJECT_POINT("worker.LoadObjectData.AddPayload");
        pointImpl.RecordAndReset(PerfKey::WORKER_REMOTE_GET_PAYLOAD);

        auto shmUnit = entry->GetShmUnit();
        uint64_t localSegAddress;
        uint64_t localSegSize;
        GetSegmentInfoFromShmUnit(shmUnit, reinterpret_cast<uint64_t>(shmUnit->GetPointer()), localSegAddress,
                                  localSegSize);
        Status fastTransportStatus = Status::OK();
        std::string fastTransportName;

        RETURN_IF_NOT_OK(WriteViaFastTransport(req, rsp, entry, shmUnit, localSegAddress, localSegSize, offset, size,
                                               blocking, eventKeys, batchPtr, isFastTransportEnabled,
                                               isPipelineH2DRequest, fastTransportStatus, fastTransportName));
        RETURN_IF_NOT_OK(HandlePayloadFallback(req, rsp, entry, outPayload, shmGuard, shmUnit, fastTransportStatus,
                                               fastTransportName, objectKey, isUrmaFastTransport, isPipelineH2DRequest,
                                               blocking, batchPtr, fallbackStatus, batchRootInfo, batchRh2dContext,
                                               objKv, localSegAddress, localSegSize));

        pointImpl.RecordAndReset(PerfKey::WORKER_REMOTE_GET_RESP);
    }

    PerfPoint fillRspPoint(PerfKey::WORKER_SERVER_BATCH_GET_REMOTE_FILL_RESPONSE);
    rsp.mutable_error()->set_error_code(StatusCode::K_OK);
    rsp.set_data_size(static_cast<int64_t>(entry->GetDataSize()));
    rsp.set_create_time(static_cast<int64_t>(entry->GetCreateTime()));
    rsp.set_life_state(static_cast<uint32_t>(entry->GetLifeState()));
    fillRspPoint.Record();
    loadDataPoint.Record();
    batchImplPoint.Record();
    return Status::OK();
}

Status WorkerWorkerOCServiceImpl::LockEntryForRemoteGet(const std::string &objectKey, bool tryLock, uint64_t version,
                                                        std::shared_ptr<SafeObjType> &safeEntry)
{
    RETURN_IF_NOT_OK(GetSafeObjectEntry(objectKey, tryLock, version, safeEntry));
    if (tryLock) {
        int maxRetryCount = 5;
        Status s;
        do {
            s = safeEntry->TryRLock();
            if (s.IsOk()) {
                break;
            }
            --maxRetryCount;
        } while (maxRetryCount > 0 && s.GetCode() == StatusCode::K_TRY_AGAIN);
        RETURN_IF_NOT_OK(s);
    } else {
        RETURN_IF_NOT_OK(safeEntry->RLock());
    }
    return Status::OK();
}

Status WorkerWorkerOCServiceImpl::CheckFastTransportSize(const SafeObjType &entry, uint64_t expectedDataSize,
                                                         const std::string &objectKey, bool isFastTransportEnabled,
                                                         GetObjectRemoteRspPb &rsp)
{
    if (isFastTransportEnabled && entry->GetDataSize() != expectedDataSize) {
        rsp.mutable_error()->set_error_code(StatusCode::K_OC_REMOTE_GET_NOT_ENOUGH);
        rsp.set_data_size(static_cast<int64_t>(entry->GetDataSize()));
        INJECT_POINT("WorkerWorkerOCServiceImpl.GetObjectRemoteImpl.changeDataSize", [&rsp](int64_t size) {
            rsp.set_data_size(size);
            return Status::OK();
        });
        rsp.set_create_time(static_cast<int64_t>(entry->GetCreateTime()));
        rsp.set_life_state(static_cast<uint32_t>(entry->GetLifeState()));
        RETURN_STATUS_LOG_ERROR(K_OC_REMOTE_GET_NOT_ENOUGH,
                                FormatString("[ObjectKey %s] data size mismatch, actual = %zu, expected = %zu",
                                             objectKey, entry->GetDataSize(), expectedDataSize));
    }
    return Status::OK();
}

Status WorkerWorkerOCServiceImpl::WriteViaFastTransport(
    const GetObjectRemoteReqPb &req, GetObjectRemoteRspPb &rsp, SafeObjType &entry, std::shared_ptr<ShmUnit> shmUnit,
    uint64_t localSegAddress, uint64_t localSegSize, uint64_t offset, uint64_t size, bool blocking,
    std::vector<uint64_t> &eventKeys, const std::shared_ptr<AggregateMemory> &batchPtr, bool isFastTransportEnabled,
    bool isPipelineH2DRequest, Status &fastTransportStatus, std::string &fastTransportName)
{
    auto markFastTransferResult = [&rsp, isPipelineH2DRequest](const Status &status) {
        if (status.IsError()) {
            if (isPipelineH2DRequest) {
                return status;
            }
            CHECK_FAIL_RETURN_STATUS(FLAGS_enable_transport_fallback, status.GetCode(), status.GetMsg());
            return Status::OK();
        }
        rsp.set_data_source(datasystem::DataTransferSource::DATA_ALREADY_TRANSFERRED);
        return Status::OK();
    };

    if (isFastTransportEnabled) {
        if (batchPtr) {
            batchPtr->localSgeInfos.emplace_back(
                LocalSgeInfo{ .segAddr = localSegAddress,
                              .segSize = localSegSize,
                              .sgeAddr = uintptr_t(shmUnit->GetPointer()),
                              .readOffset = req.read_offset(),
                              .writeSize = Align4BitsCeiling(entry->GetDataSize() + entry->GetMetadataSize()),
                              .metaDataSize = 0,
                              .srcChipId = NumaIdToChipId(shmUnit->GetNumaId()) });
            rsp.set_data_source(datasystem::DataTransferSource::DATA_ALREADY_TRANSFERRED_MEMSET_META);
        } else if (IsUrmaEnabled()) {
            const uint8_t srcChipId = NumaIdToChipId(shmUnit->GetNumaId());
            const uint8_t dstChipId =
                req.urma_info().has_chip_id() ? static_cast<uint8_t>(req.urma_info().chip_id()) : INVALID_CHIP_ID;
            auto rc = UrmaWritePayload(req.urma_info(), localSegAddress, localSegSize,
                                       reinterpret_cast<uint64_t>(shmUnit->GetPointer()), offset, size,
                                       entry->GetMetadataSize(), srcChipId, dstChipId, blocking, eventKeys);
            fastTransportStatus = rc;
            fastTransportName = "UrmaWrite";
            RETURN_IF_NOT_OK(markFastTransferResult(rc));
        } else if (IsUcpEnabled()) {
            auto rc = UcpPutPayload(req.ucp_info(), reinterpret_cast<uint64_t>(shmUnit->GetPointer()), offset, size,
                                    entry->GetMetadataSize(), blocking, eventKeys);
            fastTransportStatus = rc;
            fastTransportName = "UcpWrite";
            RETURN_IF_NOT_OK(markFastTransferResult(rc));
        }
    }
    return Status::OK();
}

Status WorkerWorkerOCServiceImpl::ProcessFallbackTrackError(const Status &rc, const Status &fastTransportStatus,
                                                            bool blocking, Status *fallbackStatus,
                                                            bool &canPrepareFallbackPayload,
                                                            const std::string &objectKey)
{
    if (!rc.IsError()) {
        return Status::OK();
    }
    bool nonBlockingOk = fastTransportStatus.IsOk() && !blocking;
    if (nonBlockingOk && fallbackStatus != nullptr) {
        *fallbackStatus = rc;
    }
    if (nonBlockingOk) {
        canPrepareFallbackPayload = false;
        return Status::OK();
    }
    LOG(WARNING) << FormatString("Worker-to-worker TCP fallback payload rejected for object %s: %s", objectKey,
                                 rc.ToString());
    return rc;
}

Status WorkerWorkerOCServiceImpl::HandlePayloadFallback(
    const GetObjectRemoteReqPb &req, GetObjectRemoteRspPb &rsp, SafeObjType &entry, std::vector<RpcMessage> &outPayload,
    ShmGuard &shmGuard, std::shared_ptr<ShmUnit> shmUnit, Status &fastTransportStatus,
    const std::string &fastTransportName, const std::string &objectKey, bool isUrmaFastTransport,
    bool isPipelineH2DRequest, bool blocking, const std::shared_ptr<AggregateMemory> &batchPtr, Status *fallbackStatus,
    RemoteH2DRootInfoPb *batchRootInfo, BatchRh2dContext *batchRh2dContext, const ReadObjectKV &objKv,
    uint64_t localSegAddress, uint64_t localSegSize)
{
    if (!isPipelineH2DRequest && IsRemoteH2DEnabled() && !req.comm_id().empty()) {
        RETURN_IF_NOT_OK_PRINT_ERROR_MSG(
            EstablishConnAndFillSeg(req.comm_id(), localSegAddress, localSegSize, shmUnit, entry->GetMetadataSize(),
                                    rsp, batchRootInfo, batchRh2dContext),
            "");
        rsp.set_data_source(datasystem::DataTransferSource::DATA_DELAY_TRANSFER);
    }

    const bool skipTcpPayload = isPipelineH2DRequest || (IsRemoteH2DEnabled() && !req.comm_id().empty());
    if ((!IsFastTransportEnabled() || !blocking) && !skipTcpPayload) {
        bool canPrepareFallbackPayload = true;
        if (FLAGS_enable_transport_fallback && (fastTransportStatus.IsError() || (!blocking && batchPtr == nullptr))
            && isUrmaFastTransport) {
            auto trackStatus = fastTransportStatus.IsOk()
                                   ? Status(StatusCode::K_URMA_ERROR, "URMA wait fallback payload precheck")
                                   : fastTransportStatus;
            auto rc = shmGuard.TrackUrmaFallbackTcp(objKv.GetReadSize(), trackStatus, "worker->worker");
            RETURN_IF_NOT_OK(ProcessFallbackTrackError(rc, fastTransportStatus, blocking, fallbackStatus,
                                                       canPrepareFallbackPayload, objectKey));
        }
        if (canPrepareFallbackPayload) {
            LOG_IF(WARNING, fastTransportStatus.IsError()) << FormatString(
                "%s[%s] fallback to tcp, rc = %s", fastTransportName, objectKey, fastTransportStatus.ToString());
            RETURN_IF_NOT_OK(shmGuard.TransferTo(outPayload, objKv.GetReadOffset(), objKv.GetReadSize()));
        }
    }
    return Status::OK();
}

Status WorkerWorkerOCServiceImpl::GetObjectRemoteImpl(const GetObjectRemoteReqPb &req, GetObjectRemoteRspPb &rsp,
                                                      std::vector<RpcMessage> &outPayload, bool blocking,
                                                      std::vector<uint64_t> &eventKeys,
                                                      std::shared_ptr<AggregateMemory> batchPtr,
                                                      RemoteH2DRootInfoPb *batchRootInfo, Status *fallbackStatus,
                                                      BatchRh2dContext *batchRh2dContext)
{
    ScopedRequestContext ctx;
    PerfPoint batchImplPoint(PerfKey::WORKER_SERVER_BATCH_GET_REMOTE_IMPL);
    (void)eventKeys;
    (void)blocking;
    const std::string &objectKey = req.object_key();
    const bool tryLock = req.try_lock();
    const uint64_t version = req.version();
    const uint64_t offset = req.read_offset();
    const uint64_t size = req.read_size();
    const uint64_t expectedDataSize = req.data_size();
    std::shared_ptr<SafeObjType> safeEntry;

    Status rc = Status::OK();
    INJECT_POINT("worker.batch_get_failure_for_keys", [&objectKey, &rc]() {
        if (objectKey == "key2") {
            rc = Status(K_RUNTIME_ERROR, "Injected K_RUNTIME_ERROR");
        } else if (objectKey == "key3") {
            rc = Status(K_WORKER_PULL_OBJECT_NOT_FOUND, "Injected K_WORKER_PULL_OBJECT_NOT_FOUND");
        } else if (objectKey == "key0") {
            rc = Status(K_OUT_OF_MEMORY, "Injected K_OUT_OF_MEMORY");
        }
        return Status::OK();
    });
    RETURN_IF_NOT_OK(rc);

    RETURN_IF_NOT_OK(LockEntryForRemoteGet(objectKey, tryLock, version, safeEntry));
    Raii raii([safeEntry]() { safeEntry->RUnlock(); });
    auto &entry = *safeEntry;
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(!entry->stateInfo.IsCacheInvalid() && !entry->IsInvalid(), K_INVALID,
                                         FormatString("[ObjectKey %s] is invalid", objectKey));
    if (req.read_size() && version != 0 && entry->GetCreateTime() != version && IndexedMemorySize(objectKey)) {
        RETURN_STATUS(K_WORKER_PULL_OBJECT_NOT_FOUND, "Indexed object version changed before remote read");
    }
    LOG_IF(WARNING, entry->GetCreateTime() != version) << FormatString(
        "[ObjectKey %s] Version: %ld, require version: %ld", objectKey, entry->GetCreateTime(), version);

    const bool isUrmaFastTransport = IsUrmaEnabled() && req.has_urma_info();
    const bool isPipelineH2DRequest = isUrmaFastTransport && OsXprtPipln::IsPiplnH2DRequest(req.urma_info());
    bool isFastTransportEnabled = isUrmaFastTransport || (IsUcpEnabled() && req.has_ucp_info());
    RETURN_IF_NOT_OK(CheckFastTransportSize(entry, expectedDataSize, objectKey, isFastTransportEnabled, rsp));

    return LoadPayloadAndFillResponse(req, rsp, entry, outPayload, objectKey, offset, size, blocking, eventKeys,
                                      batchPtr, batchRootInfo, batchRh2dContext, fallbackStatus, isFastTransportEnabled,
                                      isUrmaFastTransport, isPipelineH2DRequest, batchImplPoint);
}

Status WorkerWorkerOCServiceImpl::CheckCoordinatorState(const CheckCoordinatorStateReqPb &req,
                                                        CheckCoordinatorStateRspPb &rsp)
{
    ScopedRequestContext ctx;
    RETURN_IF_NOT_OK_PRINT_ERROR_MSG(akSkManager_->VerifySignatureAndTimestamp(req), "AK/SK failed.");
    bool isCoordinationAvailable = false;
    if (etcdStore_ != nullptr) {
        isCoordinationAvailable = etcdStore_->Writable().IsOk();
    } else if (coordinationBackend_ != nullptr) {
        isCoordinationAvailable = !coordinationBackend_->IsKeepAliveTimeout();
    } else {
        LOG(WARNING)
            << "Coordination backend is unavailable: both EtcdStore and CoordinationBackend are not initialized.";
    }
    rsp.set_available(isCoordinationAvailable);
    LOG_IF(INFO, isCoordinationAvailable) << "Coordination backend is available";
    return Status::OK();
}

Status WorkerWorkerOCServiceImpl::GetClusterState(const GetClusterStateReqPb &req, GetClusterStateRspPb &rsp)
{
    ScopedRequestContext ctx;
    RETURN_IF_NOT_OK_PRINT_ERROR_MSG(akSkManager_->VerifySignatureAndTimestamp(req), "AK/SK failed.");
    bool isCoordinationAvailable = false;
    if (etcdStore_ != nullptr) {
        isCoordinationAvailable = etcdStore_->Writable().IsOk();
    } else if (coordinationBackend_ != nullptr) {
        isCoordinationAvailable = !coordinationBackend_->IsKeepAliveTimeout();
    } else {
        LOG(WARNING)
            << "Coordination backend is unavailable: both EtcdStore and CoordinationBackend are not initialized.";
    }
    rsp.set_coordinator_available(isCoordinationAvailable);
    RETURN_RUNTIME_ERROR_IF_NULL(clusterManager_);
    *rsp.mutable_hash_ring() = clusterManager_->GetHashRing()->GetHashRingPb();
    LOG_IF(INFO, isCoordinationAvailable) << "Coordination backend is available";
    return Status::OK();
}

Status WorkerWorkerOCServiceImpl::MigrateData(const MigrateDataReqPb &req, MigrateDataRspPb &rsp,
                                              std::vector<::datasystem::RpcMessage> payloads)
{
    ScopedRequestContext ctx;
    return ocClientWorkerSvc_->MigrateData(req, rsp, std::move(payloads));
}

Status WorkerWorkerOCServiceImpl::MigrateDataDirect(const MigrateDataDirectReqPb &req, MigrateDataDirectRspPb &rsp)
{
    ScopedRequestContext ctx;
    return ocClientWorkerSvc_->MigrateDataDirect(req, rsp);
}

Status WorkerWorkerOCServiceImpl::CheckConnectionStable(const GetObjectRemoteReqPb &req)
{
    bool isFastTransportEnabled = (IsUrmaEnabled() && req.has_urma_info()) || (IsUcpEnabled() && req.has_ucp_info());
    if (!isFastTransportEnabled) {
        return Status::OK();
    }
    std::string host;
    int port = 0;
    if (req.has_urma_info()) {
        host = req.urma_info().request_address().host();
        port = req.urma_info().request_address().port();
    }
    if (req.has_ucp_info()) {
        host = req.ucp_info().remote_ip_addr().host();
        port = req.ucp_info().remote_ip_addr().port();
    }
    const HostPort requestAddress(host, port);
    auto rc = CheckTransportConnectionStable(requestAddress.ToString(), req.urma_instance_id());
    if (rc.IsError() && rc.GetCode() == K_URMA_NEED_CONNECT) {
        std::string remoteWorkerId = "UNKNOWN";
        if (clusterManager_ != nullptr) {
            auto workerId = clusterManager_->GetWorkerIdByWorkerAddr(requestAddress.ToString());
            if (!workerId.empty()) {
                remoteWorkerId = workerId;
            }
        }
        LOG_FIRST_AND_EVERY_N(WARNING, K_URMA_WARNING_LOG_EVERY_N)
            << "[URMA_NEED_CONNECT] CheckConnectionStable failed, remoteAddress=" << requestAddress.ToString()
            << ", remoteWorkerId=" << remoteWorkerId
            << ", remoteInstanceId=" << (req.urma_instance_id().empty() ? "UNKNOWN" : req.urma_instance_id())
            << ", rc=" << rc.ToString();
    }
    return rc;
}

Status WorkerWorkerOCServiceImpl::BatchGetObjectRemote(
    std::shared_ptr<::datasystem::ServerUnaryWriterReader<BatchGetObjectRemoteRspPb, BatchGetObjectRemoteReqPb>>
        serverApi)
{
    ScopedRequestContext ctx;
    Timer timer;
    METRIC_TIMER(metrics::KvMetricId::WORKER_RPC_REMOTE_GET_INBOUND_LATENCY);
    PerfPoint point(PerfKey::WORKER_SERVER_GET_REMOTE);
    BatchGetObjectRemoteReqPb req;
    BatchGetObjectRemoteRspPb rsp;
    std::vector<RpcMessage> payload;
    PerfPoint pointImpl(PerfKey::WORKER_SERVER_GET_REMOTE_READ);
    RETURN_IF_NOT_OK_PRINT_ERROR_MSG(serverApi->Read(req), "GetObjectRemote read error");
    pointImpl.RecordAndReset(PerfKey::WORKER_SERVER_GET_REMOTE_IMPL);
    HostPort requestAddress;
    const std::string callerAddress =
        GetRemoteAddressFromBatchGetReq(req, requestAddress).IsOk() ? requestAddress.ToString() : "";
    const auto &firstObjectKey = req.requests_size() > 0 ? req.requests(0).object_key() : "";
    auto realRemainingTime = reqTimeoutDuration.CalcRealRemainingTime();
    VLOG(1) << AppendSrcDstForLog(
        FormatString("[Get/RemotePull] Receive, count: %d, remainingTime: %zu", req.requests_size(), realRemainingTime),
        callerAddress, FLAGS_worker_address);
    CHECK_FAIL_RETURN_STATUS(!req.packed_lease_mode() || g_ReqAk.empty() || g_ReqAk == req.access_key(),
                             K_NOT_AUTHORIZED, "Worker READ authentication identity mismatch");
    RETURN_IF_NOT_OK_PRINT_ERROR_MSG(akSkManager_->VerifySignatureAndTimestamp(req), "AK/SK failed.");
    CHECK_FAIL_RETURN_STATUS(!req.packed_lease_mode() || !akSkManager_->IsTenantAk(req.access_key()),
                             K_NOT_AUTHORIZED, "Worker READ requires a verified system key");
    RETURN_IF_NOT_OK(PrepareBatchGetObjectRemoteReq(req));
    auto config = GetServerLatencyTraceConfig();
    const bool traceEnabled = ShouldCollectLatencyTrace(config);
    if (traceEnabled) {
        Trace::Instance().AddLatencyTick(LatencyTickKey::DATA_REMOTEGET_START);
    }
    RETURN_IF_NOT_OK(BatchGetObjectRemoteImpl(req, rsp, payload));
    TryEncodeRemoteGetLatencySummary(config, traceEnabled, rsp);
    pointImpl.RecordAndReset(PerfKey::WORKER_SERVER_GET_REMOTE_WRITE);
    RETURN_IF_NOT_OK_PRINT_ERROR_MSG(serverApi->Write(rsp), "GetObjectRemote write error");
    pointImpl.RecordAndReset(PerfKey::WORKER_SERVER_GET_REMOTE_SENDPAYLOAD);
    RETURN_IF_NOT_OK_PRINT_ERROR_MSG(serverApi->SendAndTagPayload(payload, FLAGS_oc_worker_worker_direct_port > 0),
                                     "GetObjectRemote send payload error");
    pointImpl.Record();
    const auto elapsedUs = static_cast<uint64_t>(timer.ElapsedMicroSecond());
    const double elapsedMs = static_cast<double>(elapsedUs) / US_PER_MS;
    SLOW_LOG_IF_OR_VLOG(
        INFO, config.processSlowerThanUs > 0 && elapsedUs >= config.processSlowerThanUs, 1,
        AppendSrcDstForLog(
            FormatString("[Get/RemotePull] finish, count: %d, firstObjectKey: %s, payload size: %zu, start "
                         "remainingTime: %zu, cost: %.3fms",
                         req.requests_size(), firstObjectKey, payload.size(), realRemainingTime, elapsedMs),
            callerAddress, FLAGS_worker_address));
    point.Record();
    return Status::OK();
}

Status WorkerWorkerOCServiceImpl::PrepareBatchGetObjectRemoteReq(BatchGetObjectRemoteReqPb &req)
{
    CHECK_FAIL_RETURN_STATUS(req.requests_size() > 0, K_INVALID, "BatchGetObjectRemote request is empty");
    auto *singleReq = req.mutable_requests(0);
    *(singleReq->mutable_urma_instance_id()) = req.urma_instance_id();
    return CheckConnectionStable(*singleReq);
}

#ifdef USE_URMA
static Status WritePackedRails(const RemoteSegInfo &target, const std::vector<LocalSgeInfo> &spans,
                               const packed::GatherLimits &limits, uint64_t bytes, uint32_t count,
                               const std::shared_ptr<void> &guard, BatchGetObjectRemoteRspPb &rsp, size_t &posts,
                               bool &pending)
{
    auto &manager = UrmaManager::Instance();
    const auto peer = HostPort(target.host, target.port).ToString();
    const auto threshold = FLAGS_hisparse_packed_stripe_bytes;
    static std::atomic<uint32_t> next{ 0 };
    const auto first = bytes < threshold ? next.fetch_add(1, std::memory_order_relaxed) % count : 0;
    packed::RailPlans plans;
    RETURN_IF_NOT_OK(packed::PlanRails(spans, limits, bytes, count, threshold, first, plans));
    for (size_t i = 0; i < count; ++i) {
        if (plans[i].bytes) {
            RETURN_IF_NOT_OK(manager.PackedRail(i).CheckUrmaConnectionStable(peer, *target.packedInstance));
        }
    }

    auto submit = [&](size_t i, const packed::RailPost &batch, std::vector<uint64_t> &keys) {
        auto &rail = manager.PackedRail(i);
        auto remote = target;
        remote.segOffset += batch.offset;
        ++posts;
        auto rc = rail.UrmaGatherWrite(remote, batch.spans, false, keys, guard);
        if (rc.IsError() && !keys.empty()) {
            // Partial post cleanup already waited for this rail. Never consume its keys twice.
            pending = true;
            keys.clear();
        }
        VLOG(1) << "HiSparse packed post rail=" << i << " offset=" << batch.offset << " spans=" << batch.spans.size()
                << " wrs=" << keys.size() << " status=" << static_cast<int>(rc.GetCode());
        return rc;
    };
    auto drain = [&](size_t i, std::vector<uint64_t> &keys) {
        auto rc = manager.PackedRail(i).WaitGather(keys, guard);
        pending |= !keys.empty();
        return rc;
    };
    RETURN_IF_NOT_OK(packed::SubmitRailWaves(plans, submit, drain));
    for (size_t i = 0; i < count; ++i) {
        rsp.add_packed_rail_bytes(plans[i].bytes);
        VLOG(1) << "HiSparse packed completed rail=" << i << " bytes=" << plans[i].bytes
                << " posts=" << plans[i].posts.size() << " threshold=" << threshold;
    }
    return Status::OK();
}
#endif

Status WorkerWorkerOCServiceImpl::ReadPackedSources(const BatchGetObjectRemoteReqPb &req,
                                                    BatchGetObjectRemoteRspPb &rsp, std::vector<RpcMessage> &payload,
                                                    bool &pending)
{
    if (req.packed_lease_mode()) {
        return ManagePackedLeases(req, rsp);
    }
    std::vector<packed::Group> groups;
    RETURN_IF_NOT_OK(packed::Validate(req.requests_size(), req.read_interval_counts(), req.interval_offsets(),
                                      req.interval_sizes(), [&](int i) -> const std::string & {
                                          return req.requests(i).object_key();
                                      }, groups));
    const bool dma = req.requests(0).has_urma_info();
    CHECK_FAIL_RETURN_STATUS(!req.packed_rail_count() || (dma && req.packed_rail_count() > 1
                                 && req.packed_rail_count() <= MAX_PACKED_RAILS && !req.urma_instance_id().empty()),
                             K_INVALID, "Invalid packed rail request");
    const bool tracing = VLOG_IS_ON(1);
    Timer packedTimer;
    using Sources = std::vector<packed::Source>;
    CHECK_FAIL_RETURN_STATUS(req.comm_id().empty() && (!dma || (IsUrmaEnabled() && !packed::Fence<Sources>::Closed())),
                             K_INVALID, "Unsupported packed read transport");
    auto pinned = std::make_shared<Sources>(groups.size());
    for (int i = 0; i < req.requests_size(); ++i) {
        const auto &item = req.requests(i);
        CHECK_FAIL_RETURN_STATUS(item.version() && item.data_size() == groups[i].objectSize
                                     && item.read_offset() == item.data_size() && item.read_size() == groups[i].bytes
                                     && item.comm_id().empty() && !item.has_ucp_info() && (!i || !item.has_urma_info()),
                                 K_INVALID, "Invalid packed source request");
        RETURN_IF_NOT_OK(packed::Pin(*ocClientWorkerSvc_->objectTable_, item.object_key(), groups[i], item.version(),
                                     WorkerOcServiceCrudCommonApi::ShmEnable(), (*pinned)[i]));
    }
    auto pinUs = tracing ? packedTimer.ElapsedMicroSecond() : 0;
    rsp.mutable_responses()->Reserve(req.requests_size());
    if (!dma) {
        payload.reserve(groups.size());
    }
    std::vector<LocalSgeInfo> spans;
    packed::GatherLimits limits{ FLAGS_hisparse_packed_sge, FLAGS_hisparse_packed_chain, FLAGS_hisparse_packed_merge, 0 };
    if (dma) {
#ifdef USE_URMA
        auto &manager = UrmaManager::Instance();
        CHECK_FAIL_RETURN_STATUS(!req.packed_rail_count() || req.packed_rail_count() == manager.PackedRailCount(),
                                 K_NOT_SUPPORTED, "Packed peer requested a different number of devices");
        limits.wrBytes = std::min<uint64_t>(manager.MaxGatherWriteBytes(), UINT32_MAX);
        for (uint32_t i = 1; i < req.packed_rail_count(); ++i) {
            limits.wrBytes = std::min(limits.wrBytes, manager.PackedRail(i).MaxGatherWriteBytes());
        }
#endif
        CHECK_FAIL_RETURN_STATUS(limits.Valid(), K_INVALID, "Invalid packed gather limits");
        spans.reserve(req.interval_sizes_size());
    }
    for (int i = 0; i < req.requests_size(); ++i) {
        const auto &src = (*pinned)[i];
        const auto &group = groups[i];
        auto *result = rsp.add_responses();
        result->set_data_size(group.bytes);
        result->set_create_time(src.version);
        if (!dma) {
            RETURN_IF_NOT_OK(packed::Copy(src, group, req.interval_offsets(), req.interval_sizes(),
                                          payload.emplace_back()));
            result->set_data_source(DataTransferSource::DATA_IN_PAYLOAD);
            continue;
        }
        uint64_t segment;
        uint64_t length;
        auto address = reinterpret_cast<uintptr_t>(src.unit->GetPointer());
        GetSegmentInfoFromShmUnit(src.unit, address, segment, length);
        const auto chipId = NumaIdToChipId(src.unit->GetNumaId());
        for (int j = group.first; j < group.first + group.count; ++j) {
            packed::AppendGatherSpan(spans, { segment, length, address, req.interval_offsets(j), req.interval_sizes(j),
                                              src.meta, chipId },
                                     j != group.first && limits.merge == packed::GatherLimits::FOLD_ADJACENT);
        }
        result->set_data_source(DataTransferSource::DATA_ALREADY_TRANSFERRED);
    }
    auto planUs = tracing ? packedTimer.ElapsedMicroSecond() : 0;
    size_t posts = 0;
    if (dma) {
        const auto &target = req.requests(0).urma_info();
        RemoteSegInfo remote{ target.seg_va(), target.seg_data_offset(), target.request_address().host(),
                              target.request_address().port(),
                              target.has_chip_id() ? static_cast<uint8_t>(target.chip_id()) : INVALID_CHIP_ID };
        uint64_t end = remote.segOffset;
        for (const auto &span : spans) {
            CHECK_FAIL_RETURN_STATUS(end <= UINT64_MAX - remote.segAddr
                                         && span.writeSize <= UINT64_MAX - remote.segAddr - end,
                                     K_INVALID, "Packed target overflow");
            end += span.writeSize;
        }
        remote.packedSgeLimit = static_cast<uint8_t>(limits.sge);
        remote.packedLegacyFold = limits.merge == packed::GatherLimits::LEGACY;
        if (req.packed_rail_count()) {
#ifdef USE_URMA
            remote.packedInstance = &req.urma_instance_id();
            auto rc = WritePackedRails(remote, spans, limits, end - remote.segOffset, req.packed_rail_count(),
                                       pinned, rsp, posts, pending);
            if (pending) {
                packed::Fence<Sources>::Hold(std::move(pinned));
                RETURN_STATUS(K_URMA_WAIT_TIMEOUT, "Packed rail completion unconfirmed");
            }
            RETURN_IF_NOT_OK(rc);
#else
            RETURN_STATUS(K_NOT_SUPPORTED, "Packed rails require URMA");
#endif
        } else {
            std::vector<uint64_t> events;
            auto submit = [&](const std::vector<LocalSgeInfo> &batch) -> Status {
                auto rc = UrmaGatherWrite(remote, batch, true, events, pinned);
                // Blocking WaitGather leaves only unconfirmed events in this vector.
                pending = rc.IsError() && !events.empty();
                if (pending) {
                    packed::Fence<Sources>::Hold(std::move(pinned));
                    RETURN_STATUS(K_URMA_WAIT_TIMEOUT, "Packed write completion unconfirmed");
                }
                RETURN_IF_NOT_OK(rc);
                for (const auto &span : batch) {
                    remote.segOffset += span.writeSize;
                }
                ++posts;
                return Status::OK();
            };
            RETURN_IF_NOT_OK(packed::SubmitGatherBatches(spans, limits, end - remote.segOffset, submit));
        }
    }
    rsp.set_read_interval_version(packed::VERSION);
    VLOG(1) << "HiSparse packed source keys=" << groups.size() << " intervals=" << req.interval_sizes_size()
            << " dma=" << dma << " pin_us=" << pinUs << " copy_or_plan_us=" << planUs - pinUs
            << " post_wait_us=" << (dma ? packedTimer.ElapsedMicroSecond() - planUs : 0)
            << " gather_spans=" << spans.size() << " gather_posts=" << posts << " sge_limit=" << limits.sge
            << " chain_limit=" << limits.chain << " merge=" << limits.merge;
    return Status::OK();
}

Status WorkerWorkerOCServiceImpl::BatchGetObjectRemoteImpl(BatchGetObjectRemoteReqPb &req,
                                                           BatchGetObjectRemoteRspPb &rsp,
                                                           std::vector<RpcMessage> &payload)
{
    if (req.read_interval_counts_size() || req.packed_lease_mode()) {
        bool pending = false;
        auto rc = ReadPackedSources(req, rsp, payload, pending);
        if (rc.IsOk() || pending) {
            return rc;
        }
        // The acknowledged error certifies that no DMA can still reach the target.
        payload.clear();
        rsp.Clear();
        rsp.set_read_interval_version(packed::VERSION);
        VLOG(1) << "HiSparse packed rejected code=" << static_cast<int>(rc.GetCode());
        auto *error = rsp.add_responses()->mutable_error();
        error->set_error_code(rc.GetCode());
        error->set_error_msg(rc.GetMsg());
        return Status::OK();
    }
    PerfPoint point(PerfKey::WORKER_SERVER_BATCH_GET_REMOTE);
    std::vector<ParallelRes> parallelRes;
    if (req.requests_size() > FLAGS_oc_worker_worker_parallel_min && IsFastTransportEnabled()) {
        RETURN_IF_NOT_OK(ParallelBatchGetObject(req, rsp, parallelRes));
    } else {
        uint32_t parallelSize = 1;
        parallelRes.resize(parallelSize);
        PerfPoint loopPoint(PerfKey::WORKER_SERVER_BATCH_GET_REMOTE_IMPL_LOOP_SERIAL);
        BatchRh2dContext batchRh2dContext;
        if (req.requests_size() > 0) {
            auto *firstReq = req.mutable_requests(0);
            *(firstReq->mutable_comm_id()) = req.comm_id();
            RETURN_IF_NOT_OK(PrepareBatchRh2dContext(*firstReq, batchRh2dContext));
        }
        for (int i = 0; i < req.requests_size(); i++) {
            auto *subReq = req.mutable_requests(i);
            *(subReq->mutable_comm_id()) = req.comm_id();
            (void)GetObjectRemoteBatchWrite(parallelSize - 1, *subReq, rsp, parallelRes, nullptr, &batchRh2dContext);
        }
        loopPoint.Record();
    }

    return MergeParallelBatchGetResult(req, parallelRes, rsp, payload);
}

Status WorkerWorkerOCServiceImpl::MergeParallelBatchGetResult(const BatchGetObjectRemoteReqPb &req,
                                                              std::vector<ParallelRes> &parallelRes,
                                                              BatchGetObjectRemoteRspPb &rsp,
                                                              std::vector<RpcMessage> &payload)
{
    uint64_t index = 0;
    for (auto &loc : parallelRes) {
        for (auto &resp : loc.respPbs) {
            rsp.add_responses()->Swap(&resp);
        }

        for (size_t kpIndex = 0; kpIndex < loc.kps.size(); ++kpIndex) {
            auto &kp = loc.kps[kpIndex];
            Status fallbackStatus = kpIndex < loc.fallbackStatuses.size() ? loc.fallbackStatuses[kpIndex] : Status();
            const bool isSingleBatchKp = (loc.kps.size() == 1 && loc.respPbs.size() > 1);
            const uint64_t coveredRespNum = isSingleBatchKp ? static_cast<uint64_t>(loc.respPbs.size()) : 1;
            if (kp.second.first.empty() && fallbackStatus.IsError()) {
                LOG(WARNING) << "Worker-to-worker TCP fallback payload rejected: " << fallbackStatus.ToString();
                SetBatchGetError(rsp, index, coveredRespNum, fallbackStatus);
                index += coveredRespNum;
                continue;
            }
            const bool singleFallback = kp.second.first.empty() && !kp.second.second.empty();
            if (singleFallback) {
                MovePayload(kp.second.second, payload);
                index++;
                continue;
            }

            const bool batchFallback = kp.second.first.empty() && kp.second.second.empty();
            if (batchFallback) {
                MovePayload(loc.fallbackPayloads, payload);
                index += coveredRespNum;
                continue;
            }

            RETURN_IF_NOT_OK(
                WaitFastTransportAndFallback(req, loc, kp, rsp, payload, index, coveredRespNum, fallbackStatus));
        }

        loc.kps.clear();
        loc.fallbackPayloads.clear();
        loc.fallbackStatuses.clear();
    }
    return Status::OK();
}

Status WorkerWorkerOCServiceImpl::ApplyTransportFallback(BatchGetObjectRemoteRspPb &rsp, uint64_t first,
                                                        uint64_t count, const Status &transportStatus,
                                                        const Status &fallbackStatus, std::vector<RpcMessage> &prepared,
                                                        std::vector<RpcMessage> &payload)
{
    if (!FLAGS_enable_transport_fallback || fallbackStatus.IsError() || prepared.empty()) {
        auto error = fallbackStatus.IsError() ? fallbackStatus : transportStatus;
        if (fallbackStatus.IsError()) {
            error.AppendMsg(transportStatus.GetMsg());
        }
        SetBatchGetError(rsp, first, count, error);
        return error;
    }
    MovePayload(prepared, payload);
    prepared.clear();
    for (uint64_t i = 0; i < count; ++i) {
        rsp.mutable_responses()->at(first + i).set_data_source(DataTransferSource::DATA_IN_PAYLOAD);
    }
    return Status::OK();
}

Status WorkerWorkerOCServiceImpl::WaitFastTransportAndFallback(
    const BatchGetObjectRemoteReqPb &req, ParallelRes &loc,
    std::pair<uint64_t, std::pair<std::vector<uint64_t>, std::vector<RpcMessage>>> &kp, BatchGetObjectRemoteRspPb &rsp,
    std::vector<RpcMessage> &payload, uint64_t &index, uint64_t coveredRespNum, const Status &fallbackStatus)
{
    auto remainingTime = []() { return reqTimeoutDuration.CalcRemainingTime(); };
    const auto srcAddress = localAddress_.ToString();
    bool replayed = false;
    auto errorHandler = [&](Status &status) {
        if (replayed) {
            return Status::OK();
        }
        auto &prepared = kp.second.second.empty() ? loc.fallbackPayloads : kp.second.second;
        auto rc = ApplyTransportFallback(rsp, index, coveredRespNum, status, fallbackStatus, prepared, payload);
        replayed = rc.IsOk();
        HostPort requestAddress;
        LOG_IF_ERROR(GetRemoteAddressFromBatchGetReq(req, requestAddress), "GetRemoteAddressFromBatchGetReq failed");
        LOG(WARNING) << "Worker-to-worker TCP fallback, src=" << srcAddress << ", target=" << requestAddress.ToString()
                     << ", transport=" << status.ToString() << ", fallback=" << rc.ToString();
        return rc;
    };

#ifdef USE_URMA
    if (loc.urmaGatherSource != nullptr) {
        auto rc = UrmaManager::Instance().WaitGather(kp.second.first, loc.urmaGatherSource);
        if (kp.second.first.empty()) {
            loc.fallbackPayloads = std::move(loc.urmaGatherSource->fallbackPayloads);
            if (rc.IsError()) {
                (void)errorHandler(rc);
            }
        } else {
            SetBatchGetError(rsp, index, coveredRespNum, rc);
        }
        loc.urmaGatherSource.reset();
        index += coveredRespNum;
        return Status::OK();
    }
#endif
    (void)WaitFastTransportEvent(kp.second.first, remainingTime, errorHandler);
    index += coveredRespNum;
    return Status::OK();
}

Status WorkerWorkerOCServiceImpl::ParallelBatchGetObject(BatchGetObjectRemoteReqPb &req, BatchGetObjectRemoteRspPb &rsp,
                                                         std::vector<ParallelRes> &parallelRes)
{
    tbb::task_arena limited;
    if (FLAGS_oc_worker_worker_parallel_nums > 0) {
        limited.initialize(FLAGS_oc_worker_worker_parallel_nums);
    }

    AggregateInfo info;
    CHECK_FAIL_RETURN_STATUS(PrepareAggregateMemory(req, info), K_RUNTIME_ERROR, "Prepare Memory failed");
    uint64_t parallelSize = info.canBatchHandler ? info.batchReqSize.size() : req.requests_size();

    parallelRes.resize(parallelSize);
    limited.execute([&] {
        tbb::parallel_for(tbb::blocked_range<uint64_t>(0, parallelSize), [&](const tbb::blocked_range<uint64_t> &r) {
            PerfPoint totalTime(PerfKey::WORKER_PARALLEL_BATCH_ASYNC_SEND);
            for (uint64_t i = r.begin(); i != r.end(); ++i) {
                uint64_t startPos = info.canBatchHandler ? info.batchStartIndex[i] : i;
                uint64_t endPos = info.canBatchHandler ? startPos + info.batchReqSize[i] : startPos + 1;
                std::shared_ptr<AggregateMemory> batchPtr = nullptr;
                if (info.canBatchHandler) {
                    batchPtr = std::make_shared<AggregateMemory>();
                    batchPtr->localSgeInfos.reserve(endPos - startPos);
                }
                BatchRh2dContext batchRh2dContext;
                auto *firstReq = req.mutable_requests(startPos);
                *(firstReq->mutable_comm_id()) = req.comm_id();
                LOG_IF_ERROR(PrepareBatchRh2dContext(*firstReq, batchRh2dContext), "PrepareBatchRh2dContext failed");
                PerfPoint loopPoint(PerfKey::WORKER_SERVER_BATCH_GET_REMOTE_IMPL_LOOP_PARALLEL);
                for (uint64_t j = startPos; j < endPos; ++j) {
                    auto *subReq = req.mutable_requests(j);
                    *(subReq->mutable_comm_id()) = req.comm_id();
                    GetObjectRemoteBatchWrite(i, *subReq, rsp, parallelRes, batchPtr, &batchRh2dContext);
                }
                loopPoint.Record();
                PerfPoint pDo(PerfKey::URMA_GATHER_WRITE_DO);
                LOG_IF_ERROR(GatherWrite(i, info, batchPtr, parallelRes, req), "gather write error!");
            }
        });
    });

    return Status::OK();
}

Status WorkerWorkerOCServiceImpl::NotifyRemoteGet(const NotifyRemoteGetReqPb &req, NotifyRemoteGetRspPb &rsp)
{
    ScopedRequestContext ctx;
    LOG(INFO) << FormatString("NotifyRemoteGet request, object size: %d", req.object_keys_size());
    RETURN_IF_NOT_OK_PRINT_ERROR_MSG(ocClientWorkerSvc_->NotifyRemoteGet(req, rsp), "NotifyRemoteGet failed");
    LOG(INFO) << "NotifyRemoteGet success";
    return Status::OK();
}
}  // namespace object_cache
}  // namespace datasystem
