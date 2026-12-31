/**
 * Copyright (c) Huawei Technologies Co., Ltd. 2025. All rights reserved.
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
 * Description: Urma manager for urma context, jfce, jfs, jfr, jfc queues, etc.
 */
#include "datasystem/common/rdma/urma_manager.h"
#include "datasystem/common/rdma/native_read_wr.h"
#include "datasystem/common/rdma/native_write_policy.h"
#include "datasystem/common/shared_memory/mmap/explicit_huge_page.h"
#include "datasystem/common/shared_memory/mmap/transport_page_audit.h"
#include "datasystem/common/shared_memory/mmap/transport_numa.h"

#include <sys/mman.h>
#include <ub/umdk/urma/urma_opcode.h>
#include <algorithm>
#include <chrono>
#include <cstdint>
#include <limits>
#include <unordered_map>
#include <vector>
#include <unistd.h>

#include "datasystem/common/constants.h"
#include "datasystem/common/flags/flags.h"
#include "datasystem/common/inject/inject_point.h"
#include "datasystem/common/log/log.h"
#include "datasystem/common/log/latency_phase.h"
#include "datasystem/common/metrics/kv_metrics.h"
#include "datasystem/common/perf/perf_manager.h"
#include "datasystem/common/rdma/fast_transport_base.h"
#include "datasystem/common/rdma/urma_dlopen_util.h"
#include "datasystem/common/rpc/rpc_constants.h"
#include "datasystem/common/rpc/rpc_stub_cache_mgr.h"
#include "datasystem/common/flags/common_flags.h"
#include "datasystem/common/util/numa_util.h"
#include "datasystem/common/util/raii.h"
#include "datasystem/common/util/status_helper.h"
#include "datasystem/common/util/request_context.h"
#include "datasystem/common/util/thread_local.h"
#include "datasystem/common/util/uri.h"
#include "datasystem/common/util/uuid_generator.h"
#include "datasystem/common/util/wait_post.h"
#include "datasystem/utils/status.h"

#include "datasystem/common/os_transport_pipeline/os_transport_pipeline_worker_api.h"

DS_DECLARE_uint32(urma_poll_size);
DS_DECLARE_uint32(urma_connection_size);
DS_DECLARE_bool(urma_event_mode);
DS_DECLARE_bool(enable_urma_perf);

namespace datasystem {
namespace {
constexpr uint32_t K_URMA_WARNING_LOG_EVERY_N = 100;
constexpr uint32_t K_URMA_ERROR_LOG_EVERY_N = 100;
constexpr uint32_t URMA_LOG_LIMIT_MS = 1;
constexpr uint32_t URMA_LOG_LIMIT_US = 250;
constexpr uint32_t URMA_WRITE_VLOG0_LIMIT_US = 200;
constexpr const char *RECV_JETTY_KEY_PREFIX = "recv:";
constexpr const char *URMA_ELAPSED_TOTAL_SUGGEST =
    "check whether URMA_ELAPSED_THREAD_SHED/URMA_ELAPSED_POLL_JFC/URMA_ELAPSED_NOTIFY logs appear in the "
    "same time window; if none appear, check URMA and UDMA";
constexpr const char *URMA_ELAPSED_THREAD_SCHED_SUGGEST = "check OS scheduling overhead";
constexpr const char *URMA_ELAPSED_POLL_JFC_SUGGEST = "check URMA";
constexpr const char *URMA_ELAPSED_NOTIFY_SUGGEST = "check OS scheduling overhead";
constexpr const char *URMA_ERROR_SUGGEST = "check URMA";

enum class UrmaErrorHandlePolicy {
    DEFAULT,  // just report error
    RECREATE_JETTY,
};

UrmaErrorHandlePolicy GetUrmaErrorHandlePolicy(int statusCode)
{
    static std::unordered_map<int, UrmaErrorHandlePolicy> urmaErrorHandlePolicyTable = {
        { 9, UrmaErrorHandlePolicy::RECREATE_JETTY },
    };

    const auto iter = urmaErrorHandlePolicyTable.find(statusCode);
    if (iter == urmaErrorHandlePolicyTable.end()) {
        return UrmaErrorHandlePolicy::DEFAULT;
    }
    return iter->second;
}
Status BuildRemoteJetty(const UrmaJfrInfo &info, urma_rjetty_t &remoteJetty)
{
    urma_eid_t eid{};
    RETURN_IF_NOT_OK(UrmaManager::StrToEid(info.eid, eid));
    remoteJetty.jetty_id.eid = eid;
    remoteJetty.jetty_id.uasid = info.uasid;
    remoteJetty.jetty_id.id = info.jfrId;
    remoteJetty.trans_mode = URMA_TM_RM;
    remoteJetty.type = URMA_JETTY;
    remoteJetty.tp_type = URMA_CTP;
    remoteJetty.flag.value = 0;
    return Status::OK();
}

std::string BuildLocalJettyKey(const std::string &connectionKey, JettyType jettyType)
{
    if (jettyType == JettyType::SEND) {
        return connectionKey;
    }
    return std::string(RECV_JETTY_KEY_PREFIX) + connectionKey;
}
}  // namespace

constexpr uint64_t MAX_STUB_CACHE_NUM = 2048;
constexpr uint64_t DEFAULT_TRANSPORT_MEM_SIZE = 256UL * 1024UL * 1024UL;
constexpr uint64_t MAX_TRANSPORT_MEM_SIZE = 2UL * 1024UL * 1024UL * 1024UL;

bool UrmaManager::clientMode_ = false;
std::atomic<uint64_t> UrmaManager::ubTransportMemSize_(DEFAULT_TRANSPORT_MEM_SIZE);
UrmaManager &UrmaManager::Instance()
{
    static UrmaManager manager;
    return manager;
}

UrmaManager::UrmaManager()
{
    VLOG(RPC_LOG_LEVEL) << "UrmaManager::UrmaManager()";
    nativeEventMode_ = GetUint32FromEnv("DS_NATIVE_READ_EVENTS", 0);
    nativeChainRoutes_ = GetUint32FromEnv("DS_NATIVE_READ_CHAIN_ROUTES", 0);
    nativeCqFold_ = GetUint32FromEnv("DS_NATIVE_READ_CQ_FOLD", 0);
    nativeGroupBlock_ = GetUint32FromEnv("DS_NATIVE_READ_GROUP_BLOCK", 0);
    nativeWaitSpinUs_ = GetUint32FromEnv("DS_NATIVE_READ_WAIT_SPIN_US", 0);
    nativeWrMetrics_ = GetUint32FromEnv("DS_NATIVE_READ_WR_METRICS", 1);
    nativeBatchMetrics_ = GetUint32FromEnv("DS_NATIVE_READ_BATCH_METRICS", 0);
    if (nativeCqFold_ || nativeGroupBlock_) {
        LOG(INFO) << "[URMA_NATIVE_READ_GROUPS] cq_fold=" << nativeCqFold_ << " group_block=" << nativeGroupBlock_;
    }
    if (nativeEventMode_ == 2) {
        nativeSlots_ = std::make_unique<urma_read::DirectEvents<UrmaEvent>>();
    } else if (nativeEventMode_ == 3) {
        nativeRoutes_ = std::make_unique<NativeRoutes>(nativeChainRoutes_ == 1);
    }
    // Zero the whole flag word before setting individual bitfields.
    // Setting only .bs.xxx members leaves uninitialized bits in the rest of the
    // word (other bitfields / padding / reserved), which become heap garbage
    // under bazel -O2 and can cause URMA driver crashes. Same pattern as Issue #12.
    registerSegmentFlag_.value = 0;
    importSegmentFlag_.value = 0;
    registerSegmentFlag_.bs.token_policy = URMA_TOKEN_PLAIN_TEXT;
    registerSegmentFlag_.bs.token_id_valid = URMA_TOKEN_ID_INVALID;
    LOG(INFO) << "registerSegmentFlag_.token_id_valid=" << URMA_TOKEN_ID_INVALID;
    registerSegmentFlag_.bs.cacheable = URMA_NON_CACHEABLE;
    registerSegmentFlag_.bs.reserved = 0;

    importSegmentFlag_.bs.cacheable = URMA_NON_CACHEABLE;
    importSegmentFlag_.bs.mapping = URMA_SEG_NOMAP;
    importSegmentFlag_.bs.reserved = 0;

    registerSegmentFlag_.bs.access = URMA_ACCESS_READ | URMA_ACCESS_WRITE | URMA_ACCESS_ATOMIC;
    importSegmentFlag_.bs.access = URMA_ACCESS_READ | URMA_ACCESS_WRITE | URMA_ACCESS_ATOMIC;
    localSegmentMap_ = std::make_unique<UrmaLocalSegmentMap>();
    urmaResource_ = std::make_unique<UrmaResource>();
}

UrmaManager::~UrmaManager()
{
    Stop();
    packedRails_.clear();
    if (!packedSecondary_) {
        OsXprtPipln::UnInitOsPiplnRH2DEnv();
    }
    VLOG(RPC_LOG_LEVEL) << "UrmaManager::~UrmaManager()";
    retainedReadConnections_.clear();
    urmaConnectionMap_.clear();
    localJettyMap_.clear();
    {
        std::lock_guard<std::mutex> lock(clientIdMutex_);
        clientIdMapping_.clear();
    }
    localSegmentMap_.reset();
    if (urmaResource_ != nullptr) {
        urmaResource_->Clear();
    }
    tbbEventMap_.clear();
    nativeSlots_.reset();
    nativeRoutes_.reset();
    retainedDestinations_.clear();
    if (!packedSecondary_) {
        UrmaUninit();
        urma_dlopen::Cleanup();
    }
    if (memoryBuffer_ != nullptr) {
        munmap(memoryBuffer_, ubTransportMemSize_.load());
        memoryBuffer_ = nullptr;
    }
    VLOG(RPC_LOG_LEVEL) << "UrmaManager::~UrmaManager() done";
}

Status UrmaManager::Stop()
{
    for (auto &rail : packedRails_) {
        rail->Stop();
    }
    serverStop_ = true;
    if (pollControl_.config.idleUs) {
        pollControl_.doorbell.Kick();
        for (auto &poll : extraPollers_) {
            poll->doorbell.Kick();
        }
    }
    if (perfThread_ && perfThread_->joinable()) {
        LOG(INFO) << "Waiting for Perf thread to exit";
        perfThread_->join();
        perfThread_.reset();
    }
    if (serverEventThread_ && serverEventThread_->joinable()) {
        LOG(INFO) << "Waiting for Event thread to exit";
        serverEventThread_->join();
        serverEventThread_.reset();
    }
    for (auto &poll : extraPollers_) {
        if (poll->thread && poll->thread->joinable()) {
            poll->doorbell.Kick();
            poll->thread->join();
            poll->thread.reset();
        }
    }
    aeHandler_.Stop();
    return Status::OK();
}

Status UrmaManager::GetUrmaDeviceName(std::string &urmaDeviceName, int &eidIndex)
{
    urmaDeviceName = GetStringFromEnv(ENV_UB_DEVICE_NAME.c_str(), DEFAULT_UB_DEVICE_NAME.c_str());
    eidIndex = GetInt32FromEnv(ENV_UB_DEVICE_EID.c_str(), 0);
    if (urmaDeviceName.empty()) {
        RETURN_STATUS(K_INVALID, "env DS_UB_DEV_NAME is empty");
    }
    if (!urma_read::PollOptions::Strict()) {
        RETURN_IF_NOT_OK(UrmaGetEffectiveDevice(urmaDeviceName));
    }
    LOG(INFO) << "urmaDeviceName = " << urmaDeviceName;
    return Status::OK();
}

static Status CheckPackedEid(urma_device_t *device, const PackedDevice &spec, std::string &expected)
{
    uint32_t count = 0;
    auto *list = ds_urma_get_eid_list(device, &count);
    CHECK_FAIL_RETURN_STATUS(list, K_URMA_ERROR, FormatString("Cannot enumerate EIDs for %s", spec.name));
    Raii release([list] { ds_urma_free_eid_list(list); });
    for (uint32_t i = 0; i < count; ++i) {
        if (list[i].eid_index == static_cast<uint32_t>(spec.eid)) {
            expected = UrmaManager::EidToStr(list[i].eid);
            LOG(INFO) << "[URMA_RAILS] verified device=" << spec.name << " eid_index=" << spec.eid;
            return Status::OK();
        }
    }
    RETURN_STATUS(K_INVALID, FormatString("No eid_index %d on %s (%u EIDs)", spec.eid, spec.name, count));
}

Status UrmaManager::Init(const HostPort &hostport)
{
    PerfPoint perfPoint(PerfKey::URMA_MANAGER_INIT);
    InitState expected = InitState::UNINITIALIZED;
    if (initState_.compare_exchange_strong(expected, INITIALIZED)) {
        LOG(INFO) << "UrmaManager initializing local URMA resources"
                  << (hostport.Empty() ? "" : FormatString(", hostport = %s", hostport.ToString()));
    } else {
        // Initialization is already in progress or done by other thread, just wait for it to be done.
        waitInit_.Wait();
        return initState_ == INITIALIZED ? Status::OK() : Status(K_URMA_ERROR, "UrmaManager initialization failed");
    }
    bool needRollback = true;
    Raii rollback([this, &needRollback]() {
        if (needRollback) {
            initState_ = DISABLED;
            if (serverEventThread_ || !packedRails_.empty()) {
                LOG_IF_ERROR(Stop(), "Failed to stop partially initialized URMA completion threads");
            }
        }
        waitInit_.Set();
    });
    const auto *railEnv = clientMode_ ? "DS_HISPARSE_CLIENT_UDMA_RAILS" : "DS_HISPARSE_UDMA_RAILS";
    std::string expectedEid;
    uint32_t portEids = 0;
    CHECK_FAIL_RETURN_STATUS(urma_read::Option(std::getenv("DS_URMA_PORT_EIDS"), 1, portEids)
                                 && ParsePackedDevices(GetStringFromEnv(railEnv, ""), packedDevices_, portEids != 0)
                                 && (!portEids || packedDevices_.size() > 1),
                             K_INVALID,
                             FormatString("%s expects unique physical device:eid_index pairs", railEnv));
    LOG(INFO) << "[URMA_RAILS] configuration=" << railEnv << " explicit_contexts=" << packedDevices_.size()
              << " port_eids=" << portEids;
    if (packedDevices_.empty() && urma_read::PollOptions::Strict()) {
        const auto *name = std::getenv(ENV_UB_DEVICE_NAME.c_str());
        const auto *eid = std::getenv(ENV_UB_DEVICE_EID.c_str());
        uint32_t parsed = 0;
        CHECK_FAIL_RETURN_STATUS(name && *name && eid && urma_read::Option(eid, INT32_MAX, parsed),
                                 K_INVALID, "Strict URMA requires explicit DS_UB_DEV_NAME and DS_UB_DEV_EID");
    }
    RETURN_IF_NOT_OK(UrmaInit());
    std::string urmaDeviceName;
    int eidIndex = -1;
    if (packedDevices_.empty()) {
        RETURN_IF_NOT_OK(GetUrmaDeviceName(urmaDeviceName, eidIndex));
    } else {
        urmaDeviceName = packedDevices_[0].name;
        eidIndex = packedDevices_[0].eid;
    }
    const bool isBondingDevice = urmaDeviceName.find("bonding", 0) == 0;
    urma_device_t *urmaDevice = nullptr;
    RETURN_IF_NOT_OK(UrmaGetDeviceByName(urmaDeviceName, urmaDevice));
    if (!packedDevices_.empty() || urma_read::PollOptions::Strict()) {
        CHECK_FAIL_RETURN_STATUS(urmaDeviceName == reinterpret_cast<const char *>(urmaDevice->name), K_INVALID,
                                 "URMA device name does not match requested device");
        RETURN_IF_NOT_OK(CheckPackedEid(urmaDevice, PackedDevice{ urmaDeviceName, eidIndex }, expectedEid));
    }
    if (eidIndex < 0) {
        RETURN_IF_NOT_OK(GetEidIndex(urmaDevice, eidIndex));
    }
    if (FLAGS_urma_connection_size != 0) {
        LOG(WARNING) << "Flag urma_connection_size is deprecated and ignored. "
                     << "JFS/JFR are now created per-connection.";
    }
    OsXprtPipln::SetIsClientMode(clientMode_);
    RETURN_IF_NOT_OK(urmaResource_->Init(urmaDevice, eidIndex, isBondingDevice));
    RETURN_IF_NOT_OK(InitLocalUrmaInfo(hostport));
    CHECK_FAIL_RETURN_STATUS(expectedEid.empty() || expectedEid == localUrmaInfo_.eid, K_INVALID,
                             "Primary URMA context EID differs from requested index");
    CHECK_FAIL_RETURN_STATUS(pollControl_.config.Configure(urmaResource_->IsBonding(), IsEventModeEnabled(),
                                                          0, std::max<size_t>(1, packedDevices_.size())),
                             K_INVALID, "Invalid URMA poll, affinity, completion or bonding configuration");
    RETURN_IF_NOT_OK(InitPackedRails(hostport));
    LOG(INFO) << "[URMA_RAILS] initialized logical_devices=" << PackedRailCount()
              << " bonding=" << urmaResource_->IsBonding() << " explicit_devices=" << packedDevices_.size();
    jfcNeedsRearm_ = false;
    serverStop_ = false;
    RETURN_IF_NOT_OK(StartCompletionPollers(std::max<size_t>(1, packedDevices_.size())));
    aeHandler_.Init(urmaResource_.get());
    aeHandler_.Start(serverStop_);

    // For client mode, we need to initialize extra memory buffer pool.
    if (UrmaManager::clientMode_) {
        clientId_ = GetStringUuid();
        RETURN_IF_NOT_OK(InitMemoryBufferPool());
        RETURN_IF_NOT_OK(RpcStubCacheMgr::Instance().Init(MAX_STUB_CACHE_NUM, hostport));
    }
    if (FLAGS_enable_urma_perf) {
        perfThread_ = std::make_unique<std::thread>(&UrmaManager::PerfThreadMain, this);
    }
    needRollback = false;
    return Status::OK();
}

static Status ParseEnvUint64(const std::string &envName, uint64_t &outVal)
{
    auto strValue = std::getenv(envName.c_str());
    RETURN_OK_IF_TRUE(strValue == nullptr);

    try {
        uint64_t ret = StrToUnsignedLong(strValue);
        if (ret == 0) {
            throw std::out_of_range("Value should not be zero.");
        }
        outVal = ret;
    } catch (std::logic_error &e) {
        RETURN_STATUS(StatusCode::K_RUNTIME_ERROR,
                      FormatString("Env %s value %s parse to number failed: %s", envName, strValue, e.what()));
    }
    return Status::OK();
}

Status UrmaManager::InitPackedRails(const HostPort &address)
{
    if (packedDevices_.empty()) {
        return Status::OK();
    }
    LOG(INFO) << "Packed UDMA rail=0 device=" << packedDevices_[0].name << " eid_index=" << packedDevices_[0].eid;
    for (size_t i = 1; i < packedDevices_.size(); ++i) {
        const auto &spec = packedDevices_[i];
        std::unique_ptr<UrmaManager> rail(new UrmaManager());
        rail->packedSecondary_ = true;
        rail->urmaResource_->SetPackedSecondary();
        urma_device_t *device = nullptr;
        RETURN_IF_NOT_OK(UrmaGetDeviceByName(spec.name, device));
        CHECK_FAIL_RETURN_STATUS(spec.name == reinterpret_cast<const char *>(device->name), K_INVALID,
                                 "Secondary rail device name mismatch");
        std::string expectedEid;
        RETURN_IF_NOT_OK(CheckPackedEid(device, spec, expectedEid));
        rail->pollControl_.index = i;
        CHECK_FAIL_RETURN_STATUS(rail->pollControl_.config.Configure(false, IsEventModeEnabled(), i, packedDevices_.size()),
                                 K_INVALID, "Invalid secondary URMA poll configuration");
        RETURN_IF_NOT_OK(rail->urmaResource_->Init(device, spec.eid, false));
        RETURN_IF_NOT_OK(rail->InitLocalUrmaInfo(address));
        CHECK_FAIL_RETURN_STATUS(expectedEid == rail->localUrmaInfo_.eid, K_INVALID,
                                 "Secondary URMA context EID differs from requested index");
        rail->localUrmaInfo_.uniqueInstanceId = localUrmaInfo_.uniqueInstanceId;
        for (uint32_t j = 0; j < PackedRailCount(); ++j) {
            CHECK_FAIL_RETURN_STATUS(PackedRail(j).localUrmaInfo_.eid != rail->localUrmaInfo_.eid,
                                     K_INVALID, "Packed UDMA rails have duplicate EIDs");
        }
        rail->initState_ = INITIALIZED;
        rail->waitInit_.Set();
        RETURN_IF_NOT_OK(rail->StartCompletionPollers(packedDevices_.size()));
        rail->aeHandler_.Init(rail->urmaResource_.get());
        rail->aeHandler_.Start(rail->serverStop_);
        packedRails_.emplace_back(std::move(rail));
        LOG(INFO) << "Packed UDMA rail=" << i << " device=" << spec.name << " eid_index=" << spec.eid;
    }
    return Status::OK();
}

Status UrmaManager::AddPackedHandshakes(const std::string &peer, UrmaHandshakeReqPb &req)
{
    if (packedRails_.empty() || (!req.client_id().empty() && req.client_entity_id().empty())) {
        return Status::OK();
    }
    for (const auto &rail : packedRails_) {
        auto info = rail->localUrmaInfo_;
        RETURN_IF_NOT_OK(rail->GetOrCreateLocalJetty(peer, info.jfrId, JettyType::RECV));
        auto &extra = *req.add_packed_rails();
        info.ToProto(extra);
        if (!req.client_id().empty()) {
            extra.set_client_id(req.client_id());
            extra.set_client_entity_id(req.client_entity_id());
        }
        RETURN_IF_NOT_OK(rail->GetSegmentInfo(extra));
    }
    return Status::OK();
}

Status UrmaManager::ExchangePackedHandshakes(const UrmaHandshakeReqPb &req, UrmaHandshakeRspPb &rsp)
{
    if (!req.packed_rails_size()) {
        return ExchangeJfr(req, rsp);
    }
    CHECK_FAIL_RETURN_STATUS(ValidPackedPeers(req, PackedRailCount(), true), K_INVALID, "Invalid packed peer handshake");
    std::vector<UrmaHandshakeRspPb> replies(packedRails_.size());
    for (size_t i = 0; i < packedRails_.size(); ++i) {
        RETURN_IF_NOT_OK(packedRails_[i]->ExchangeJfr(req.packed_rails(i), replies[i]));
        CHECK_FAIL_RETURN_STATUS(replies[i].has_hand_shake(), K_INVALID, "Missing secondary handshake");
    }
    RETURN_IF_NOT_OK(ExchangeJfr(req, rsp));
    for (auto &reply : replies) {
        rsp.mutable_hand_shake()->add_packed_rails()->Swap(reply.mutable_hand_shake());
    }
    LOG(INFO) << "[URMA_RAILS] handshake logical_devices=" << PackedRailCount()
              << " client=" << !req.client_id().empty();
    return Status::OK();
}

Status UrmaManager::FinalizePackedHandshakes(const UrmaHandshakeRspPb &rsp)
{
    const auto &peer = rsp.hand_shake();
    CHECK_FAIL_RETURN_STATUS(ValidPackedPeers(peer, PackedRailCount()), K_NOT_SUPPORTED,
                             "Peer did not negotiate all packed UDMA rails");
    for (size_t i = 0; i < packedRails_.size(); ++i) {
        UrmaHandshakeRspPb extra;
        extra.mutable_hand_shake()->CopyFrom(peer.packed_rails(i));
        RETURN_IF_NOT_OK(packedRails_[i]->FinalizeOutboundConnection(extra));
    }
    return FinalizeOutboundConnection(rsp);
}

Status UrmaManager::InitMemoryBufferPool()
{
    // Parse max get data size and max set buffer size from environment
    RETURN_IF_NOT_OK(ParseEnvUint64(UB_MAX_GET_DATA_SIZE, ubMaxGetDataSize_));
    RETURN_IF_NOT_OK(ParseEnvUint64(UB_MAX_SET_BUFFER_SIZE, ubMaxSetBufferSize_));

    if (ubTransportMemSize_.load() > MAX_TRANSPORT_MEM_SIZE || ubTransportMemSize_.load() <= 0) {
        RETURN_STATUS_LOG_ERROR(StatusCode::K_INVALID,
                                FormatString("ubTransportMemSize %lu is invalid, must be between %lu and %lu",
                                             ubTransportMemSize_.load(), 0, MAX_TRANSPORT_MEM_SIZE));
    }

    AllocatorFuncRegister regFunc;
    auto hostAllocFunc = [this](void **ptr, size_t maxSize) -> Status {
        memory::ExplicitHugePage page;
        CHECK_FAIL_RETURN_STATUS(
            memory::ExplicitHugePage::Parse(std::getenv("DS_URMA_CLIENT_HUGEPAGE_MB"), maxSize, false, page),
            K_INVALID, "Explicit Client HugeTLB requires 2/32/512/1024 MiB, supported headers and an aligned pool");
        memory::TransparentPageAdvice thp;
        CHECK_FAIL_RETURN_STATUS(
            memory::TransparentPageAdvice::Parse(std::getenv("DS_URMA_CLIENT_THP"), page.bytes != 0, thp),
            K_INVALID, "DS_URMA_CLIENT_THP requires on/off and a non-HugeTLB pool");
        memory::TransportNuma placement;
        CHECK_FAIL_RETURN_STATUS(placement.Parse(std::getenv("DS_URMA_CLIENT_NUMA_NODE")), K_INVALID,
                                 "DS_URMA_CLIENT_NUMA_NODE must be a decimal node in [0, 254]");
        memoryBuffer_ = mmap(nullptr, maxSize, PROT_READ | PROT_WRITE,
                             MAP_PRIVATE | MAP_ANONYMOUS | page.mapFlags, -1, 0);
        if (page.bytes && memoryBuffer_ != MAP_FAILED) {
            LOG(INFO) << "[URMA_HUGETLB] Client pool bytes=" << maxSize << " page_bytes=" << page.bytes;
        }
        if (memoryBuffer_ == MAP_FAILED) {
            memoryBuffer_ = nullptr;
            RETURN_STATUS(K_OUT_OF_MEMORY, "Failed to allocate memory buffer pool for client");
        }
        int err = thp.Apply(memoryBuffer_, maxSize);
        if (!err) {
            err = placement.BindAndPopulate(memoryBuffer_, maxSize, page.bytes);
        }
        if (err != 0) {
            (void)munmap(memoryBuffer_, maxSize);
            memoryBuffer_ = nullptr;
            RETURN_STATUS(K_RUNTIME_ERROR, "Client page advice, NUMA binding or prefault failed, errno="
                                             + std::to_string(err));
        }
        Status rc = RegisterSegment(reinterpret_cast<uint64_t>(memoryBuffer_), maxSize);
        if (rc.IsError()) {
            (void)munmap(memoryBuffer_, maxSize);
            memoryBuffer_ = nullptr;
            return rc;
        }
        if (memory::TransportPageAudit::Enabled()) {
            if (placement.Enabled()) {
                LOG(INFO) << placement.RegistrationTiming("client", maxSize);
            }
            LOG(INFO) << memory::TransportPageAudit::Describe("client", memoryBuffer_, maxSize);
            LOG(INFO) << placement.Describe("client", memoryBuffer_, maxSize, page.bytes, true);
        }
        *ptr = memoryBuffer_;
        return Status::OK();
    };
    auto hostdestroyFunc = [](void *ptr, size_t destroySize) -> Status {
        // unmmap in urma manager
        (void)ptr;
        (void)destroySize;
        return Status::OK();
    };

    regFunc.createFunc = hostAllocFunc;
    regFunc.destroyFunc = hostdestroyFunc;

    auto *allocator = Allocator::Instance();
    auto rc = allocator->InitWithFlexibleRegister(AllocateType::UB_TRANSPORT, ubTransportMemSize_, regFunc);
    if (rc.IsOk()) {
        // Allocate phyica memory buffer pool for client
        std::shared_ptr<ArenaGroup> arenaGroup;
        rc =
            allocator->CreateArenaGroup(DEFAULT_TENANT_ID, ubTransportMemSize_, arenaGroup, AllocateType::UB_TRANSPORT);
        RETURN_IF_NOT_OK_PRINT_ERROR_MSG(rc, "Failed to get arena group for client");
    }
    if (rc.IsError()) {
        rc = rc.GetCode() == K_DUPLICATED ? Status::OK() : rc;
        LOG(WARNING) << "Failed to register memory buffer pool for client, error: " << rc.ToString();
    }

    return rc;
}

Status UrmaManager::GetMemoryBufferHandle(std::shared_ptr<BufferHandle> &handle, uint64_t size)
{
    if (size == 0) {
        return Status(K_INVALID, "UB Get buffer size is 0");
    }
    INJECT_POINT("UrmaManager.GetMemoryBufferHandle");
    std::shared_ptr<ShmUnit> unit = std::make_shared<ShmUnit>();
    RETURN_IF_NOT_OK(
        unit->AllocateMemory(DEFAULT_TENANTID, size, false, ServiceType::OBJECT, AllocateType::UB_TRANSPORT));

    handle = std::make_shared<BufferHandle>(unit, memoryBuffer_, size);
    return Status::OK();
}

Status UrmaManager::FillRemoteAddr(const BufferHandle &handle, UrmaRemoteAddrPb &urmaInfo)
{
    RETURN_RUNTIME_ERROR_IF_NULL(memoryBuffer_);
    urmaInfo.set_seg_va(reinterpret_cast<uint64_t>(memoryBuffer_));
    urmaInfo.set_seg_data_offset(handle.GetOffset());
    auto *requestAddr = urmaInfo.mutable_request_address();
    requestAddr->set_host(localUrmaInfo_.localAddress.Host());
    requestAddr->set_port(localUrmaInfo_.localAddress.Port());
    if (!GetClientId().empty()) {
        urmaInfo.set_client_id(GetClientId());
    }
    if (IsUbNumaAffinityEnabled()) {
        auto chipId = NumaIdToChipId(handle.GetNumaId());
        if (chipId != INVALID_CHIP_ID) {
            urmaInfo.set_chip_id(chipId);
        }
    }
    return Status::OK();
}

Status UrmaManager::GetMemoryBufferInfo(std::shared_ptr<UrmaManager::BufferHandle> &handler, uint8_t *&bufferPtr,
                                        uint64_t &bufferSize, UrmaRemoteAddrPb &urmaInfo)
{
    bufferPtr = reinterpret_cast<uint8_t *>(handler->GetPointer());
    bufferSize = handler->GetSegmentSize();
    return FillRemoteAddr(*handler, urmaInfo);
}

Status UrmaManager::InitLocalUrmaInfo(const HostPort &hostport)
{
    localUrmaInfo_.eid = GetEid();
    localUrmaInfo_.uasid = GetUasid();
    localUrmaInfo_.localAddress = hostport;
    localUrmaInfo_.uniqueInstanceId = GetStringUuid();
    LOG(INFO) << "local urma info: " << localUrmaInfo_.ToString();
    return Status::OK();
}

Status UrmaManager::UrmaInit()
{
    LOG(INFO) << "UrmaManager::UrmaInit()";
    if (!datasystem::urma_dlopen::Init(packedDevices_.empty())) {
        RETURN_STATUS_LOG_ERROR(K_URMA_ERROR, "Failed to initialize URMA dlopen loader");
    }
    LOG_IF_ERROR(RegisterUrmaLog(), "Failed to register urma log to datasystem, may check log in /var/log/umdk/urma");
    urma_init_attr_t urmaInitAttribute = { 0, 0 };
    urma_status_t ret = ds_urma_init(&urmaInitAttribute);
    if (ret != URMA_SUCCESS) {
        RETURN_STATUS_LOG_ERROR(K_URMA_ERROR, FormatString("Failed to urma init, ret = %d", ret));
    }
    LOG(INFO) << "urma init success";
    return Status::OK();
}

Status UrmaManager::UrmaUninit()
{
    LOG(INFO) << "UrmaManager::UrmaUninit()";
    urma_status_t ret = ds_urma_uninit();
    if (ret != URMA_SUCCESS) {
        RETURN_STATUS_LOG_ERROR(K_URMA_ERROR, FormatString("Failed to urma uninit, ret = %d", ret));
    }
    LOG(INFO) << "urma uninit success";
    RETURN_IF_NOT_OK(UnRegisterUrmaLog());
    return Status::OK();
}

Status UrmaManager::RegisterUrmaLog()
{
    urmaLogCallback_ = [](int level, char *message) {
        if (level <= (int)URMA_VLOG_LEVEL_ERR) {
            LOG(ERROR) << message;
        } else if (level <= (int)URMA_VLOG_LEVEL_NOTICE) {
            LOG(WARNING) << message;
        } else if (level <= (int)URMA_VLOG_LEVEL_INFO) {
            VLOG(INFO) << message;
        } else if (level <= (int)URMA_VLOG_LEVEL_DEBUG) {
            VLOG(RPC_LOG_LEVEL) << message;
        } else {
            VLOG(RPC_DEBUG_LOG_LEVEL) << message;
        }
    };

    urma_status_t ret = ds_urma_register_log_func(urmaLogCallback_);
    if (ret != URMA_SUCCESS) {
        urmaLogCallback_ = nullptr;
        RETURN_STATUS_LOG_ERROR(K_URMA_ERROR, FormatString("Failed to urma register log, ret = %d", ret));
    }
    LOG(INFO) << "urma register log success";
    return Status::OK();
}

Status UrmaManager::UnRegisterUrmaLog()
{
    if (!urmaLogCallback_) {
        return Status::OK();
    }
    urma_status_t ret = ds_urma_unregister_log_func();
    if (ret != URMA_SUCCESS) {
        RETURN_STATUS_LOG_ERROR(K_URMA_ERROR, FormatString("Failed to urma unRegister log, ret = %d", ret));
    }
    LOG(INFO) << "urma unRegister log success";
    urmaLogCallback_ = nullptr;
    return Status::OK();
}

int UrmaManager::CompareDeviceName(const std::string &urmaDevName, urma_device_t **devList, int devCount)
{
    for (int i = 0; i < devCount; i++) {
        if (devList[i] == nullptr) {
            LOG(ERROR) << FormatString("Got empty device index %d from devList.", i);
            continue;
        }
        if (strncmp(reinterpret_cast<const char *>(devList[i]->name), urmaDevName.c_str(), urmaDevName.length()) == 0) {
            return i;
        }
    }
    return -1;
}

Status UrmaManager::UrmaGetEffectiveDevice(std::string &urmaDevName)
{
    LOG(INFO) << FormatString("Start UrmaGetEffectiveDevice() with %s", urmaDevName);
    int devNums = 0;
    urma_device_t **list = nullptr;
    list = ds_urma_get_device_list(&devNums);
    if (list == nullptr) {
        RETURN_STATUS_LOG_ERROR(K_RUNTIME_ERROR,
                                FormatString("Got empty[%d] ub device list with errno = %d", devNums, errno));
    }
    int index = CompareDeviceName(urmaDevName, list, devNums);
    if (index >= 0) {
        return Status::OK();
    }
    std::string prefixName = "bonding";
    index = CompareDeviceName(prefixName, list, devNums);
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(index >= 0, K_RUNTIME_ERROR, "Cannot get effective bonding device");
    urmaDevName = std::string(list[index]->name);
    return Status::OK();
}

Status UrmaManager::UrmaGetDeviceByName(const std::string &deviceName, urma_device_t *&urmaDevice)
{
    LOG(INFO) << "[URMA_RAILS] lookup device=" << deviceName;
    urmaDevice = ds_urma_get_device_by_name(const_cast<char *>(deviceName.c_str()));
    if (urmaDevice) {
        LOG(INFO) << "urma get device by name success";
        return Status::OK();
    }
    RETURN_STATUS_LOG_ERROR(K_URMA_ERROR, FormatString("URMA device %s not found, errno = %d", deviceName, errno));
}

Status UrmaManager::UrmaGetEidList(urma_device_t *&urmaDevice, urma_eid_info_t *&eidList, uint32_t &eidCount)
{
    LOG(INFO) << "UrmaManager::UrmaGetEidList()";
    eidList = ds_urma_get_eid_list(urmaDevice, &eidCount);
    if (eidList) {
        LOG(INFO) << "urma get eid list success";
        return Status::OK();
    }
    RETURN_STATUS_LOG_ERROR(K_URMA_ERROR, FormatString("Failed to urma get eid list, errno = %d", errno));
}

Status UrmaManager::GetEidIndex(urma_device_t *&urmaDevice, int &eidIndex)
{
    LOG(INFO) << "UrmaManager::GetEidIndex()";
    urma_eid_info_t *eidList = nullptr;
    uint32_t eidCount = 0;
    eidIndex = -1;

    RETURN_IF_NOT_OK(UrmaGetEidList(urmaDevice, eidList, eidCount));

    Raii freeEidList([&eidList]() {
        if (eidList) {
            ds_urma_free_eid_list(eidList);
        }
    });

    if (eidCount > 0) {
        eidIndex = eidList[0].eid_index;
        return Status::OK();
    }
    RETURN_STATUS_LOG_ERROR(K_URMA_ERROR, "Failed to get eid index for device");
}

bool UrmaManager::IsEventModeEnabled()
{
    return FLAGS_urma_event_mode;
}

std::string UrmaManager::GetEid()
{
    return EidToStr(urmaResource_->GetContext()->eid);
};

uint64_t UrmaManager::GetUasid()
{
    return urmaResource_->GetContext()->uasid;
};

Status UrmaManager::GetOrCreateLocalJetty(const std::string &key, uint32_t &jettyId, JettyType jettyType)
{
    const std::string jettyCacheKey = BuildLocalJettyKey(key, jettyType);
    TbbJettyMap::accessor accessor;
    auto inserted = localJettyMap_.insert(accessor, jettyCacheKey);
    if (!inserted && accessor->second != nullptr && accessor->second->IsValid()) {
        // Reuse existing Jetty for this target node (e.g. reconnection)
        jettyId = accessor->second->GetJettyId();
        LOG(INFO) << "Reusing local Jetty id " << jettyId << " for " << jettyCacheKey;
        return Status::OK();
    }
    if (!inserted && accessor->second != nullptr) {
        LOG(WARNING) << "Discard invalid local Jetty id " << accessor->second->GetJettyId() << " for " << jettyCacheKey;
        accessor->second.reset();
    }
    std::shared_ptr<UrmaJetty> jetty;
    auto rc = urmaResource_->CreateJetty(jetty, jettyType);
    if (rc.IsError()) {
        localJettyMap_.erase(accessor);
        return rc;
    }
    jettyId = jetty->GetJettyId();
    accessor->second = std::move(jetty);
    LOG(INFO) << "Created local Jetty id " << jettyId << " for " << jettyCacheKey
              << ", jettyType=" << (jettyType == JettyType::SEND ? "SEND" : "RECV");
    return Status::OK();
}

Status UrmaManager::GetTargetSeg(uint64_t segAddress, uint64_t segSize, const std::string &address,
                                 urma_target_seg_t **targetSeg, urma_jfr_t **targetJfr, urma_jetty_t **targetJetty)
{
    UrmaLocalSegmentMap::const_accessor accessor;
    RETURN_IF_NOT_OK(GetOrRegisterSegment(segAddress, segSize, accessor));
    *targetSeg = accessor->second->Raw();

    HostPort remoteSenderAddr;
    remoteSenderAddr.ParseString(address);
    std::string remoteConnectionId = remoteSenderAddr.ToString();
    const std::string recvJettyKey = BuildLocalJettyKey(remoteConnectionId, JettyType::RECV);

    TbbUrmaConnectionMap::const_accessor connectionAccessor;
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(
        urmaConnectionMap_.find(connectionAccessor, remoteConnectionId) && connectionAccessor->second != nullptr,
        K_URMA_NEED_CONNECT,
        FormatString("[GetTargetSeg] No exchanged URMA connection for %s; cannot use exchanged recv Jetty",
                     remoteConnectionId));

    TbbJettyMap::const_accessor jettyAccessor;
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(
        localJettyMap_.find(jettyAccessor, recvJettyKey) && jettyAccessor->second != nullptr, K_URMA_NEED_CONNECT,
        FormatString("[GetTargetSeg] Exchanged local recv Jetty %s not found; need reconnect", recvJettyKey));

    *targetJetty = jettyAccessor->second->Raw();
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(
        *targetJetty != nullptr, K_RUNTIME_ERROR,
        FormatString("[GetTargetSeg] Exchanged local recv Jetty raw handle is null for %s", remoteConnectionId));
    *targetJfr = jettyAccessor->second->SharedJfrRaw();
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(
        *targetJfr != nullptr, K_RUNTIME_ERROR,
        FormatString("[GetTargetSeg] Exchanged local recv Jetty shared JFR is null for %s", remoteConnectionId));
    return Status::OK();
}

Status UrmaManager::RegisterSegment(const uint64_t &segAddress, const uint64_t &segSize)
{
    if (packedRails_.empty()) {
        UrmaLocalSegmentMap::const_accessor segment;
        return GetOrRegisterSegment(segAddress, segSize, segment);
    }
    // Keep newly inserted entries private until every rail has registered this pool.
    const auto count = PackedRailCount();
    std::vector<std::shared_lock<std::shared_timed_mutex>> locks;
    locks.reserve(count);
    std::vector<UrmaLocalSegmentMap::accessor> created(count);
    for (uint32_t i = 0; i < count; ++i) {
        auto &rail = PackedRail(i);
        locks.emplace_back(rail.localMapMutex_);
        UrmaLocalSegmentMap::const_accessor existing;
        if (rail.localSegmentMap_->find(existing, segAddress)) {
            continue;
        }
        if (!rail.localSegmentMap_->insert(created[i], segAddress)) {
            created[i].release();
            continue;
        }
        auto &resource = *rail.urmaResource_;
        auto rc = UrmaLocalSegment::Register(resource.GetContext(), segAddress, segSize, resource.GetUrmaToken(),
                                             rail.registerSegmentFlag_, created[i]->second);
        if (rc.IsError()) {
            for (uint32_t j = 0; j <= i; ++j) {
                if (!created[j].empty()) {
                    PackedRail(j).localSegmentMap_->erase(created[j]);
                }
            }
            return rc;
        }
    }
    return Status::OK();
}

Status UrmaManager::GetSegmentInfo(UrmaHandshakeReqPb &handshakeReq)
{
    PerfPoint point(PerfKey::URMA_GET_LOCAL_SEGMENT_INFO);
    // Traverse the list of local registered segments.
    std::unique_lock<std::shared_timed_mutex> l(localMapMutex_);
    for (auto iter = localSegmentMap_->begin(); iter != localSegmentMap_->end(); iter++) {
        CHECK_FAIL_RETURN_STATUS(iter->second != nullptr, K_RUNTIME_ERROR, "Local segment is null");
        auto *segInfo = handshakeReq.add_seg_infos();
        auto segPb = segInfo->mutable_seg();
        UrmaSeg::ToProto(iter->second->Raw()->seg, *segPb);
        LOG(INFO) << "local seg info: " << UrmaSeg::ToString(iter->second->Raw()->seg);
    }
    return Status::OK();
}

Status UrmaManager::GetSegmentInfo(UrmaHandshakeRspPb &handshakeRsp)
{
    PerfPoint point(PerfKey::URMA_GET_LOCAL_SEGMENT_INFO);
    std::unique_lock<std::shared_timed_mutex> l(localMapMutex_);
    for (auto iter = localSegmentMap_->begin(); iter != localSegmentMap_->end(); iter++) {
        CHECK_FAIL_RETURN_STATUS(iter->second != nullptr, K_RUNTIME_ERROR, "Local segment is null");
        auto *segInfo = handshakeRsp.mutable_hand_shake()->add_seg_infos();
        auto segPb = segInfo->mutable_seg();
        UrmaSeg::ToProto(iter->second->Raw()->seg, *segPb);
        LOG(INFO) << "local seg info (rsp): " << UrmaSeg::ToString(iter->second->Raw()->seg);
    }
    return Status::OK();
}

Status UrmaManager::GetOrRegisterSegment(const uint64_t &segAddress, const uint64_t &segSize,
                                         UrmaLocalSegmentMap::const_accessor &constAccessor)
{
    std::shared_lock<std::shared_timed_mutex> l(localMapMutex_);
    if (!localSegmentMap_->find(constAccessor, segAddress)) {
        UrmaLocalSegmentMap::accessor accessor;
        if (localSegmentMap_->insert(accessor, segAddress)) {
            auto rc = UrmaLocalSegment::Register(urmaResource_->GetContext(), segAddress, segSize,
                                                 urmaResource_->GetUrmaToken(), registerSegmentFlag_, accessor->second);
            if (rc.IsError()) {
                localSegmentMap_->erase(accessor);
                return rc;
            }
        }
        accessor.release();
        // Switch to const accessor so it does not block the others.
        CHECK_FAIL_RETURN_STATUS(localSegmentMap_->find(constAccessor, segAddress), K_RUNTIME_ERROR,
                                 "Failed to operate on local segment map.");
    }
    return Status::OK();
}

Status UrmaManager::PerfThreadMain()
{
    constexpr uint32_t perfBufferLen = 16 * 1024;
    constexpr int perfIntervalMs = 10000;  // 10s
    constexpr int sleepIntervalMs = 10;

    while (!serverStop_.load()) {
        urma_status_t ret = ds_urma_start_perf();
        if (ret != URMA_SUCCESS) {
            LOG_EVERY_N(WARNING, K_URMA_WARNING_LOG_EVERY_N) << "[URMA_PERF] Failed to start perf, ret = " << ret;
        }

        Timer timer;
        while (timer.ElapsedMilliSecond() < perfIntervalMs && !serverStop_) {
            std::this_thread::sleep_for(std::chrono::milliseconds(sleepIntervalMs));
        }

        if (ret != URMA_SUCCESS) {
            continue;
        }

        ret = ds_urma_stop_perf();
        if (ret != URMA_SUCCESS) {
            LOG_EVERY_N(WARNING, K_URMA_WARNING_LOG_EVERY_N) << "[URMA_PERF] Failed to stop perf, ret = " << ret;
            continue;
        }

        uint32_t len = perfBufferLen;
        std::vector<char> buffer(len);
        ret = ds_urma_get_perf_info(buffer.data(), &len);
        if (ret != URMA_SUCCESS) {
            LOG_EVERY_N(WARNING, K_URMA_WARNING_LOG_EVERY_N) << "[URMA_PERF] Failed to get perf info, ret = " << ret;
            continue;
        }
        if (len > 0) {
            std::string msg(buffer.data(), len - 1);
            LOG(INFO) << "[URMA_PERF]:\n" << msg;
        }
    }

    return Status::OK();
}

bool UrmaManager::TraceNativeReads()
{
    static const bool enabled = GetUint32FromEnv("DS_NATIVE_READ_TRACE", 0) == 1;
    return enabled;
}

int UrmaManager::PollCompletions(CompletionPoller &poll, urma_jfc_t *jfc, uint32_t count, urma_cr_t *records)
{
    const bool trace = TraceNativeReads() || poll.config.stats;
    if (trace) {
        poll.timing.begin = urma_read::TraceNowNs();
    }
    const int n = ds_urma_poll_jfc(jfc, count, records);
    if (trace && n > 0) {
        poll.timing.end = urma_read::TraceNowNs();
        if (poll.config.stats) {
            poll.activeEnd = poll.timing.end;
            poll.stats.activePollNs += poll.timing.end - poll.timing.begin;
        }
    }
    if (poll.config.stats || poll.config.spin == 2) {
        poll.Observe(n, count);
    }
    return n;
}

Status UrmaManager::StartCompletionPollers(size_t rails)
{
    extraPollers_.clear();
    for (size_t shard = 1; shard < urmaResource_->CompletionShards(); ++shard) {
        auto poll = std::make_unique<CompletionPoller>();
        poll->index = pollControl_.index;
        poll->shard = shard;
        CHECK_FAIL_RETURN_STATUS(poll->config.Configure(false, false, poll->index, rails, shard),
                                 K_INVALID, "Invalid JFC poller configuration");
        extraPollers_.emplace_back(std::move(poll));
    }
    serverEventThread_ = std::make_unique<Thread>(&UrmaManager::ServerEventHandleThreadMain, this, 0);
    serverEventThread_->set_name(packedSecondary_ ? "PackedPollJfc" : "UrmaPollJfc");
    for (auto &poll : extraPollers_) {
        poll->thread = std::make_unique<Thread>(&UrmaManager::ServerEventHandleThreadMain, this, poll->shard);
        poll->thread->set_name("UrmaSendJfc" + std::to_string(poll->shard));
    }
    return Status::OK();
}

Status UrmaManager::ServerEventHandleThreadMain(size_t shard)
{
    if (!Thread::SetCurrentThreadNice(FLAGS_io_thread_nice)) {
        LOG(WARNING) << "Failed to set nice for UrmaManager server event thread, nice=" << FLAGS_io_thread_nice
                     << ", errno=" << errno;
    }
    auto &poll = Poller(shard);
    const auto &config = poll.config;
    const bool pinned = config.Pin();
    LOG(INFO) << "[URMA_POLL_CONFIG] rail=" << poll.index << " shard=" << shard
              << " shards=" << urmaResource_->CompletionShards() << " cpu=" << config.cpu << " pin_ok=" << pinned
              << " spin=" << config.spin << " spin_us=" << config.spinUs << " batch_override=" << config.batch
              << " ordered=" << config.ordered << " order_bits=" << config.orderBits
              << " stats=" << config.stats << " cqe_runs=" << config.runs
              << " chain_routes=" << nativeChainRoutes_ << " wait_spin_us=" << nativeWaitSpinUs_
              << " pid=" << getpid() << " idle_us=" << config.idleUs;
    auto report = [&] {
        const auto &s = poll.stats;
        LOG(INFO) << "[URMA_POLL_TOTAL] rail=" << poll.index << " shard=" << shard
                  << " thread_cpu_ns=" << urma_read::ThreadTimeNs()
                  << " calls=" << s.calls << " cqes=" << s.cqes << " full=" << s.full << " empty=" << s.empty
                  << " spins=" << s.spins << " rests=" << s.rests << " posted=" << s.kicks
                  << " rest_ns=" << s.restNs << " poll_errors=" << s.errors
                  << " run_cqes=" << s.runCqes << " active_poll_ns=" << s.activePollNs
                  << " fold_cqes=" << s.foldCqes << " fold_locks=" << s.foldLocks
                  << " fold_publishes=" << s.foldPublishes
                  << " dispatch_ns=" << s.dispatchNs;
        LOG(INFO) << "[URMA_POLL_PARK] rail=" << poll.index << " shard=" << shard
                  << " pid=" << getpid() << " tid=" << syscall(SYS_gettid)
                  << " stamp_ns=" << urma_read::TraceNowNs() << " thread_cpu_ns=" << urma_read::ThreadTimeNs()
                  << " cqes=" << s.cqes << " poll_errors=" << s.errors << " rests=" << s.rests
                  << " idle_rests=" << s.idleRests << " idle_ns=" << s.idleNs
                  << " futex_waits=" << s.futexWaits << " futex_timeouts=" << s.futexTimeouts
                  << " futex_again=" << s.futexAgain << " idle_timeouts=" << s.idleTimeouts;
    };
    uint64_t lastReport = 0;
    // Run this method until serverStop is called.
    while (!serverStop_.load()) {
        Status rc = PollJfcWait(poll, urmaResource_->SendJfc(shard), MAX_POLL_JFC_TRY_CNT,
                                config.batch ? config.batch : FLAGS_urma_poll_size);
        if (rc.IsError() && rc.GetCode() != K_TRY_AGAIN) {
            LOG_FIRST_AND_EVERY_N(ERROR, K_URMA_ERROR_LOG_EVERY_N)
                << "[URMA_POLL_ERROR] PollJfcWait failed: " << rc.ToString();
        }

        // notify threads waiting on any finishedRequests
        NotifyPolled(poll);
        if (config.stats && (poll.stats.calls & 255) < MAX_POLL_JFC_TRY_CNT) {
            const auto now = urma_read::TraceNowNs();
            if (now - lastReport >= 1000000000ULL) {
                report();
                lastReport = now;
            }
        }
    }
    if (config.stats) {
        report();
    }
    return Status::OK();
}

Status UrmaManager::CheckAndNotify()
{
    return NotifyPolled(pollControl_);
}

Status UrmaManager::NotifyPolled(CompletionPoller &poll)
{
    struct DispatchTimer {
        CompletionPoller &state;
        ~DispatchTimer()
        {
            if (state.activeEnd) {
                state.stats.dispatchNs += urma_read::TraceNowNs() - state.activeEnd;
                state.activeEnd = 0;
            }
        }
    } timerGuard{ poll };
    for (const auto &failure : poll.failed) {
        poll.finished.insert(failure.first);
    }
    if (poll.finished.empty()) {
        return Status::OK();
    }

    // Iterate through the poll.finished set and notify request threads
    Timer timer;
    auto count = poll.finished.size();
    for (auto it = poll.finished.begin(); it != poll.finished.end();) {
        auto requestId = *it;
        if (nativeRoutes_ && nativeRoutes_->Dispatch(requestId, poll.failed.count(requestId) != 0, poll.timing)) {
            poll.failed.erase(requestId);
            it = poll.finished.erase(it);
            continue;
        }
        TbbEventMap::accessor record;
        std::shared_ptr<UrmaEvent> event;
        const bool indexed = (nativeSlots_ && nativeSlots_->Find(requestId, event))
                             || (nativeRoutes_ && MaterializeRead(requestId, event));
        if (indexed || tbbEventMap_.find(record, requestId)) {
            if (!indexed) {
                event = record->second;
            }
            auto failedIt = poll.failed.find(requestId);
            if (failedIt != poll.failed.end()) {
                event->SetFailed(failedIt->second);
                poll.failed.erase(failedIt);
            }
            // Notify everyone who are waiting on the event
            event->ObserveReadCompletion(poll.timing);
            event->NotifyAll();
            event->CompleteReadGroup();
            if (!indexed) {
                if (event->HasRetainedGatherSource()) {
                    tbbEventMap_.erase(record);
                } else {
                    record.release();
                }
            }
            // delete the event and
            VLOG(1) << "[UrmaEventHandler] Notifying the request id: " << requestId;
            // remove request id from poll.finished set
            // we dont need lock for poll.finished as its accessed only by single thread
            it = poll.finished.erase(it);
        } else {
            LOG(INFO) << "[UrmaEventHandler] Event is missing, dropping request id: " << requestId;
            // The event may already be removed by waiter cleanup; drop this finished request id.
            poll.failed.erase(requestId);
            it = poll.finished.erase(it);
        }
    }
    auto elapsedMs = timer.ElapsedMilliSecond();
    LOG_IF(INFO, (elapsedMs > URMA_LOG_LIMIT_MS || FLAGS_enable_perf_trace_log))
        << "[URMA_ELAPSED_NOTIFY]: urma_poll_jfc thread notify urma_post_jetty_send_wr thread wake up cost "
        << elapsedMs << "ms, cpuid: " << sched_getcpu() << ", count: " << count
        << ", suggest: " << URMA_ELAPSED_NOTIFY_SUGGEST;

    return Status::OK();
}

void UrmaManager::DeleteEvent(uint64_t requestId)
{
    if ((!nativeSlots_ || !nativeSlots_->Erase(&requestId, 1))
        && (!nativeRoutes_ || !nativeRoutes_->Erase(requestId))) {
        tbbEventMap_.erase(requestId);
    }
}

bool UrmaManager::MaterializeRead(uint64_t requestId, std::shared_ptr<UrmaEvent> &event)
{
    return nativeRoutes_->Materialize(requestId, event, [&](const auto &owner, const auto &data, uint64_t createdUs) {
        auto item = std::make_shared<UrmaEvent>(requestId, owner, std::string{}, std::string{}, data.bytes,
                                                UrmaEvent::OperationType::READ, nullptr);
        item->SetReadCreateTimeUs(createdUs);
        return item;
    });
}

Status UrmaManager::GetEvent(uint64_t requestId, std::shared_ptr<UrmaEvent> &event)
{
    if ((nativeSlots_ && nativeSlots_->Find(requestId, event))
        || (nativeRoutes_ && MaterializeRead(requestId, event))) {
        return Status::OK();
    }
    TbbEventMap::accessor mapAccessor;
    if (tbbEventMap_.find(mapAccessor, requestId)) {
        event = mapAccessor->second;
        return Status::OK();
    }
    // Can happen if event is not yet inserted by sender thread.
    const auto requestIdStr = std::to_string(static_cast<uint64_t>(requestId));
    RETURN_STATUS(K_NOT_FOUND, FormatString("Request id %s doesnt exist in event map", requestIdStr.c_str()));
}

Status UrmaManager::CreateEvent(uint64_t requestId, const std::shared_ptr<UrmaConnection> &connection,
                                const std::shared_ptr<UrmaJetty> &jetty, const std::string &remoteAddress,
                                uint64_t dataSize, UrmaEvent::OperationType operationType,
                                std::shared_ptr<EventWaiter> waiter, const urma_read::Submitted *batch, size_t index)
{
    if (!jetty->IsValid()) {
        RETURN_STATUS(K_URMA_ERROR, "Urma jetty is invalid");
    }
    if (!batch || nativeWrMetrics_) {
        metrics::GetHistogram(static_cast<uint16_t>(metrics::KvMetricId::URMA_INFLIGHT_WR_COUNT))
            .Observe(static_cast<int64_t>(InflightEvents()));
    }
    if (nativeSlots_) {
        std::shared_ptr<UrmaEvent> prior;
        CHECK_FAIL_RETURN_STATUS(!nativeSlots_->Find(requestId, prior), K_DUPLICATED, "Duplicate READ event id");
    }
    TbbEventMap::accessor mapAccessor;
    CHECK_FAIL_RETURN_STATUS(!nativeRoutes_ || !nativeRoutes_->Contains(requestId), K_DUPLICATED,
                             "Duplicate compact READ event id");
    auto res = tbbEventMap_.insert(mapAccessor, requestId);
    if (!res) {
        // If this happens that means requestId is duplicated.
        const auto requestIdStr = std::to_string(static_cast<uint64_t>(requestId));
        RETURN_STATUS_LOG_ERROR(K_DUPLICATED,
                                FormatString("Request id %s already exists in event map", requestIdStr.c_str()));
    } else {
        CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(
            connection != nullptr, K_RUNTIME_ERROR,
            FormatString("Urma connection is null. requestId=%zu, remoteAddress=%s, op=%s", requestId,
                         remoteAddress.c_str(), UrmaEvent::OperationTypeName(operationType)));
        const bool grouped = batch && batch->group;
        mapAccessor->second = std::make_shared<UrmaEvent>(
            requestId, jetty, grouped ? std::string{} : remoteAddress,
            grouped ? std::string{} : connection->GetUrmaJfrInfo().uniqueInstanceId, dataSize, operationType, waiter);
        if (grouped) {
            mapAccessor->second->AttachReadGroup(batch->group, index);
        }
        if (batch && batch->trace) {
            mapAccessor->second->AttachReadTrace(batch->trace, index);
        }
    }
    return Status::OK();
}

Status UrmaManager::WaitToFinish(uint64_t requestId, int64_t timeoutMs)
{
    return WaitToFinish(requestId, timeoutMs, false);
}

Status UrmaManager::WaitToFinish(uint64_t requestId, int64_t timeoutMs, bool retainOnTimeout)
{
    PerfPoint point(PerfKey::URMA_WAIT_TO_FINISH);
    INJECT_POINT("UrmaManager.UrmaWaitError", []() { return Status(K_URMA_WAIT_TIMEOUT, "Inject urma wait error"); });
    std::shared_ptr<UrmaEvent> event;
    RETURN_IF_NOT_OK(GetEvent(requestId, event));
    // use this unique request id as key to wait
    // wait until timeout

    bool reap = !retainOnTimeout;
    Raii deleteEvent([&]() {
        if (reap) {
            DeleteEvent(requestId);
        }
    });
    if (timeoutMs < 0) {
        const auto requestIdStr = std::to_string(static_cast<uint64_t>(requestId));
        RETURN_STATUS_LOG_ERROR(
            K_URMA_WAIT_TIMEOUT,
            FormatString("[URMA_WAIT_TIMEOUT] timedout waiting for request: %s", requestIdStr.c_str()));
    }

    PerfPoint waitPoint(PerfKey::URMA_WAIT_TIME);
    auto startWaitTimeUs = static_cast<uint64_t>(GetSteadyClockTimeStampUs());
    Status waitRc = event->WaitFor(std::chrono::milliseconds(timeoutMs));
    reap = reap || waitRc.IsOk();
    auto endWaitTimeUs = static_cast<uint64_t>(GetSteadyClockTimeStampUs());
    constexpr double US_TO_MS = 1000.0;
    auto totalElapsedUs = endWaitTimeUs - event->GetCreateTimeUs();
    auto totalElapsedMs = static_cast<double>(totalElapsedUs) / US_TO_MS;
    metrics::GetHistogram(static_cast<uint16_t>(metrics::KvMetricId::WORKER_URMA_WAIT_LATENCY)).Observe(totalElapsedUs);
    auto waitElapsedMs = static_cast<double>(endWaitTimeUs - startWaitTimeUs) / US_TO_MS;
    auto config = GetServerLatencyTraceConfig();
    GetWorkerTimeCost().Append("Urma wait time.", static_cast<uint64_t>(totalElapsedMs));
    if (waitRc.GetCode() == StatusCode::K_RPC_DEADLINE_EXCEEDED) {
        return Status(K_URMA_WAIT_TIMEOUT,
                      FormatString("urma write deadline exceeded: %fms, %s", totalElapsedMs, waitRc.GetMsg()));
    }
    SLOW_LOG_IF_OR_VLOG(INFO, (config.rpcSlowerThanUs > 0 && totalElapsedUs >= config.rpcSlowerThanUs)
                                      || FLAGS_enable_perf_trace_log,
                        1,
                        "[URMA_ELAPSED_TOTAL]: Time from urma_post_jetty_send_wr to urma_write completion total cost "
                        << totalElapsedMs << "ms, wait os sched thread finish time(std::condition_variable.wait_for): "
                        << waitElapsedMs << "ms, request id:" << requestId
                        << ", src address:" << localUrmaInfo_.localAddress.ToString()
                        << ", target address:" << event->GetRemoteAddress() << ", dataSize:" << event->GetDataSize()
                        << ", cpuid:" << sched_getcpu() << ", status: " << waitRc.ToString()
                        << ", urma_inflight_wr_count: " << InflightEvents()
                        << ", suggest: " << URMA_ELAPSED_TOTAL_SUGGEST);
    RETURN_IF_NOT_OK(waitRc);
    waitPoint.Record();
    RETURN_IF_NOT_OK(HandleUrmaEvent(requestId, event));
    return Status::OK();
}

Status UrmaManager::HandleUrmaEvent(uint64_t requestId, const std::shared_ptr<UrmaEvent> &event)
{
    RETURN_OK_IF_TRUE(!event->IsFailed());

    const auto statusCode = event->GetStatusCode();
    const auto requestIdStr = std::to_string(static_cast<uint64_t>(requestId));
    auto errMsg = FormatString("Polling failed with an error for requestId: %s, cqe status: %d", requestIdStr.c_str(),
                               statusCode);

    return Status(K_URMA_ERROR, errMsg);
}

Status UrmaManager::GetJettyFromConnection(const std::shared_ptr<UrmaConnection> &connection,
                                           std::shared_ptr<UrmaJetty> &jetty)
{
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(connection != nullptr, K_RUNTIME_ERROR, "Urma connection is null");

    jetty = connection->GetJetty();
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(jetty != nullptr && jetty->IsValid(), K_RUNTIME_ERROR,
                                         "Connection Jetty is unavailable or invalid");
    INJECT_POINT("UrmaManager.VerifyExclusiveJetty", [this, &connection, &jetty]() {
        for (auto iter = urmaConnectionMap_.begin(); iter != urmaConnectionMap_.end(); ++iter) {
            const auto &otherConnection = iter->second;
            if (otherConnection == nullptr || otherConnection.get() == connection.get()) {
                continue;
            }
            auto otherJetty = otherConnection->GetJetty();
            CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(otherJetty == nullptr || otherJetty.get() != jetty.get(),
                                                 K_RUNTIME_ERROR,
                                                 FormatString("Jetty id %u is unexpectedly shared with connection %s",
                                                              jetty->GetJettyId(), iter->first.c_str()));
        }
        return Status::OK();
    });
    VLOG(1) << "connection using jetty id " << jetty->GetJettyId();
    return Status::OK();
}

Status UrmaManager::TryRecoverFailedJettyFromCompletion(uint64_t requestId, int statusCode, uint32_t jettyId)
{
    const auto policy = GetUrmaErrorHandlePolicy(statusCode);
    if (policy != UrmaErrorHandlePolicy::RECREATE_JETTY) {
        return Status::OK();
    }

    std::shared_ptr<UrmaJetty> failedJetty;
    auto lookupRc = urmaResource_->GetJettyById(jettyId, failedJetty);
    if (lookupRc.IsError() || failedJetty == nullptr) {
        LOG_FIRST_AND_EVERY_N(WARNING, K_URMA_WARNING_LOG_EVERY_N)
            << "[URMA_RECREATE_JETTY_SKIP] Completion Jetty " << jettyId << " is not found, requestId=" << requestId
            << ", cqeStatus=" << statusCode << ", rc=" << lookupRc.ToString();
        return Status::OK();
    }

    auto connection = failedJetty->GetConnection().lock();
    if (connection == nullptr) {
        LOG_FIRST_AND_EVERY_N(WARNING, K_URMA_WARNING_LOG_EVERY_N)
            << "[URMA_RECREATE_JETTY_SKIP] Completion Jetty " << jettyId
            << " has no bound connection, requestId=" << requestId << ", cqeStatus=" << statusCode;
        return Status::OK();
    }

    LOG_FIRST_AND_EVERY_N(WARNING, K_URMA_WARNING_LOG_EVERY_N)
        << "[URMA_RECREATE_JETTY] Trigger from completion, requestId=" << requestId << ", jettyId=" << jettyId
        << ", cqeStatus=" << statusCode;
    return connection->ReCreateJetty(*urmaResource_, failedJetty);
}

Status UrmaManager::CheckCompletionRecordStatus(urma_cr_t completeRecords[], int count,
                                                std::unordered_set<uint64_t> &successCompletedReqs,
                                                std::unordered_map<uint64_t, int> &failedCompletedReqs,
                                                CompletionPoller *origin)
{
    auto &source = origin ? *origin : pollControl_;
    INJECT_POINT("UrmaManager.CheckCompletionRecordStatus", [&completeRecords](int index, int status) {
        if (completeRecords[index].status != URMA_CR_WR_FLUSH_ERR_DONE) {
            completeRecords[index].status = static_cast<urma_cr_status_t>(status);
        }
        return Status::OK();
    });
    std::array<uint64_t, urma_read::PollOptions::MAX_BATCH> candidates;
    size_t candidateCount = 0;
    const bool batch = nativeRoutes_ && static_cast<size_t>(count) <= candidates.size();
    for (int i = 0; i < count; i++) {
        const auto crStatus = completeRecords[i].status;
        const auto jettyId = completeRecords[i].local_id;
        if (crStatus == URMA_CR_WR_FLUSH_ERR_DONE) {
            urmaResource_->AsyncDeleteJetty(jettyId);
            continue;
        }
#ifdef BUILD_PIPLN_H2D
        if (!packedSecondary_ && !source.shard && OsXprtPipln::PiplnH2DRecvEventHook(&completeRecords[i])) {
            continue;
        }
#endif
        const auto userCtx = completeRecords[i].user_ctx;
        if (crStatus == URMA_CR_SUCCESS) {
            VLOG(1) << "[URMA_POLL_JFC] Got event with request id: " << userCtx << ", count:" << count
                    << ", cpuid: " << sched_getcpu();
            if (batch) {
                candidates[candidateCount++] = userCtx;
            } else {
                successCompletedReqs.insert(userCtx);
            }
        } else {
            const auto requestIdStr = std::to_string(static_cast<uint64_t>(userCtx));
            LOG(ERROR) << FormatString(
                "[URMA_POLL_JFC]: urma_poll_jfc return failed completion record, requestId: %s "
                "CR.status: %d",
                requestIdStr.c_str(), crStatus);
            LOG_IF_ERROR(TryRecoverFailedJettyFromCompletion(userCtx, crStatus, jettyId),
                         FormatString("[URMA_RECREATE_JETTY_FAILED] requestId=%s, jettyId=%u, cqeStatus=%d",
                                      requestIdStr.c_str(), jettyId, crStatus));
            failedCompletedReqs[completeRecords[i].user_ctx] = crStatus;
        }
    }

    // A later error for the same key in this poll must win before any success wakes a reader.
    if (candidateCount) {
        const auto locks = nativeCqFold_ == 1
            ? nativeRoutes_->DispatchFolded(candidates.data(), candidateCount, source.timing, successCompletedReqs,
                                            !failedCompletedReqs.empty(), source.stats.foldPublishes)
            : 0;
        if (locks) {
            source.stats.foldCqes += candidateCount;
            source.stats.foldLocks += locks;
        } else if (source.config.runs && failedCompletedReqs.empty()
            && nativeRoutes_->DispatchRun(candidates.data(), candidateCount, source.timing, successCompletedReqs)) {
            source.stats.runCqes += candidateCount;
        } else {
            nativeRoutes_->DispatchBatch(candidates.data(), candidateCount, source.timing, successCompletedReqs,
                                         !failedCompletedReqs.empty());
        }
    }
    if (!failedCompletedReqs.empty()) {
        RETURN_STATUS(K_URMA_ERROR,
                      FormatString("[URMA_POLL_JFC]: urma_poll_jfc return failed completion record, failed_count:%zu, "
                                   "suggest: %s",
                                   failedCompletedReqs.size(), URMA_ERROR_SUGGEST));
    }
    return Status::OK();
}

Status UrmaManager::PollJfcWait(CompletionPoller &poll, urma_jfc_t *urmaJfc, const uint64_t maxTryCount,
                                const uint64_t numPollCRS)
{
    constexpr uint32_t maxBatch = urma_read::PollOptions::MAX_BATCH;
    CHECK_FAIL_RETURN_STATUS(numPollCRS > 0 && numPollCRS <= (poll.config.batch ? maxBatch : 16), K_INVALID,
                             "Invalid URMA poll batch size");
    urma_cr_t completeRecords[maxBatch];
    int cnt;
    if (IsEventModeEnabled()) {
        urma_jfc_t *eventJfc = nullptr;
        cnt = ds_urma_wait_jfc(urmaResource_->GetJfce(), 1, RPC_POLL_TIME, &eventJfc);
        CHECK_FAIL_RETURN_STATUS(cnt == 0 || (cnt == 1 && eventJfc != nullptr), K_URMA_ERROR,
                                 "Invalid URMA completion notification");
        if (cnt != 0) {
            uint32_t ack = 1;
            ds_urma_ack_jfc(&eventJfc, &ack, 1);
            CHECK_FAIL_RETURN_STATUS(eventJfc == urmaJfc, K_URMA_ERROR, "Unexpected URMA completion queue");
        }
        // After a timeout, retry a failed arm and drain any completions that missed a notification.
        if (cnt != 0 || jfcNeedsRearm_) {
            jfcNeedsRearm_ = ds_urma_rearm_jfc(urmaJfc, false) != URMA_SUCCESS;
        }
        Status status = jfcNeedsRearm_ ? Status(K_URMA_ERROR, "Failed to rearm URMA completion queue") : Status::OK();
        do {
            cnt = PollCompletions(poll, urmaJfc, numPollCRS, completeRecords);
            CHECK_FAIL_RETURN_STATUS(cnt >= 0 && static_cast<uint64_t>(cnt) <= numPollCRS, K_URMA_ERROR,
                                     "Invalid URMA completion count");
            if (cnt > 0) {
                auto rc = CheckCompletionRecordStatus(completeRecords, cnt, poll.finished, poll.failed, &poll);
                // A busy JFC may never become empty while other requests keep submitting.
                NotifyPolled(poll);
                if (rc.IsError() && status.IsOk()) {
                    status = rc;
                }
            }
        } while (cnt > 0 && !serverStop_.load());
        return status;
    }

    const bool tracePolling = FLAGS_enable_urma_perf || FLAGS_enable_perf_trace_log;
    // trys maxTryCount times to get an event
    for (uint64_t i = 0; i < maxTryCount; ++i) {
        const auto pollStart = tracePolling ? GetSteadyClockTimeStampUs() : 0;
        cnt = PollCompletions(poll, urmaJfc, numPollCRS, completeRecords);
        const auto pollElapsedUs = tracePolling ? GetSteadyClockTimeStampUs() - pollStart : 0;
        LOG_IF(INFO, pollElapsedUs > URMA_LOG_LIMIT_US)
            << "[URMA_ELAPSED_POLL_JFC]: urma_poll_jfc cost " << pollElapsedUs << "us, cpuid: " << sched_getcpu()
            << ", suggest: " << URMA_ELAPSED_POLL_JFC_SUGGEST;
        if (cnt == 0) {
            const bool pending = poll.config.spin == 1 && InflightEvents();
            if (poll.Spin(pending)) {
                if (serverStop_.load(std::memory_order_relaxed)) {
                    return Status::OK();
                }
                continue;
            }
            // Note that it takes on average 50us to wake up with usleep(0), due to OS timerslack settings.
            const auto sleepStart = tracePolling ? GetSteadyClockTimeStampUs() : 0;
            const struct timespec ts {
                0, 1000
            };
            const bool idle = InflightEvents() == 0;
            if (idle) {
                poll.Rest(ts, true);
            } else {
                METRIC_TIMER(metrics::KvMetricId::URMA_NANOSLEEP_LATENCY);
                poll.Rest(ts);
            }
            const uint32_t idleUs = idle ? poll.config.idleUs : 0;
            const auto sleepElapsedUs = tracePolling ? GetSteadyClockTimeStampUs() - sleepStart : 0;
            LOG_IF(INFO, sleepElapsedUs > static_cast<uint64_t>(URMA_LOG_LIMIT_US) + idleUs)
                << "[URMA_ELAPSED_THREAD_SHED]: urma_poll_jfc thread wake up after wait("
                << (idleUs ? idleUs : 1) << "us) cost "
                << sleepElapsedUs << "us, cpuid: " << sched_getcpu()
                << ", suggest: " << URMA_ELAPSED_THREAD_SCHED_SUGGEST;
        } else if (cnt < 0) {
            RETURN_STATUS_LOG_ERROR(K_URMA_ERROR,
                                    FormatString("[URMA_POLL_JFC]: call urma_poll_jfc failed, ret:%d, suggest: %s", cnt,
                                                 URMA_ERROR_SUGGEST));
        } else if (cnt > 0) {
            return CheckCompletionRecordStatus(completeRecords, cnt, poll.finished, poll.failed, &poll);
        }
        if (serverStop_.load()) {
            LOG(INFO) << "Worker exiting.";
            return Status::OK();
        }
    }
    if (poll.config.spin) {
        return Status::OK();
    }
    RETURN_STATUS(K_TRY_AGAIN, FormatString("No Event present in JFC"));
}

Status UrmaManager::ImportRemoteJetty(const UrmaJfrInfo &jfrInfo, uint32_t &localJettyId)
{
    LOG(INFO) << "Begin to import remote jfr.";
    PerfPoint point(PerfKey::URMA_SETUP_CONNECTION);
    const std::string remoteConnectionId =
        jfrInfo.clientId.empty() ? jfrInfo.localAddress.ToString() : jfrInfo.clientId;
    std::shared_lock<std::shared_timed_mutex> l(remoteMapMutex_);
    // Insert or update the connection (in case the sending worker restarts)
    TbbUrmaConnectionMap::accessor accessor;
    auto res = urmaConnectionMap_.insert(accessor, remoteConnectionId);
    if (!res && accessor->second != nullptr) {
        if (accessor->second->GetUrmaJfrInfo().ToString() == jfrInfo.ToString()) {
            // Identical connection already exists, return existing local Jetty ID
            RETURN_IF_NOT_OK(GetOrCreateLocalJetty(remoteConnectionId, localJettyId, JettyType::RECV));
            return Status::OK();
        }
        accessor->second.reset();
    }
    bool success = false;
    Raii raii([&success, &accessor, this]() {
        if (!success) {
            LOG(INFO) << "Fail to import remote jfr.";
            urmaConnectionMap_.erase(accessor);
        }
    });

    // Create per-connection JETTY and import the remote JETTY as target JETTY
    std::shared_ptr<UrmaJetty> jetty;
    RETURN_IF_NOT_OK(urmaResource_->CreateJetty(jetty));
    std::unique_ptr<UrmaTargetJetty> targetJetty;
    RETURN_IF_NOT_OK(ImportTargetJetty(jfrInfo, targetJetty, jetty->Raw()));

    // Get or create a local JETTY for this connection (reused across reconnections)
    RETURN_IF_NOT_OK(GetOrCreateLocalJetty(remoteConnectionId, localJettyId, JettyType::RECV));

    accessor->second = std::make_shared<UrmaConnection>(jetty, std::move(targetJetty), jfrInfo);
    jetty->BindConnection(accessor->second);
    success = true;
    return Status::OK();
}

Status UrmaManager::ImportRemoteInfo(const UrmaHandshakeReqPb &req)
{
    PerfPoint point(PerfKey::URMA_SETUP_CONNECTION);
    const HostPort requestAddress(req.address().host(), req.address().port());
    const std::string remoteConnectionId = req.client_id().empty() ? requestAddress.ToString() : req.client_id();
    std::shared_lock<std::shared_timed_mutex> l(remoteMapMutex_);
    TbbUrmaConnectionMap::accessor accessor;
    // The comm layer (zmq) has already exchanged the jfr, and we should be able to locate the entry.
    auto res = urmaConnectionMap_.find(accessor, remoteConnectionId);
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(res, K_RUNTIME_ERROR,
                                         FormatString("Failed to find jfr from %s", remoteConnectionId));

    CHECK_FAIL_RETURN_STATUS(accessor->second && accessor->second->GetUrmaJfrInfo().uniqueInstanceId ==
                                 req.urma_instance_id(), K_URMA_NEED_CONNECT, "Peer changed before segment import");
    point.RecordAndReset(PerfKey::URMA_IMPORT_REMOTE_SEGMENT);
    for (int i = 0; i < req.seg_infos_size(); i++) {
        auto &segInfo = req.seg_infos(i);
        CHECK_FAIL_RETURN_STATUS(accessor->second != nullptr, K_RUNTIME_ERROR, "Urma connection is null");
        auto rc = accessor->second->ImportRemoteSeg(segInfo, urmaResource_->GetContext(), urmaResource_->GetUrmaToken(),
                                                    importSegmentFlag_);
        if (rc.IsError()) {
            // clear import jfr and seg to reconnect next time
            urmaConnectionMap_.erase(accessor);
            LOG(ERROR) << "Failed to import remote segment, remoteConnectionId: " << remoteConnectionId
                       << ", status: " << rc.ToString();
            return rc;
        }
    }
    return Status::OK();
}

Status UrmaManager::ImportTargetJetty(const UrmaJfrInfo &remoteInfo, std::unique_ptr<UrmaTargetJetty> &targetJetty,
                                      urma_jetty_t *localJetty)
{
    LOG(INFO) << "Begin to import target jft.";
    bondp_rjetty_t bondpRemoteJetty{};
    urma_rjetty_t remoteJetty{};
    RETURN_IF_NOT_OK(BuildRemoteJetty(remoteInfo, remoteJetty));
    bondpRemoteJetty.base = remoteJetty;
    bondpRemoteJetty.jetty = localJetty;
    bondpRemoteJetty.base.flag.bs.has_drv_ext = urmaResource_->IsBonding() ? 1 : 0;
    Timer timer;
    METRIC_TIMER(metrics::KvMetricId::URMA_IMPORT_JFR);
    RETURN_IF_NOT_OK_PRINT_ERROR_MSG(
        UrmaTargetJetty::Import(urmaResource_->GetContext(), &(bondpRemoteJetty.base), urmaResource_->GetUrmaToken(),
                                targetJetty),
        FormatString("Failed to import target jetty, remoteInfo: %s", remoteInfo.ToString()));
    LOG_IF(INFO, timer.ElapsedMilliSecond() > 1)
        << "[URMA_CONNECT] Import target jetty elapsed = " << timer.ElapsedMilliSecond() << "ms"
        << ", cpuid: " << sched_getcpu() << ", remoteInfo: " << remoteInfo.ToString();
    return Status::OK();
}

Status UrmaManager::FinalizeOutboundConnection(const UrmaHandshakeRspPb &rsp)
{
    METRIC_TIMER(metrics::KvMetricId::URMA_CONNECTION_SETUP_LATENCY);
    PerfPoint point(PerfKey::URMA_FINALIZE_OUTBOUND_CONNECTION);
    CHECK_FAIL_RETURN_STATUS(rsp.has_hand_shake(), K_INVALID, "UrmaHandshakeRspPb has no hand_shake");

    const auto &handShake = rsp.hand_shake();
    UrmaJfrInfo remoteInfo;
    RETURN_IF_NOT_OK(remoteInfo.FromProto(handShake));
    LOG(INFO) << "Start import remote jetty, remote urma info: " << remoteInfo.ToString()
              << ", local address:" << localUrmaInfo_.localAddress;

    const HostPort requestAddress(handShake.address().host(), handShake.address().port());
    const std::string remoteConnectionId = requestAddress.ToString();

    std::shared_lock<std::shared_timed_mutex> l(remoteMapMutex_);
    TbbUrmaConnectionMap::accessor accessor;
    auto res = urmaConnectionMap_.insert(accessor, remoteConnectionId);
    if (!res && accessor->second != nullptr) {
        if (accessor->second->GetUrmaJfrInfo().ToString() == remoteInfo.ToString()) {
            for (const auto &info : handShake.seg_infos()) {
                RETURN_IF_NOT_OK(accessor->second->ImportRemoteSeg(info, urmaResource_->GetContext(),
                                                                   urmaResource_->GetUrmaToken(), importSegmentFlag_));
            }
            return Status::OK();
        }
        accessor->second.reset();
    }
    bool success = false;
    Raii raii([&success, &accessor, this]() {
        if (!success) {
            LOG(INFO) << "Erase outbound connection.";
            urmaConnectionMap_.erase(accessor);
        }
    });

    // Create per-connection JETTY and import remote JETTY as target JETTY
    std::shared_ptr<UrmaJetty> jetty;
    RETURN_IF_NOT_OK(urmaResource_->CreateJetty(jetty));
    std::unique_ptr<UrmaTargetJetty> targetJetty;
    RETURN_IF_NOT_OK(ImportTargetJetty(remoteInfo, targetJetty, jetty->Raw()));

    accessor->second = std::make_shared<UrmaConnection>(jetty, std::move(targetJetty), remoteInfo);
    jetty->BindConnection(accessor->second);
    auto connection = accessor->second;

    // Import remote segments
    PerfPoint segPoint(PerfKey::URMA_IMPORT_REMOTE_SEGMENT);
    for (int i = 0; i < handShake.seg_infos_size(); i++) {
        auto &segInfo = handShake.seg_infos(i);
        RETURN_IF_NOT_OK_APPEND_MSG(connection->ImportRemoteSeg(segInfo, urmaResource_->GetContext(),
                                                                urmaResource_->GetUrmaToken(), importSegmentFlag_),
                                    "Failed to import remote segment in FinalizeOutboundConnection");
    }
    segPoint.Record();
    success = true;
    point.Record();
    return Status::OK();
}

uint64_t UrmaManager::GenerateReqId()
{
    return requestId_.fetch_add(1);
}

static urma_status_t PostJettyRw(urma_jetty_t *jetty, urma_opcode_t opcode, urma_target_jetty_t *targetJetty,
                                 urma_target_seg_t *remoteSeg, urma_target_seg_t *localSeg, uint64_t remoteAddress,
                                 uint64_t localAddress, uint64_t length, urma_jfs_wr_flag_t flag, uint64_t userCtx,
                                 bool useNumaAffinity, uint32_t src_chip_id, uint32_t dst_chip_id)
{
    urma_sge_t localSge{
        .addr = localAddress, .len = static_cast<uint32_t>(length), .tseg = localSeg, .user_tseg = nullptr
    };
    urma_sge_t remoteSge{
        .addr = remoteAddress, .len = static_cast<uint32_t>(length), .tseg = remoteSeg, .user_tseg = nullptr
    };

    urma_sg_t src{};
    urma_sg_t dst{};
    if (opcode == URMA_OPC_READ) {
        src = { .sge = &remoteSge, .num_sge = 1 };
        dst = { .sge = &localSge, .num_sge = 1 };
    } else {
        src = { .sge = &localSge, .num_sge = 1 };
        dst = { .sge = &remoteSge, .num_sge = 1 };
    }

    urma_jfs_wr_t *badWr = nullptr;
    if (useNumaAffinity) {
        bondp_jfs_wr_t bondp_wr{};
        urma_jfs_wr_t *base = &bondp_wr.base;
        base->opcode = opcode;
        base->flag = flag;
        base->tjetty = targetJetty;
        base->user_ctx = userCtx;
        base->rw = { .src = src, .dst = dst, .target_hint = 0, .notify_data = 0 };
        base->next = nullptr;
        bondp_wr.src_chip_id = src_chip_id;
        bondp_wr.dst_chip_id = dst_chip_id;

        return ds_urma_post_jetty_send_wr(jetty, base, &badWr);
    } else {
        urma_jfs_wr_t wr{};
        wr.opcode = opcode;
        wr.flag = flag;
        wr.tjetty = targetJetty;
        wr.user_ctx = userCtx;
        wr.rw = { .src = src, .dst = dst, .target_hint = 0, .notify_data = 0 };
        wr.next = nullptr;
        return ds_urma_post_jetty_send_wr(jetty, &wr, &badWr);
    }
}

Status UrmaManager::UrmaWriteImpl(const UrmaWriteArgs &args, std::vector<uint64_t> &eventKeys)
{
    urma_jfs_wr_flag_t flag{};
    flag.bs.complete_enable = 1;
    const bool useNumaAffinity =
        urmaResource_->IsBonding() && IsUbNumaAffinityEnabled() && args.srcChipId != INVALID_CHIP_ID && args.dstChipId != INVALID_CHIP_ID;

    uint64_t writtenSize = 0;
    uint64_t remainSize = args.size;
    static const urma_write::Policy policy;
    const auto maxWriteSize = policy.Limit(urmaResource_->GetMaxWriteSize(), args.size);
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(maxWriteSize, K_INVALID,
                                         "Invalid URMA WRITE size, audit options or fragmentation limit");
    if (policy.bounds || policy.kib) {
        CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(args.localSeg && args.remoteSeg, K_INVALID,
                                             "URMA WRITE requires both segments");
        const auto &src = args.localSeg->seg;
        const auto &dst = args.remoteSeg->seg;
        const bool source = urma_write::RegisteredRange(src.ubva.va, src.len, args.localDataAddress, args.size);
        const bool target = urma_write::RegisteredRange(dst.ubva.va, dst.len, args.remoteDataAddress, args.size);
        if (!source || !target) {
            LOG(ERROR) << "[URMA_WRITE_REJECT] total=" << args.size << " src_len=" << src.len
                       << " dst_len=" << dst.len << " src_ok=" << source << " dst_ok=" << target;
            RETURN_STATUS(K_INVALID, "URMA WRITE exceeds registered segment");
        }
    }
    Timer timer;
    while (remainSize > 0) {
        const uint64_t writeSize = std::min(remainSize, maxWriteSize);
        const uint64_t key = GenerateReqId();
        const uint64_t remoteAddress = args.remoteDataAddress + writtenSize;
        const uint64_t localAddress = args.localDataAddress + writtenSize;
        if (policy.audit && args.localSeg && args.remoteSeg) {
            const auto &src = args.localSeg->seg;
            const auto &dst = args.remoteSeg->seg;
            LOG(INFO) << "[URMA_WRITE_AUDIT] key=" << key << " jetty=" << args.jetty->GetJettyId()
                      << " total=" << args.size << " offset=" << writtenSize << " bytes=" << writeSize
                      << " src_len=" << src.len << " dst_len=" << dst.len
                      << " src_ok=" << urma_write::RegisteredRange(src.ubva.va, src.len, localAddress, writeSize)
                      << " dst_ok=" << urma_write::RegisteredRange(dst.ubva.va, dst.len, remoteAddress, writeSize)
                      << " src_chip=" << static_cast<unsigned>(args.srcChipId)
                      << " dst_chip=" << static_cast<unsigned>(args.dstChipId) << " numa=" << useNumaAffinity;
        }
        PerfPoint pointWrite(PerfKey::URMA_WRITE_SINGLE);
        INJECT_POINT("UrmaManager.UrmaWriteError",
                     []() { return Status(K_RUNTIME_ERROR, "Injcect urma write error"); });
        RETURN_IF_NOT_OK(CreateEvent(key, args.connection, args.jetty, args.remoteAddress, writeSize,
                                     UrmaEvent::OperationType::WRITE, args.waiter));
        urma_status_t ret;
        Timer t;
        METRIC_TIMER(metrics::KvMetricId::WORKER_URMA_WRITE_LATENCY);
        auto jettyId = args.jetty->GetJettyId();
        LOG_EVERY_T(INFO, LOG_TIME_LIMIT_LEVEL1)
            << "URMA write useNumaAffinity:" << useNumaAffinity << ", src:" << static_cast<uint32_t>(args.srcChipId)
            << ", dst:" << static_cast<uint32_t>(args.dstChipId) << ", jetty id:" << jettyId
            << ", urma_inflight_wr_count:" << InflightEvents();
        if (useNumaAffinity) {
            INJECT_POINT("UrmaManager.UrmaWriteNumaAffinity");
            ret = PostJettyRw(args.jetty->Raw(), URMA_OPC_WRITE, args.targetJetty, args.remoteSeg, args.localSeg,
                              remoteAddress, localAddress, writeSize, flag, key, true, args.srcChipId, args.dstChipId);
        } else {
            ret = PostJettyRw(args.jetty->Raw(), URMA_OPC_WRITE, args.targetJetty, args.remoteSeg, args.localSeg,
                              remoteAddress, localAddress, writeSize, flag, key, false, args.srcChipId, args.dstChipId);
        }
        if (pollControl_.config.idleUs) {
            Poller(args.jetty->CompletionShard()).doorbell.Kick();
        }

        if (ret != URMA_SUCCESS) {
            DeleteEvent(key);
            RETURN_STATUS_LOG_ERROR(K_URMA_ERROR,
                                    FormatString("[URMA_WRITE]: call urma_post_jetty_send_wr failed with key: %zu, "
                                                 "ret: %d, suggest: %s",
                                                 key, ret, URMA_ERROR_SUGGEST));
        }
        auto elapsedUs = t.ElapsedMicroSecond();
        auto vlogLevel = elapsedUs > URMA_WRITE_VLOG0_LIMIT_US ? 0 : 1;
        VLOG(vlogLevel) << "[UrmaWrite] URMA finish write, cpuid:" << sched_getcpu() << ", elapsed:" << elapsedUs
                        << " us, request id:" << key << ", jetty id:" << jettyId;
        pointWrite.Record();
        remainSize -= writeSize;
        writtenSize += writeSize;
        eventKeys.emplace_back(key);
    }
    GetWorkerTimeCost().Append("Urma total write.", timer.ElapsedMilliSecond());
    return Status::OK();
}

Status UrmaManager::UrmaWritePayload(const UrmaRemoteAddrPb &urmaInfo, const uint64_t &localSegAddress,
                                     const uint64_t &localSegSize, const uint64_t &localObjectAddress,
                                     const uint64_t &readOffset, const uint64_t &readSize, const uint64_t &metaDataSize,
                                     uint8_t srcChipId, uint8_t dstChipId, bool blocking,
                                     std::vector<uint64_t> &eventKeys, std::shared_ptr<EventWaiter> waiter)
{
    eventKeys.clear();
    PerfPoint point(PerfKey::URMA_WRITE_TOTAL);
    const uint64_t segVa = urmaInfo.seg_va();
    const HostPort requestAddress(urmaInfo.request_address().host(), urmaInfo.request_address().port());
    const std::string remoteAddress = requestAddress.ToString();
    std::string remoteConnectionId = urmaInfo.client_id().empty() ? requestAddress.ToString() : urmaInfo.client_id();

    point.RecordAndReset(PerfKey::URMA_WRITE_FIND_CONNECTION);
    std::shared_lock<std::shared_timed_mutex> l(remoteMapMutex_);
    TbbUrmaConnectionMap::const_accessor constAccessor;
    // The comm layer (zmq) has already exchanged the jfr, and we should be able to locate the entry.
    auto res = urmaConnectionMap_.find(constAccessor, remoteConnectionId);
    if (!res && !urmaInfo.client_id().empty()) {
        remoteConnectionId = requestAddress.ToString();
        res = urmaConnectionMap_.find(constAccessor, remoteConnectionId);
    }
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(res, K_RUNTIME_ERROR,
                                         FormatString("Failed to find jfr from %s", remoteConnectionId));

    point.RecordAndReset(PerfKey::URMA_WRITE_FIND_REMOTE_SEGMENT);
    auto &connection = constAccessor->second;
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(connection != nullptr, K_RUNTIME_ERROR, "Urma connection is null");
    UrmaRemoteSegmentMap::const_accessor remoteSegAccessor;
    RETURN_IF_NOT_OK(connection->GetRemoteSeg(segVa, remoteSegAccessor));

    point.RecordAndReset(PerfKey::URMA_WRITE_REGISTER_LOCAL_SEGMENT);
    UrmaLocalSegmentMap::const_accessor localSegAccessor;
    RETURN_IF_NOT_OK(GetOrRegisterSegment(localSegAddress, localSegSize, localSegAccessor));
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(localSegAccessor->second != nullptr, K_RUNTIME_ERROR, "Local segment is null");

    // Get local and remote jettys.
    std::shared_ptr<UrmaJetty> jetty;
    RETURN_IF_NOT_OK(GetJettyFromConnection(connection, jetty));
    auto *targetJetty = connection->GetTargetJetty();
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(targetJetty != nullptr, K_RUNTIME_ERROR, "Write got empty remote jetty.");

    point.RecordAndReset(PerfKey::URMA_WRITE_LOOP);

    if (OsXprtPipln::IsPiplnH2DRequest(urmaInfo)) {
        OsXprtPipln::PiplnSndArgs args;
        args.jetty = jetty->Raw();
        args.tjetty = targetJetty;
        args.localAddr = localObjectAddress + readOffset + metaDataSize;
        args.localSeg = localSegAccessor->second->Raw();
        args.remoteAddr = segVa + urmaInfo.seg_data_offset() + readOffset;
        args.remoteSeg = remoteSegAccessor->second->Raw();
        args.len = readSize;
        args.serverKey = (uint32_t)(GenerateReqId() & URMA_REQID_MASK);
        args.clientKey = urmaInfo.pipeline_rh2d_req_id();

        eventKeys.emplace_back(args.serverKey);
        return OsXprtPipln::DoPiplnStep1_StartSender(args);
    }

    UrmaWriteArgs writeLoopArgs;
    writeLoopArgs.connection = connection;
    writeLoopArgs.jetty = jetty;
    writeLoopArgs.waiter = waiter;
    writeLoopArgs.remoteAddress = remoteAddress;
    writeLoopArgs.targetJetty = targetJetty;
    writeLoopArgs.remoteSeg = remoteSegAccessor->second->Raw();
    writeLoopArgs.localSeg = localSegAccessor->second->Raw();
    writeLoopArgs.remoteDataAddress = segVa + urmaInfo.seg_data_offset() + readOffset;
    writeLoopArgs.localDataAddress = localObjectAddress + readOffset + metaDataSize;
    writeLoopArgs.size = readSize;
    writeLoopArgs.srcChipId = srcChipId;
    writeLoopArgs.dstChipId = dstChipId;
    RETURN_IF_NOT_OK(UrmaWriteImpl(writeLoopArgs, eventKeys));
    point.Record();
    // If it is blocking wait, we will wait for the write to finish here.
    if (blocking) {
        auto remainingTime = []() { return reqTimeoutDuration.CalcRemainingTime(); };
        auto errorHandler = [](Status &status) { return status; };
        RETURN_IF_NOT_OK(WaitFastTransportEvent(eventKeys, remainingTime, errorHandler));
        eventKeys.clear();
    }
    return Status::OK();
}

namespace {
struct ReadWork : urma_read::ReadDescriptors<urma_jfs_wr_t, urma_sge_t, urma_read::MAX_CHAIN> {
    Status Prepare(const urma_read::Piece *pieces, size_t count, const UrmaConnection &connection,
                   urma_target_seg_t *local, size_t dstSgeLimit, uint64_t maxBytes, uint32_t orderBits,
                   urma_read::Submitted &out, const UrmaManager::NativeReadBatch *batch)
    {
        const bool planes = pieces[0].scaleDelta != 0;
        CHECK_FAIL_RETURN_STATUS(!planes || (dstSgeLimit >= 2 && maxBytes >= 584), K_INVALID, "Invalid C4 scatter");
        const bool fixed = FixedLayout(dstSgeLimit, planes);
        if (fixed) {
            const bool reused = PrepareFixed(count, planes, orderBits, URMA_OPC_READ);
#ifndef USE_URMA_MOCK
            if (orderBits && !reused) {
                for (size_t i = 0; i < count; ++i) {
                    urma_read::SetReadOrder(wrs[i].flag.bs, orderBits, i + 1 == count, i != 0, URMA_RELAX_ORDER,
                                            URMA_STRONG_ORDER);
                }
            }
#endif
            out.templateReuse = out.templatePost && reused;
        } else {
            std::fill_n(sources.begin(), count, urma_sge_t{});
            std::fill_n(destinations.begin(), count, urma_sge_t{});
            std::fill_n(wrs.begin(), count, urma_jfs_wr_t{});
        }
        std::optional<std::array<urma_read::Piece, urma_read::MAX_CHAIN>> sorted;
        if (!fixed && count > 1) {
            auto bySource = [](const auto &a, const auto &b) {
                return a.segment == b.segment ? a.source < b.source : a.segment < b.segment;
            };
            if (!std::is_sorted(pieces, pieces + count, bySource)) {
                auto &copy = sorted.emplace();
                std::copy_n(pieces, count, copy.begin());
                std::sort(copy.begin(), copy.begin() + count, bySource);
                pieces = copy.data();
            }
        }
        UrmaRemoteSegmentMap::const_accessor current;
        urma_target_seg_t *remote = nullptr;
        for (size_t i = 0; i < count; ++i) {
            const auto &piece = pieces[i];
            if (remote == nullptr || remote->seg.ubva.va != piece.segment) {
                current.release();
                if (const auto *entry = batch ? batch->Source(piece.segment) : nullptr) {
                    remote = (*entry)->second->Raw();
                } else {
                    auto rc = connection.GetRemoteSeg(piece.segment, current);
                    CHECK_FAIL_RETURN_STATUS(rc.IsOk(), K_URMA_NEED_CONNECT, "Native READ requires an imported segment");
                    remote = current->second->Raw();
                }
            }
            CHECK_FAIL_RETURN_STATUS(remote && remote->seg.ubva.va == piece.segment && piece.source >= piece.segment
                                         && piece.source - piece.segment < remote->seg.len
                                         && piece.size <= remote->seg.len - (piece.source - piece.segment),
                                     K_INVALID, "Native READ outside imported segment");
            CHECK_FAIL_RETURN_STATUS(piece.destination >= local->seg.ubva.va
                                         && piece.destination - local->seg.ubva.va < local->seg.len
                                         && piece.size <= local->seg.len - (piece.destination - local->seg.ubva.va),
                                     K_INVALID, "Native READ outside registered destination");
            if (planes) {
                const auto left = local->seg.len - (piece.destination - local->seg.ubva.va);
                CHECK_FAIL_RETURN_STATUS(piece.size == 584 && piece.scaleDelta >= 576 && piece.scaleDelta <= left - 8
                                             && piece.destination <= UINT64_MAX - piece.scaleDelta - 8,
                                         K_INVALID, "Invalid C4 scale destination");
            } else if (piece.scaleDelta) {
                return Status(K_INVALID, "Inconsistent native READ scatter");
            }
            Bind(i, piece, remote, local, planes);
        }
        if (fixed) {
            return Status::OK();
        }
        for (size_t i = 0; i < count;) {
            const auto n = urma_read::ScatterCount(pieces + i, count - i, dstSgeLimit, maxBytes);
            for (size_t j = 1; j < n; ++j) {
                sources[i].len += pieces[i + j].size;
            }
            auto &wr = wrs[numWr++];
            wr.opcode = URMA_OPC_READ;
            wr.flag.bs.complete_enable = 1;
            wr.rw.src = { .sge = &sources[i], .num_sge = 1 };
            wr.rw.dst = { .sge = &destinations[i], .num_sge = static_cast<uint32_t>(n) };
            i += n;
            wr.next = i == count ? nullptr : &wrs[numWr];
#ifndef USE_URMA_MOCK
            if (orderBits) {
                urma_read::SetReadOrder(wr.flag.bs, orderBits, i == count, numWr > 1, URMA_RELAX_ORDER,
                                        URMA_STRONG_ORDER);
            }
#endif
        }
        return Status::OK();
    }
};
}  // namespace

Status UrmaManager::BindReadDestination(const urma_read::Endpoint &peer,
                                          UrmaLocalSegmentMap::const_accessor &destination)
{
    if (peer.requireRegistered) {
        std::shared_lock<std::shared_timed_mutex> localLock(localMapMutex_);
        CHECK_FAIL_RETURN_STATUS(localSegmentMap_->find(destination, peer.localBase), K_NOT_SUPPORTED,
                                 "Native READ destination is not pre-registered on this rail");
    } else {
        RETURN_IF_NOT_OK(GetOrRegisterSegment(peer.localBase, peer.localSize, destination));
    }
    const auto &segment = destination->second;
    CHECK_FAIL_RETURN_STATUS(segment && segment->Raw() && segment->Raw()->seg.ubva.va == peer.localBase,
                             K_INVALID, "Missing native READ destination");
    return Status::OK();
}

Status UrmaManager::PinNativeRead(const urma_read::Endpoint &peer, const std::vector<urma_read::Piece> &pieces,
                                   bool uniform, NativeReadBatch &batch)
{
    CHECK_FAIL_RETURN_STATUS(!pieces.empty() && !batch.owner_, K_INVALID, "Invalid native READ batch");
    {
        std::shared_lock<std::shared_timed_mutex> lock(remoteMapMutex_);
        CHECK_FAIL_RETURN_STATUS(urmaConnectionMap_.find(batch.connection_, peer.address) && batch.connection_->second
                                     && batch.connection_->second->GetUrmaJfrInfo().uniqueInstanceId == peer.instanceId,
                                 K_URMA_NEED_CONNECT, "Native READ requires a matching peer");
    }
    RETURN_IF_NOT_OK(BindReadDestination(peer, batch.local_));
    const auto &connection = batch.connection_->second;
    const auto bind = [&](uint64_t base, auto &entry) { return connection->GetRemoteSeg(base, entry).IsOk(); };
    for (size_t i = 0; i < (uniform ? 1 : pieces.size()); ++i) {
        if (!i || pieces[i].segment != pieces[i - 1].segment) {
            CHECK_FAIL_RETURN_STATUS(batch.sources_.Bind(pieces[i].segment, bind), K_URMA_NEED_CONNECT,
                                     "Native READ requires an imported segment");
        }
    }
    RETURN_IF_NOT_OK(connection->PinNativeReadJettys(*urmaResource_, batch.jettys_));
    batch.owner_ = this;
    batch.endpoint_ = &peer;
    return Status::OK();
}

Status UrmaManager::CheckNativeReadSegments(const urma_read::Endpoint &peer,
                                             const std::vector<urma_read::Piece> &pieces, size_t begin)
{
    std::shared_lock<std::shared_timed_mutex> lock(remoteMapMutex_);
    TbbUrmaConnectionMap::const_accessor found;
    CHECK_FAIL_RETURN_STATUS(urmaConnectionMap_.find(found, peer.address) && found->second
                                 && found->second->GetUrmaJfrInfo().uniqueInstanceId == peer.instanceId,
                             K_URMA_NEED_CONNECT, "Native READ requires a matching peer");
    uint64_t previous = 0;
    for (size_t i = begin; i < pieces.size(); ++i) {
        const auto segment = pieces[i].segment;
        if (segment != previous) {
            UrmaRemoteSegmentMap::const_accessor source;
            CHECK_FAIL_RETURN_STATUS(found->second->GetRemoteSeg(segment, source).IsOk(), K_URMA_NEED_CONNECT,
                                     "Native READ requires an imported segment");
            previous = segment;
        }
    }
    if (urmaResource_->NativeReadJettys() > 1) {
        return found->second->PrepareNativeReadJettys(*urmaResource_);
    }
    return Status::OK();
}

static uint32_t RecordReadSamples(size_t initial, size_t count, bool batch)
{
    auto samples = metrics::GetHistogram(static_cast<uint16_t>(metrics::KvMetricId::URMA_INFLIGHT_WR_COUNT));
    if (batch) {
        const auto size = static_cast<uint32_t>(count);
        return samples.ObserveConsecutive(initial, size) ? size : 0;
    }
    for (size_t i = 0; i < count; ++i) {
        samples.Observe(initial + i);
    }
    return 0;
}

Status UrmaManager::RegisterReadBlock(const std::shared_ptr<NativeEventBlock> &block, urma_read::Submitted &out,
                                      size_t &created)
{
    const size_t count = block->size();
    if (nativeWrMetrics_) {
        out.metricSamples = RecordReadSamples(InflightEvents(), count, nativeBatchMetrics_);
    }
    if (nativeSlots_) {
        if (!tbbEventMap_.empty()) {
            for (size_t i = 0; i < count; ++i) {
                TbbEventMap::const_accessor prior;
                CHECK_FAIL_RETURN_STATUS(!tbbEventMap_.find(prior, out.Key(i)), K_DUPLICATED, "Duplicate event id");
            }
        }
        if (nativeSlots_->TryInsertRange(out.firstId, count, block)) {
            out.directEvents = true;
            created = count;
            return Status::OK();
        }
    }
    for (; created < count; ++created) {
        const auto key = out.Key(created);
        if (nativeSlots_) {
            std::shared_ptr<UrmaEvent> prior;
            CHECK_FAIL_RETURN_STATUS(!nativeSlots_->Find(key, prior), K_DUPLICATED, "Duplicate READ event id");
        }
        TbbEventMap::accessor item;
        CHECK_FAIL_RETURN_STATUS(tbbEventMap_.insert(item, key), K_DUPLICATED, "Duplicate event id");
        item->second = std::shared_ptr<UrmaEvent>(block, &*(*block)[created]);
    }
    return Status::OK();
}

Status UrmaManager::PostNativeReads(const urma_read::Endpoint &peer, const urma_read::Piece *pieces, size_t count,
                                    urma_read::Submitted &out, uint64_t &posts, const NativeReadBatch *batch)
{
    const auto prepareStart = peer.trace ? urma_read::TraceNowNs() : 0;
    CHECK_FAIL_RETURN_STATUS(nativeChainRoutes_ <= 1 && nativeWaitSpinUs_ <= 1000
                                 && nativeCqFold_ <= nativeChainRoutes_ && nativeGroupBlock_ <= peer.groupWait
                                 && (!nativeChainRoutes_ || (nativeRoutes_ && peer.groupWait))
                                 && (!nativeWaitSpinUs_ || peer.groupWait),
                             K_INVALID, "Invalid native READ chain routing or group wait spin");
    CHECK_FAIL_RETURN_STATUS(nativeEventMode_ <= 3 && nativeWrMetrics_ <= 1 && nativeBatchMetrics_ <= nativeWrMetrics_,
                             K_INVALID, "Invalid READ event mode or metric configuration");
    CHECK_FAIL_RETURN_STATUS(pieces && count && count <= urma_read::MAX_CHAIN && !out.count, K_INVALID,
                             "Invalid native READ chain");
    std::shared_lock<std::shared_timed_mutex> lock(remoteMapMutex_, std::defer_lock);
    TbbUrmaConnectionMap::const_accessor found;
    UrmaLocalSegmentMap::const_accessor segment;
    std::shared_ptr<UrmaConnection> connection;
    urma_target_seg_t *local;
    if (batch) {
        CHECK_FAIL_RETURN_STATUS(batch->owner_ == this && batch->endpoint_ == &peer,
                                 K_INVALID, "Mismatched native READ pin");
        connection = batch->connection_->second;
        local = batch->local_->second->Raw();
    } else {
        lock.lock();
        CHECK_FAIL_RETURN_STATUS(urmaConnectionMap_.find(found, peer.address) && found->second, K_URMA_NEED_CONNECT,
                                 "Native READ requires a connected peer");
        connection = found->second;
        CHECK_FAIL_RETURN_STATUS(connection->GetUrmaJfrInfo().uniqueInstanceId == peer.instanceId,
                                 K_URMA_NEED_CONNECT, "Stale native READ instance");
        RETURN_IF_NOT_OK(BindReadDestination(peer, segment));
        local = segment->second->Raw();
    }
    out.owner = connection;
    static const auto earlyCredit = GetUint32FromEnv("DS_NATIVE_READ_EARLY_CREDIT", 0);
    CHECK_FAIL_RETURN_STATUS(earlyCredit <= 1, K_INVALID, "Invalid DS_NATIVE_READ_EARLY_CREDIT");
    // With one destination SGE each piece costs exactly one credit. Reject before constructing a stalled chain.
    const bool early = earlyCredit && peer.dstSgeLimit == 1;
    std::shared_ptr<UrmaJetty> jetty;
    auto reserve = [&]() -> Status {
        if (urmaResource_->NativeReadJettys() > 1) {
            return connection->ReserveNativeReadJetty(*urmaResource_, count, out, jetty,
                                                       batch ? &batch->jettys_ : nullptr);
        }
        if (batch) {
            jetty = batch->jettys_.lanes[0];
            CHECK_FAIL_RETURN_STATUS(jetty->IsValid(), K_URMA_ERROR, "Connection Jetty was retired");
        } else {
            RETURN_IF_NOT_OK(GetJettyFromConnection(connection, jetty));
        }
        out.credits = std::shared_ptr<urma_read::ReadCredits>(jetty, &jetty->nativeReadCredits_);
        if (!out.credits->TryTake(count, out.sqWrLimit, &out.sqGranted)) {
            out.blockedCredits = count;
            return Status(K_TRY_AGAIN, "Native READ send queue full");
        }
        return Status::OK();
    };
    urma_read::UnpostedRead pending(out, [this](uint64_t key) { DeleteEvent(key); });
    uint64_t laneNs = 0;
    auto admit = [&]() -> Status {
        const auto start = peer.trace ? urma_read::TraceNowNs() : 0;
        RETURN_IF_NOT_OK(reserve());
        pending.reserved = count;
        out.earlyCredit = early;
        if (peer.trace) {
            laneNs = urma_read::TraceNowNs() - start;
        }
        return Status::OK();
    };
    if (early) {
        RETURN_IF_NOT_OK(admit());
    }
    auto &created = pending.created;
    out.templatePost = peer.wrTemplate && ReadWork::FixedLayout(peer.dstSgeLimit, pieces[0].scaleDelta != 0);
    urma_read::ReadScratch<ReadWork> scratch(out.templatePost);
    auto &work = scratch.Get();
    RETURN_IF_NOT_OK(work.Prepare(pieces, count, *connection, local, peer.dstSgeLimit,
                                  std::min<uint64_t>(MaxNativeReadBytes(), UINT32_MAX), pollControl_.config.orderBits,
                                  out, batch));
    count = work.numWr;
    if (peer.groupWait && count > 1) {
        using Group = urma_read::CompletionGroup<Event>;
        out.group = nativeGroupBlock_ ? Group::NewInBlock(count, peer)
                                      : std::make_shared<Group>(count, peer.address, peer.instanceId, peer.lazyWake);
    }
    if (peer.trace) {
        out.trace = std::make_shared<urma_read::ChainTrace>(count, peer.queueStats);
    }
    if (!early) {
        RETURN_IF_NOT_OK(admit());
    }
    if (out.trace) {
        out.trace->laneAcquire = laneNs;
        out.trace->prepareNs = urma_read::TraceNowNs() - prepareStart - laneNs;
    }
    auto *target = connection->GetTargetJetty();
    auto *raw = jetty->Raw();
    CHECK_FAIL_RETURN_STATUS(target && raw,
                             K_URMA_ERROR, "Missing native READ endpoint");
#ifndef USE_URMA_MOCK
    CHECK_FAIL_RETURN_STATUS(peer.dstSgeLimit == 1 || peer.dstSgeLimit <= raw->jetty_cfg.jfs_cfg.max_sge,
                             K_NOT_SUPPORTED, "Native READ scatter exceeds the jetty SGE limit");
#else
    CHECK_FAIL_RETURN_STATUS(peer.dstSgeLimit == 1, K_NOT_SUPPORTED, "Mock READ does not support scatter");
#endif
    out.jettyId = jetty->GetJettyId();
    if (out.trace) {
        out.trace->shard = jetty->CompletionShard();
    }
    const auto buildStart = out.trace ? urma_read::TraceNowNs() : 0;
    const bool compact = nativeRoutes_ && out.group;
    const auto routeBase = compact ? urma_read::ReserveRouteIds(requestId_, count, UINT64_MAX, true,
                                                                  nativeChainRoutes_ != 0) : 0;
    const auto firstId = compact ? routeBase : requestId_.fetch_add(count, std::memory_order_relaxed);
    out.firstId = firstId;
    const bool grouped = nativeEventMode_ && out.group;
    if (compact) {
        CHECK_FAIL_RETURN_STATUS(jetty->IsValid(), K_URMA_ERROR, "Urma jetty is invalid");
        const bool checkLegacy = !tbbEventMap_.empty();
        for (size_t i = 0; i < count; ++i) {
            auto &wr = work.wrs[i];
            wr.tjetty = target;
            wr.user_ctx = firstId + i;
            if (checkLegacy) {
                TbbEventMap::const_accessor prior;
                CHECK_FAIL_RETURN_STATUS(!tbbEventMap_.find(prior, out.Key(i)), K_DUPLICATED, "Duplicate event id");
            }
        }
        const auto indexStart = out.trace ? urma_read::TraceNowNs() : 0;
        const auto initial = nativeWrMetrics_ ? InflightEvents() : 0;
        const auto state = nativeRoutes_->Insert(firstId, count, jetty, out.group, out.trace,
                                                 GetSteadyClockTimeStampUs(),
                                                 [&](size_t i) { return work.wrs[i].rw.src.sge->len; });
        CHECK_FAIL_RETURN_STATUS(state != NativeRoutes::Registration::INVALID, K_DUPLICATED, "Invalid READ route");
        if (state == NativeRoutes::Registration::REGISTERED) {
            out.compactEvents = true;
            created = count;
            if (nativeWrMetrics_) {
                out.metricSamples = RecordReadSamples(initial, count, nativeBatchMetrics_);
            }
            if (out.trace) {
                out.trace->eventRoutes = 1;
                out.trace->eventIndexNs = urma_read::TraceNowNs() - indexStart;
            }
        }
    }
    if (grouped && !out.compactEvents) {
        auto block = std::make_shared<NativeEventBlock>(count);
        for (size_t i = 0; i < count; ++i) {
            auto &wr = work.wrs[i];
            wr.tjetty = target;
            wr.user_ctx = firstId + i;
            auto &event = (*block)[i].emplace(wr.user_ctx, jetty, std::string{}, std::string{}, wr.rw.src.sge->len,
                                              UrmaEvent::OperationType::READ, nullptr);
            event.AttachReadGroup(out.group, i);
            if (out.trace) {
                event.AttachReadTrace(out.trace, i);
            }
        }
        CHECK_FAIL_RETURN_STATUS(jetty->IsValid(), K_URMA_ERROR, "Urma jetty is invalid");
        const auto indexStart = out.trace ? urma_read::TraceNowNs() : 0;
        auto registered = RegisterReadBlock(block, out, created);
        RETURN_IF_NOT_OK(registered);
        if (out.trace) {
            out.trace->eventAllocNs = indexStart - buildStart;
            out.trace->eventIndexNs = urma_read::TraceNowNs() - indexStart;
        }
    } else if (!grouped) {
        for (; created < count; ++created) {
            auto &wr = work.wrs[created];
            wr.tjetty = target;
            wr.user_ctx = firstId + created;
            RETURN_IF_NOT_OK(CreateEvent(wr.user_ctx, connection, jetty, peer.address, wr.rw.src.sge->len,
                                         UrmaEvent::OperationType::READ, nullptr, &out, created));
        }
    }
    if (out.trace) {
        out.trace->scope.prepareBegin = prepareStart;
        out.trace->scope.eventBegin = buildStart;
        out.trace->scope.eventEnd = urma_read::TraceNowNs();
        out.trace->eventBuildNs = out.trace->scope.eventEnd - buildStart;
        out.trace->eventBlocks = grouped;
        out.trace->eventEntries = (out.directEvents || out.compactEvents) ? 0 : created;
        out.trace->wrMetricSamples = nativeWrMetrics_ ? created : 0;
    }
    urma_jfs_wr_t *bad = nullptr;
    ++posts;
    if (out.trace) {
        out.trace->postBegin = urma_read::TraceNowNs();
    }
    scratch.BeforePost();
    auto *provider = peer.scope && out.trace ? &out.trace->scope.provider : nullptr;
    if (provider) {
        provider->begin = urma_read::TraceNowNs();
    }
    const auto code = ds_urma_post_jetty_send_wr(raw, work.wrs.data(), &bad);
    if (provider) {
        provider->end = urma_read::TraceNowNs();
    }
    if (pollControl_.config.spin == 2) {
        Poller(jetty->CompletionShard()).doorbell.Kick();
    }
    if (out.trace) {
        out.trace->postEnd = urma_read::TraceNowNs();
    }
    out.count = urma_read::Accepted(work.wrs.data(), count, bad, code == URMA_SUCCESS);
    work.Account(out);
    scratch.AfterPost(code == URMA_SUCCESS && !bad && out.count == count);
    CHECK_FAIL_RETURN_STATUS(code == URMA_SUCCESS && !bad, K_URMA_ERROR, "Native READ chain post failed");
    return Status::OK();
}

Status UrmaManager::WaitNativeReads(const urma_read::Submitted &submitted, const std::function<int64_t()> &remainingMs,
                                    uint64_t &completed)
{
    const auto start = submitted.trace ? urma_read::TraceNowNs() : 0;
    auto *scope = submitted.trace ? &submitted.trace->scope : nullptr;
    if (nativeWaitSpinUs_ && submitted.group && !submitted.group->Ready() && remainingMs() > 0) {
        const auto spinBegin = scope ? urma_read::TraceNowNs() : 0;
        submitted.group->SpinUntilReady(submitted.count, nativeWaitSpinUs_);
        if (scope) {
            scope->spun = true;
            scope->spinHit = submitted.group->Ready();
            scope->spinNs = urma_read::TraceNowNs() - spinBegin;
        }
    }
    const bool drained = submitted.group && submitted.group->Success(submitted.count, remainingMs(),
                                                                      scope ? &scope->waitCalled : nullptr);
    const auto reap = submitted.trace ? urma_read::TraceNowNs() : 0;
    if (submitted.trace) {
        submitted.trace->scope.waitBegin = start;
    }
    if (submitted.trace && submitted.group) {
        submitted.trace->groupWaitNs = reap - start;
    }
    if (drained) {
        const bool erased = submitted.compactEvents
                                ? nativeRoutes_->EraseChain(submitted.firstId, submitted.count)
                                : submitted.directEvents
                                      && nativeSlots_->EraseRange(submitted.firstId, submitted.count);
        if (!erased) {
            for (size_t i = 0; i < submitted.count; ++i) {
                DeleteEvent(submitted.Key(i));
            }
        }
        if (submitted.trace) {
            submitted.trace->scope.reapBegin = reap;
            submitted.trace->scope.reapEnd = urma_read::TraceNowNs();
            submitted.trace->eventReapNs = submitted.trace->scope.reapEnd - reap;
        }
        submitted.credits->Release(submitted.count);
        completed += submitted.count;
        return Status::OK();
    }
    // Partial posts, failed CQEs and timeouts must retain the per-WR cleanup and diagnostics.
    Status result;
    size_t settled = 0;
    for (size_t i = 0; i < submitted.count; ++i) {
        auto rc = WaitToFinish(submitted.Key(i), remainingMs());
        settled += rc.IsOk() || rc.GetCode() == K_URMA_ERROR;
        if (rc.IsOk()) {
            ++completed;
        } else if (result.IsOk()) {
            result = rc;
        }
    }
    // Unknown completions keep their slots quarantined until Jetty replacement.
    if (settled) {
        submitted.credits->Release(settled);
    }
    if (result.IsError()) {
        std::lock_guard<std::mutex> lock(retainedDestinationsMutex_);
        retainedReadConnections_.emplace(submitted.owner.get(), submitted.owner);
    }
    return result;
}

Status UrmaManager::UrmaRead(const UrmaRemoteAddrPb &urmaInfo, const uint64_t &localSegAddress,
                             const uint64_t &localSegSize, const uint64_t &localObjectAddress, const uint64_t &dataSize,
                             const uint64_t &metaDataSize, std::vector<uint64_t> &keys)
{
    keys.clear();
    const uint64_t segVa = urmaInfo.seg_va();
    const HostPort requestAddress(urmaInfo.request_address().host(), urmaInfo.request_address().port());
    const std::string remoteAddress = requestAddress.ToString();
    std::string remoteConnectionId = urmaInfo.client_id().empty() ? requestAddress.ToString() : urmaInfo.client_id();
    std::shared_lock<std::shared_timed_mutex> l(remoteMapMutex_);
    TbbUrmaConnectionMap::const_accessor constAccessor;
    // The comm layer (zmq) has already exchanged the jfr, and we should be able to locate the entry.
    auto res = urmaConnectionMap_.find(constAccessor, remoteConnectionId);
    if (!res && !urmaInfo.client_id().empty()) {
        remoteConnectionId = requestAddress.ToString();
        res = urmaConnectionMap_.find(constAccessor, remoteConnectionId);
    }
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(res, K_RUNTIME_ERROR,
                                         FormatString("Failed to find jfr from %s", remoteConnectionId));
    auto &connection = constAccessor->second;
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(connection != nullptr, K_RUNTIME_ERROR, "Urma connection is null");
    UrmaRemoteSegmentMap::const_accessor remoteSegAccessor;
    RETURN_IF_NOT_OK(connection->GetRemoteSeg(segVa, remoteSegAccessor));

    UrmaLocalSegmentMap::const_accessor localSegAccessor;
    RETURN_IF_NOT_OK(GetOrRegisterSegment(localSegAddress, localSegSize, localSegAccessor));

    urma_jfs_wr_flag_t flag{};
    flag.bs.complete_enable = 1;

    std::shared_ptr<UrmaJetty> jetty;
    RETURN_IF_NOT_OK(GetJettyFromConnection(connection, jetty));
    auto *targetJetty = connection->GetTargetJetty();
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(targetJetty != nullptr, K_RUNTIME_ERROR, "Read got empty remote jetty.");

    uint64_t readOffset = 0;
    uint64_t remainSize = dataSize;
    while (remainSize > 0) {
        const uint64_t readSize = std::min(remainSize, urmaResource_->GetMaxReadSize());
        const uint64_t key = GenerateReqId();
        CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(localSegAccessor->second != nullptr, K_RUNTIME_ERROR,
                                             "Local segment is null");
        RETURN_IF_NOT_OK(CreateEvent(key, connection, jetty, remoteAddress, readSize, UrmaEvent::OperationType::READ));
        urma_status_t ret = PostJettyRw(
            jetty->Raw(), URMA_OPC_READ, targetJetty, remoteSegAccessor->second->Raw(), localSegAccessor->second->Raw(),
            segVa + urmaInfo.seg_data_offset() + readOffset, localObjectAddress + metaDataSize + readOffset, readSize,
            flag, key, false, INVALID_CHIP_ID, INVALID_CHIP_ID);
        if (pollControl_.config.idleUs) {
            Poller(jetty->CompletionShard()).doorbell.Kick();
        }
        if (ret != URMA_SUCCESS) {
            DeleteEvent(key);
            RETURN_STATUS_LOG_ERROR(K_URMA_ERROR,
                                    FormatString("[URMA_READ]: call urma_post_jetty_send_wr failed with key: %zu, "
                                                 "ret: %d, suggest: %s",
                                                 key, ret, URMA_ERROR_SUGGEST));
        }

        remainSize -= readSize;
        readOffset += readSize;

        keys.emplace_back(key);
    }
    return Status::OK();
}

void UrmaManager::RetainGatherDestination(const std::shared_ptr<ShmUnit> &destination)
{
    if (destination != nullptr) {
        std::lock_guard<std::mutex> lock(retainedDestinationsMutex_);
        retainedDestinations_.emplace_back(destination);
        retainedDestinationBytes_ += destination->size;
        LOG_FIRST_AND_EVERY_N(WARNING, K_URMA_WARNING_LOG_EVERY_N)
            << "URMA destinations retained until teardown: count=" << retainedDestinations_.size()
            << ", logicalBytes=" << retainedDestinationBytes_;
    }
}

Status UrmaManager::WaitGather(std::vector<uint64_t> &eventKeys, const std::shared_ptr<void> &sourceGuard)
{
    size_t outstanding = 0;
    Status firstError;
    for (auto key : eventKeys) {
        const auto timeout = std::max<int64_t>(0, reqTimeoutDuration.CalcRemainingTime());
        auto rc = WaitToFinish(key, timeout, true);
        if (rc.IsOk() || rc.GetCode() == K_URMA_ERROR) {
            if (firstError.IsOk() && rc.IsError()) {
                firstError = rc;
            }
            continue;
        }
        // Serialize with the completion poller so a late CQE releases the pinned source exactly once.
        TbbEventMap::accessor record;
        if (tbbEventMap_.find(record, key)) {
            auto event = record->second;
            if (event->RetainGatherSource(sourceGuard)) {
                eventKeys[outstanding++] = key;
            } else {
                if (firstError.IsOk() && event->IsFailed()) {
                    firstError = HandleUrmaEvent(key, event);
                }
                tbbEventMap_.erase(record);
            }
        } else {
            eventKeys[outstanding++] = key;
        }
    }
    eventKeys.resize(outstanding);
    CHECK_FAIL_RETURN_STATUS(outstanding == 0, K_URMA_WAIT_TIMEOUT,
                             FormatString("Completion unconfirmed for %zu potentially submitted gather WRs", outstanding));
    return firstError;
}

Status UrmaManager::UrmaGatherWrite(const RemoteSegInfo &remoteInfo, const std::vector<LocalSgeInfo> &objInfos,
                                    bool blocking, std::vector<uint64_t> &eventKeys,
                                    const std::shared_ptr<void> &sourceGuard)
{
    eventKeys.clear();
    RETURN_OK_IF_TRUE(objInfos.empty());
    RETURN_RUNTIME_ERROR_IF_NULL(sourceGuard);
    auto segVa = remoteInfo.segAddr;
    const HostPort requestAddress(remoteInfo.host, remoteInfo.port);
    const std::string remoteAddress = requestAddress.ToString();
    const std::string remoteConnectionId = requestAddress.ToString();
    std::shared_lock<std::shared_timed_mutex> l(remoteMapMutex_);
    TbbUrmaConnectionMap::const_accessor constAccessor;
    auto res = urmaConnectionMap_.find(constAccessor, remoteConnectionId);
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(res, K_RUNTIME_ERROR,
                                         FormatString("Failed to find jfr from %s", remoteConnectionId));
    auto &connection = constAccessor->second;
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(connection != nullptr, K_RUNTIME_ERROR, "Urma connection is null");
    CHECK_FAIL_RETURN_STATUS(!remoteInfo.packedInstance || connection->GetUrmaJfrInfo().uniqueInstanceId
                                 == *remoteInfo.packedInstance, K_URMA_NEED_CONNECT, "Packed peer changed");
    UrmaRemoteSegmentMap::const_accessor remoteSegAccessor;
    RETURN_IF_NOT_OK(connection->GetRemoteSeg(segVa, remoteSegAccessor));
    const auto sgeNum = objInfos.size();
    auto *dest = remoteSegAccessor->second->Raw();
    CHECK_FAIL_RETURN_STATUS(dest != nullptr && dest->seg.len <= UINT64_MAX - segVa
                                 && remoteInfo.segOffset <= dest->seg.len,
                             K_INVALID, "Invalid gather destination range");
    const auto destAvailable = dest->seg.len - remoteInfo.segOffset;
    CHECK_FAIL_RETURN_STATUS(remoteInfo.ValidGatherCount(sgeNum), K_INVALID, "Invalid packed gather size");
    const auto wrSgeMaxNum = remoteInfo.GatherSgeLimit();
    const auto dstSgeNum = (sgeNum - 1) / wrSgeMaxNum + 1;
    const bool large = sgeNum > 256 || dstSgeNum > 32;
    urma_sge_t srcInline[large ? 1 : sgeNum];
    urma_sge_t dstInline[large ? 1 : dstSgeNum];
    urma_jfs_wr_t wrInline[large ? 1 : dstSgeNum];
    std::unique_ptr<urma_sge_t[]> sges(large ? new urma_sge_t[sgeNum + dstSgeNum] : nullptr);
    std::unique_ptr<urma_jfs_wr_t[]> wrs(large ? new urma_jfs_wr_t[dstSgeNum] : nullptr);
    auto *srcSgeList = large ? sges.get() : srcInline;
    auto *dstSgeList = large ? sges.get() + sgeNum : dstInline;
    auto *wrList = large ? wrs.get() : wrInline;
    urma_jfs_wr_flag_t flag = { .value = 0 };
    flag.bs.complete_enable = 1;
    flag.bs.inline_flag = 0;
    uint64_t totalWriteSize = 0;
    std::shared_ptr<UrmaJetty> jetty;
    RETURN_IF_NOT_OK(GetJettyFromConnection(connection, jetty));
    INJECT_POINT("UrmaManager.GatherWriteError", []() { return Status(K_RUNTIME_ERROR, "Injcect urma wait error"); });
    auto *targetJetty = connection->GetTargetJetty();
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(targetJetty != nullptr, K_RUNTIME_ERROR, "Gather write got empty remote jetty.");
    UrmaLocalSegmentMap::const_accessor segment;
    uint64_t lastBase = 0;
    uint64_t lastSize = 0;
    size_t output = 0;
    for (size_t dstSgeIdx = 0, input = 0; dstSgeIdx < dstSgeNum; ++dstSgeIdx) {
        uint64_t singleDstWriteSize = 0;
        const size_t firstOutput = output;
        const size_t endInput = std::min(sgeNum, input + wrSgeMaxNum);
        for (; input < endInput; ++input) {
            const auto &ele = objInfos[input];
            if (segment.empty() || ele.segAddr != lastBase || ele.segSize != lastSize) {
                segment.release();
                RETURN_IF_NOT_OK(GetOrRegisterSegment(ele.segAddr, ele.segSize, segment));
                CHECK_FAIL_RETURN_STATUS(segment->second != nullptr, K_RUNTIME_ERROR, "Local segment is null");
                lastBase = ele.segAddr;
                lastSize = ele.segSize;
            }
            CHECK_FAIL_RETURN_STATUS(ele.writeSize <= std::numeric_limits<uint32_t>::max() - singleDstWriteSize,
                                     K_INVALID, "Gather write exceeds the destination SGE length limit");
            CHECK_FAIL_RETURN_STATUS(ele.segSize <= UINT64_MAX - ele.segAddr
                                         && ele.sgeAddr >= ele.segAddr && ele.sgeAddr - ele.segAddr <= ele.segSize,
                                     K_INVALID, "Gather source is outside its registered segment");
            const auto available = ele.segSize - (ele.sgeAddr - ele.segAddr);
            CHECK_FAIL_RETURN_STATUS(ele.metaDataSize <= available && ele.readOffset <= available - ele.metaDataSize
                                         && ele.writeSize <= available - ele.metaDataSize - ele.readOffset,
                                     K_INVALID, "Gather range is outside its registered segment");
            const auto addr = ele.sgeAddr + ele.metaDataSize + ele.readOffset;
            const auto len = static_cast<uint32_t>(ele.writeSize);
            auto *registered = segment->second->Raw();
            auto *previous = output == firstOutput ? nullptr : &srcSgeList[output - 1];
            const bool fold = !remoteInfo.packedSgeLimit
                              || (remoteInfo.packedLegacyFold && input && objInfos[input - 1].sgeAddr == ele.sgeAddr);
            if (fold && previous != nullptr && previous->tseg == registered && addr >= previous->addr
                && addr - previous->addr == previous->len) {
                previous->len += len;
            } else {
                srcSgeList[output++] = { .addr = addr, .len = len, .tseg = registered, .user_tseg = nullptr };
            }
            singleDstWriteSize += len;
        }
        urma_sg_t srcSg = { .sge = &srcSgeList[firstOutput], .num_sge = static_cast<uint32_t>(output - firstOutput) };
        CHECK_FAIL_RETURN_STATUS(singleDstWriteSize <= destAvailable - totalWriteSize, K_INVALID,
                                 "Gather range is outside its destination segment");
        dstSgeList[dstSgeIdx] = { .addr = segVa + remoteInfo.segOffset + totalWriteSize,
                                  .len = static_cast<uint32_t>(singleDstWriteSize),
                                  .tseg = dest,
                                  .user_tseg = nullptr };
        totalWriteSize += singleDstWriteSize;
        urma_sg_t dstSg = { .sge = &dstSgeList[dstSgeIdx], .num_sge = 1 };
        urma_rw_wr_t rw = { .src = srcSg, .dst = dstSg, .target_hint = 0, .notify_data = 0 };
        const uint64_t key = GenerateReqId();
        auto &wr = wrList[dstSgeIdx];
        wr.opcode = URMA_OPC_WRITE;
        wr.flag = flag;
        wr.tjetty = targetJetty;
        wr.user_ctx = key;
        wr.rw = rw;
        wr.next = NULL;
        if (dstSgeIdx > 0) {
            wrList[dstSgeIdx - 1].next = &wrList[dstSgeIdx];
        }
    }
    segment.release();
    if (remoteInfo.packedWaiter) {
        // Other RPCs and native READs can share this SQ. The final CQE returns its
        // credits even when the issuer is still trying to fill another slot.
        auto &credits = jetty->nativeReadCredits_;
        while (!credits.TryTake(dstSgeNum)) {
            const auto ms = reqTimeoutDuration.CalcRemainingTime();
            CHECK_FAIL_RETURN_STATUS(jetty->IsValid() && credits.WaitForRetry(dstSgeNum, ms), K_TRY_AGAIN,
                                     "Packed WRITE send credits unavailable");
        }
        remoteInfo.packedWaiter->HoldUntilReady(std::shared_ptr<void>(
            jetty.get(), [jetty, dstSgeNum](void *) { jetty->nativeReadCredits_.Release(dstSgeNum); }));
    }
    eventKeys.reserve(dstSgeNum);
    for (size_t i = 0; i < dstSgeNum; ++i) {
        auto key = wrList[i].user_ctx;
        auto rc = CreateEvent(key, connection, jetty, remoteAddress, dstSgeList[i].len,
                              UrmaEvent::OperationType::WRITE, remoteInfo.packedWaiter);
        if (rc.IsError()) {
            for (auto prepared : eventKeys) {
                DeleteEvent(prepared);
            }
            eventKeys.clear();
            return rc;
        }
        eventKeys.emplace_back(key);
    }
    urma_jfs_wr_t *bad_wr = NULL;
    Timer timer;
    auto ret = ds_urma_post_jetty_send_wr(jetty->Raw(), &wrList[0], &bad_wr);
    if (pollControl_.config.idleUs) {
        Poller(jetty->CompletionShard()).doorbell.Kick();
    }
    GetWorkerTimeCost().Append("Urma gather write.", timer.ElapsedMilliSecond());
    if (ret != URMA_SUCCESS || bad_wr != nullptr) {
        // The provider identifies the first rejected WR. A missing or foreign pointer leaves every WR uncertain.
        size_t accepted = 0;
        while (accepted < dstSgeNum && (ret == URMA_SUCCESS || bad_wr != &wrList[accepted])) {
            ++accepted;
        }
        for (size_t i = accepted; i < dstSgeNum; ++i) {
            DeleteEvent(eventKeys[i]);
        }
        eventKeys.resize(accepted);
        RETURN_IF_NOT_OK(WaitGather(eventKeys, sourceGuard));
        RETURN_STATUS_LOG_ERROR(K_URMA_ERROR,
                                FormatString("[URMA_WRITE]: call urma_post_jetty_send_wr failed, ret: %d, "
                                             "suggest: %s",
                                             ret, URMA_ERROR_SUGGEST));
    }
    if (remoteInfo.packedSgeLimit) {
        VLOG(1) << "HiSparse packed URMA post wrs=" << dstSgeNum << " sges=" << output
                << " bytes=" << totalWriteSize;
    }
    if (blocking) {
        return WaitGather(eventKeys, sourceGuard);
    }
    return Status::OK();
}

Status UrmaManager::RemoveRemoteResources(const std::string &connectionKey, bool removeLocalJfr)
{
    bool removed = false;

    TbbUrmaConnectionMap::accessor connectionAccessor;
    if (urmaConnectionMap_.find(connectionAccessor, connectionKey)) {
        LOG(INFO) << "Remove UrmaConnection for " << connectionKey;
        auto &connection = connectionAccessor->second;
        if (connection != nullptr) {
            RETURN_IF_NOT_OK(connection->ModifyJettyToError(*urmaResource_));
        }
        urmaConnectionMap_.erase(connectionAccessor);
        removed = true;
    }

    std::string recvKey = BuildLocalJettyKey(connectionKey, JettyType::RECV);
    if (removeLocalJfr) {
        TbbJettyMap::accessor jettyAccessor;
        if (localJettyMap_.find(jettyAccessor, recvKey)) {
            LOG(INFO) << "Remove local Jetty for " << recvKey;
            localJettyMap_.erase(jettyAccessor);
            removed = true;
        }
    }

    if (!removed) {
        const auto msg = FormatString(
            "Skip removing URMA resources, connection key %s not found; may be already "
            "cleaned up or not established",
            connectionKey.c_str());
        LOG(INFO) << msg;
        RETURN_STATUS(K_NOT_FOUND, msg);
    }
    return Status::OK();
}

Status UrmaManager::RemoveRemoteDevice(const std::string &deviceId)
{
    for (auto &rail : packedRails_) {
        LOG_IF_ERROR(rail->RemoveRemoteDevice(deviceId), "Failed to remove secondary URMA connection");
    }
    return RemoveRemoteResources(deviceId, false);
}

Status UrmaManager::StrToEid(const std::string &eid, urma_eid_t &out)
{
    CHECK_FAIL_RETURN_STATUS(eid.size() == URMA_EID_SIZE, K_RUNTIME_ERROR,
                             FormatString("Eid size mismatch, expected: %d, actual: %d", URMA_EID_SIZE, eid.size()));
    auto rc = memcpy_s(out.raw, URMA_EID_SIZE, eid.data(), eid.size());
    CHECK_FAIL_RETURN_STATUS(rc == EOK, K_RUNTIME_ERROR,
                             FormatString("Unable to copy %d bytes, rc = %d, errno = %d", URMA_EID_SIZE, rc, errno));
    return Status::OK();
}

Status UrmaManager::CheckUrmaConnectionStable(const std::string &hostAddress, const std::string &instanceId)
{
    TbbUrmaConnectionMap::const_accessor constAccessor;
    auto res = urmaConnectionMap_.find(constAccessor, hostAddress);
    if (!res) {
        LOG_FIRST_AND_EVERY_N(WARNING, K_URMA_WARNING_LOG_EVERY_N)
            << "[URMA_NEED_CONNECT] No existing connection for remoteAddress: " << hostAddress
            << ", remoteInstanceId=" << (instanceId.empty() ? "UNKNOWN" : instanceId) << ", requires creation.";
        RETURN_STATUS(K_URMA_NEED_CONNECT, "No existing connection requires creation.");
    }
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(
        constAccessor->second != nullptr, K_RUNTIME_ERROR,
        FormatString("Urma connection is null. remoteAddress=%s, remoteInstanceId=%s", hostAddress.c_str(),
                     instanceId.empty() ? "UNKNOWN" : instanceId.c_str()));
    if (!instanceId.empty()) {
        const auto &cachedInstanceId = constAccessor->second->GetUrmaJfrInfo().uniqueInstanceId;
        if (cachedInstanceId != instanceId) {
            LOG_FIRST_AND_EVERY_N(WARNING, K_URMA_WARNING_LOG_EVERY_N)
                << "[URMA_NEED_CONNECT] Connection stale for remoteAddress: " << hostAddress
                << ", cachedRemoteInstanceId=" << cachedInstanceId << ", requestRemoteInstanceId=" << instanceId
                << ", need reconnect.";
            RETURN_STATUS(K_URMA_NEED_CONNECT, "Urma connect has disconnected and needs to be reconnected!");
        }
        return Status::OK();
    }
    LOG_FIRST_AND_EVERY_N(WARNING, K_URMA_WARNING_LOG_EVERY_N)
        << "[URMA_NEED_CONNECT] Connection unstable for remoteAddress: " << hostAddress
        << ", remoteInstanceId=UNKNOWN, need to reconnect.";
    RETURN_STATUS(K_URMA_NEED_CONNECT, "Urma connect unstable, need to reconnect!");
}

Status UrmaManager::ExchangeJfr(const UrmaHandshakeReqPb &req, UrmaHandshakeRspPb &rsp)
{
    UrmaJfrInfo urmaInfo;
    RETURN_IF_NOT_OK(urmaInfo.FromProto(req));
    LOG(INFO) << "Start import remote jetty, remote urma info: " << urmaInfo.ToString()
              << ", local address:" << localUrmaInfo_.localAddress;
    // Only import remote jetty or segment for the remote node or client.
    if (localUrmaInfo_.localAddress != urmaInfo.localAddress || !req.client_id().empty() || clientMode_) {
        uint32_t localJettyId = 0;
        METRIC_TIMER(metrics::KvMetricId::URMA_CONNECTION_SETUP_LATENCY);
        RETURN_IF_NOT_OK(ImportRemoteJetty(urmaInfo, localJettyId));
        RETURN_IF_NOT_OK(ImportRemoteInfo(req));

        // Always populate response with local Jetty ID for the reverse connection
        auto localInfo = localUrmaInfo_;
        localInfo.jfrId = localJettyId;
        localInfo.ToProto(*rsp.mutable_hand_shake());
        RETURN_IF_NOT_OK(GetSegmentInfo(rsp));
    }
    // Record the client entity id for clean up purposes.
    if (!req.client_id().empty()) {
        std::lock_guard<std::mutex> lock(clientIdMutex_);
        clientIdMapping_[ClientKey::Intern(req.client_entity_id())] = req.client_id();
    }
    return Status::OK();
}

void UrmaManager::SetClientUrmaConfig(FastTransportMode urmaMode, uint64_t transportSize)
{
    // Note: The parameter needs to be consistent in the same client process.
    if (urmaMode == FastTransportMode::UB) {
        FLAGS_enable_urma = true;
        FLAGS_enable_ub_numa_affinity = true;
        UrmaManager::clientMode_ = true;
        uint64_t expected = DEFAULT_TRANSPORT_MEM_SIZE;
        if (UrmaManager::ubTransportMemSize_.compare_exchange_strong(expected, transportSize)) {
            LOG(INFO) << "Set client UB transport memory size to " << transportSize;
        } else {
            LOG(WARNING) << FormatString(
                "Try to set client UB transport memory size to %lu, but it is already set to %lu", transportSize,
                UrmaManager::ubTransportMemSize_);
        }
#ifdef BUILD_PIPLN_H2D
        // pipeline h2d flag should be set for client to init pipeline env
        FLAGS_enable_pipeline_h2d = true;
#endif
        // FLAGS_urma_connection_size is deprecated; JFS/JFR are created per-connection.
    }
}

Status UrmaManager::RemoveRemoteClient(ClientKey clientEntityId)
{
    for (auto &rail : packedRails_) {
        auto rc = rail->RemoveRemoteClient(clientEntityId);
        if (rc.GetCode() != K_NOT_FOUND) {
            LOG_IF_ERROR(rc, "Failed to remove secondary URMA client");
        }
    }
    std::string remoteConnectionId;
    {
        std::lock_guard<std::mutex> lock(clientIdMutex_);
        auto it = clientIdMapping_.find(clientEntityId);
        if (it == clientIdMapping_.end()) {
            RETURN_STATUS(K_NOT_FOUND, FormatString("Cannot find remote connection for client entity id: %s",
                                                    clientEntityId.Data()));
        }
        remoteConnectionId = it->second;
        clientIdMapping_.erase(it);
    }
    LOG(INFO) << "Remove URMA resources for client " << clientEntityId << ", connection key " << remoteConnectionId;
    return RemoveRemoteResources(remoteConnectionId, true);
}

bool UrmaManager::HasRemoteClient(ClientKey clientEntityId)
{
    std::lock_guard<std::mutex> lock(clientIdMutex_);
    return clientIdMapping_.find(clientEntityId) != clientIdMapping_.end();
}

const std::string &UrmaManager::GetClientId()
{
    return clientId_;
}

uint64_t UrmaManager::GetUBMaxGetDataSize()
{
    return ubMaxGetDataSize_;
}

uint64_t UrmaManager::GetUBMaxSetBufferSize()
{
    return ubMaxSetBufferSize_;
}

}  // namespace datasystem
