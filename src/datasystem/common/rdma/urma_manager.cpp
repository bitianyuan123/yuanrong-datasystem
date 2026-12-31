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
#include "datasystem/common/rdma/client_port_health_admission_observer.h"

#include <algorithm>
#include <array>
#include <chrono>
#include <cerrno>
#include <cstdio>
#include <cstdlib>
#include <cstdint>
#include <cstring>
#include <limits>
#include <ostream>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include <sys/mman.h>
#include <sys/types.h>
#include <unistd.h>

#ifndef USE_URMA_MOCK
#include <ub/umdk/urma/urma_opcode.h>
#endif

#include "datasystem/common/constants.h"
#include "datasystem/common/flags/flags.h"
#include "datasystem/common/inject/inject_point.h"
#include "datasystem/common/log/log.h"
#include "datasystem/common/log/trace.h"
#include "datasystem/common/log/latency_phase.h"
#include "datasystem/common/metrics/kv_metrics.h"
#include "datasystem/common/perf/perf_manager.h"
#include "datasystem/common/rdma/fast_transport_base.h"
#include "datasystem/common/rdma/urma_dlopen_util.h"
#include "datasystem/common/rdma/urma_port_status_provider.h"
#include "datasystem/common/rpc/bthread_utils.h"
#include "datasystem/common/rpc/rpc_constants.h"
#include "datasystem/common/rpc/api_deadline.h"
#include "datasystem/common/rpc/rpc_stub_cache_mgr.h"
#include "datasystem/common/flags/common_flags.h"
#include "datasystem/common/util/numa_util.h"
#include "datasystem/common/device/nvidia/cuda_host_memory.h"
#include "datasystem/common/util/raii.h"
#include "datasystem/common/util/status_helper.h"
#include "datasystem/common/util/request_context.h"
#include "datasystem/common/util/sched_runtime.h"
#include "datasystem/common/util/timer.h"
#include "datasystem/common/util/uri.h"
#include "datasystem/common/util/uuid_generator.h"
#include "datasystem/common/util/wait_post.h"
#include "datasystem/utils/status.h"

#include "datasystem/common/os_transport_pipeline/os_transport_pipeline_worker_api.h"

DS_DECLARE_uint32(urma_perf_interval_ms);
DS_DECLARE_bool(enable_urma_perf);
namespace datasystem {
constexpr int FAILURE_LOG_RATE = 100;
namespace {
constexpr uint32_t K_URMA_WARNING_LOG_EVERY_N = 100;
constexpr uint32_t K_URMA_ERROR_LOG_EVERY_N = 100;
constexpr uint32_t K_URMA_POOL_EXHAUSTED_LOG_EVERY_N = 5000;
constexpr uint32_t URMA_LOG_LIMIT_MS = 1;
constexpr uint32_t URMA_WRITE_VLOG0_LIMIT_US = 200;
constexpr uint64_t URMA_TIMEOUT_LOG_INVALID_U64 = std::numeric_limits<uint64_t>::max();
constexpr int URMA_TIMEOUT_LOG_INVALID_CQE_STATUS = std::numeric_limits<int>::min();
constexpr uint16_t URMA_TIMEOUT_LOG_INVALID_PORT_ID = std::numeric_limits<uint16_t>::max();
constexpr uint32_t URMA_TIMEOUT_LOG_INVALID_PORT_CHIP_ID = std::numeric_limits<uint32_t>::max();
constexpr int64_t URMA_TRACE_OFFSET_UNAVAILABLE = std::numeric_limits<int64_t>::min();
constexpr size_t URMA_CHIP_INFLIGHT_TRACKED_COUNT = 10;
constexpr size_t URMA_CHIP_INFLIGHT_LOG_BUFFER_SIZE = 320;
constexpr uint8_t URMA_AFFINITY_SRC_CHIP_MIN = 1;
constexpr uint8_t URMA_AFFINITY_SRC_CHIP_COUNT = 2;
constexpr uint8_t URMA_AFFINITY_SRC_CHIP_MAX = URMA_AFFINITY_SRC_CHIP_MIN + URMA_AFFINITY_SRC_CHIP_COUNT - 1;
// Routed data-plane clients carry no client entity id, so no loss notification reclaims their target
// jetties; sweep them once idle well beyond any live routing pattern.
constexpr std::chrono::seconds ORPHAN_CONN_TTL{600};
constexpr std::chrono::seconds ORPHAN_SWEEP_INTERVAL{60};
constexpr size_t ORPHAN_SWEEP_BATCH = 2048;
constexpr uint32_t ORPHAN_SWEEP_LOCK_WAIT_MS = 100;

int64_t GetTraceOffsetUs(uint64_t timestampUs, uint64_t postUs)
{
    if (timestampUs == URMA_TIMEOUT_LOG_INVALID_U64 || postUs == URMA_TIMEOUT_LOG_INVALID_U64) {
        return URMA_TRACE_OFFSET_UNAVAILABLE;
    }
    if (timestampUs == 0 || postUs == 0) {
        return 0;
    }
    if (timestampUs >= postUs) {
        const auto offsetUs = timestampUs - postUs;
        return offsetUs > static_cast<uint64_t>(std::numeric_limits<int64_t>::max())
                   ? std::numeric_limits<int64_t>::max()
                   : static_cast<int64_t>(offsetUs);
    }
    const auto offsetUs = postUs - timestampUs;
    return offsetUs > static_cast<uint64_t>(std::numeric_limits<int64_t>::max())
               ? std::numeric_limits<int64_t>::min()
               : -static_cast<int64_t>(offsetUs);
}

struct ChipPath {
    uint8_t sendChipId;
    uint32_t portChipId;
    uint8_t dstChipId;
};

std::ostream &operator<<(std::ostream &stream, const ChipPath &chipPath)
{
    stream << static_cast<uint32_t>(chipPath.sendChipId);
    if (chipPath.portChipId != URMA_TIMEOUT_LOG_INVALID_PORT_CHIP_ID && chipPath.portChipId != chipPath.sendChipId) {
        stream << "[" << chipPath.portChipId << "]";
    }
    return stream << "->" << static_cast<uint32_t>(chipPath.dstChipId);
}
constexpr uint64_t URMA_RECOVERY_PROBE_SEGMENT_SIZE = 4096;
constexpr uint64_t URMA_FIRST_WRITE_CHUNK_INDEX = 1;
constexpr uint64_t URMA_SECOND_WRITE_CHUNK_INDEX = 2;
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
#ifdef BONDP_USER_CTL_SET_CTX_CFG
        { 9, UrmaErrorHandlePolicy::DEFAULT },
#else
        { 9, UrmaErrorHandlePolicy::RECREATE_JETTY },
#endif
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

bool GatherSpanFits(uint64_t base, uint64_t size, uint64_t address, uint64_t prefix, uint64_t offset, uint64_t length)
{
    if (size > UINT64_MAX - base || address < base || address - base > size) {
        return false;
    }
    const auto remaining = size - (address - base);
    return prefix <= remaining && offset <= remaining - prefix && length <= remaining - prefix - offset;
}

}  // namespace

constexpr uint64_t MAX_STUB_CACHE_NUM = 2048;
constexpr uint64_t DEFAULT_TRANSPORT_MEM_SIZE = 256UL * 1024UL * 1024UL;
constexpr uint64_t MAX_TRANSPORT_MEM_SIZE = 2UL * 1024UL * 1024UL * 1024UL;
// The 40-bit space far exceeds the supported number of concurrent in-flight requests.
// In normal operation, an earlier request is retired long before the counter wraps,
// so wraparound does not cause an active request-ID collision.
constexpr uint64_t URMA_EFFECTIVE_REQUEST_ID_MASK = UrmaSendLaneLease::REQUEST_ID_MASK;

std::atomic<bool> UrmaManager::clientMode_{ false };
std::atomic<uint64_t> UrmaManager::ubTransportMemSize_(DEFAULT_TRANSPORT_MEM_SIZE);
UrmaManager &UrmaManager::Instance()
{
    static UrmaManager manager;
    return manager;
}

UrmaManager::UrmaManager()
{
#ifdef WITH_TESTS
    // URMA background threads can reach injection points until resource teardown joins them.
    // Construct the injection manager first so it is destroyed after the URMA manager.
    (void)inject::InjectPointManager::Instance();
#endif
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
    srcChipInflightWrCounts_ = std::vector<SrcChipInflightCounter>(URMA_CHIP_INFLIGHT_TRACKED_COUNT);
    for (auto &count : srcChipInflightWrCounts_) {
        count.value.store(0, std::memory_order_relaxed);
    }
    srcChipWriteCounts_ = std::vector<std::atomic<uint64_t>>(URMA_CHIP_INFLIGHT_TRACKED_COUNT);
    dstChipWriteCounts_ = std::vector<std::atomic<uint64_t>>(URMA_CHIP_INFLIGHT_TRACKED_COUNT);
    for (auto &count : srcChipWriteCounts_) {
        count.store(0, std::memory_order_relaxed);
    }
    for (auto &count : dstChipWriteCounts_) {
        count.store(0, std::memory_order_relaxed);
    }
}

UrmaManager::~UrmaManager()
{
    Stop();
    packedRails_.clear();
    if (!packedSecondary_) {
        OsXprtPipln::UnInitOsPiplnRH2DEnv();
    }
    VLOG(RPC_LOG_LEVEL) << "UrmaManager::~UrmaManager()";
    urmaConnectionMap_.clear();
    localJettyMap_.clear();
    {
        std::lock_guard<std::mutex> lock(clientIdMutex_);
        clientIdMapping_.clear();
        clientConnectionOwners_.clear();
    }
    localSegmentMap_.reset();
    ClearRetainedTimeoutEvents();
    tbbEventMap_.clear();
    nativeSlots_.reset();
    nativeRoutes_.reset();
    if (urmaResource_ != nullptr) {
        urmaResource_->Clear();
    }
    if (!packedSecondary_ && (urmaResource_ == nullptr || !urmaResource_->IsProviderCleanupDeferred())) {
        UrmaUninit();
#ifdef USE_URMA_MOCK
        // Real URMA links liburma at compile time; Cleanup() is a no-op there.
        // Mock mode needs Cleanup() to reset the mock dispatch backend.
        urma_dlopen::Cleanup();
#endif
    }
    if (memoryBuffer_ != nullptr) {
        UnregisterCudaHostMemory(memoryBuffer_);
        munmap(memoryBuffer_, ubTransportMemSize_.load());
        memoryBuffer_ = nullptr;
    }
    if (recoveryProbeBuffer_ != nullptr) {
        munmap(recoveryProbeBuffer_, URMA_RECOVERY_PROBE_SEGMENT_SIZE);
        recoveryProbeBuffer_ = nullptr;
    }
    if (recoveryProbeSourceBuffer_ != nullptr) {
        munmap(recoveryProbeSourceBuffer_, URMA_RECOVERY_PROBE_SEGMENT_SIZE);
        recoveryProbeSourceBuffer_ = nullptr;
    }
    VLOG(RPC_LOG_LEVEL) << "UrmaManager::~UrmaManager() done";
}

Status UrmaManager::Stop()
{
    for (auto &rail : packedRails_) {
        rail->Stop();
    }
    std::shared_ptr<UbPortHealthMonitor> portHealthMonitor;
    {
        std::lock_guard<bthread::Mutex> lock(clientPortHealthMutex_);
        portHealthStopping_ = true;
        portHealthMonitor = std::atomic_exchange_explicit(
            &clientPortHealthMonitor_, std::shared_ptr<UbPortHealthMonitor>{}, std::memory_order_acq_rel);
    }
    if (portHealthMonitor != nullptr) {
        portHealthMonitor->Stop();
    }
    clientPortHealthAdmissionState_.store(0, std::memory_order_release);
    Status drainStatus;
    // Close every admission gate while poll is still alive. We deliberately fail closed during
    // teardown if a provider flush cannot be observed; deleting a possibly live Jetty is unsafe.
    if (urmaResource_ != nullptr) {
        urmaResource_->BeginShutdown();
        urmaResource_->WaitForPostPermitsDrained();
        if (serverEventThread_ && serverEventThread_->joinable()) {
            drainStatus = urmaResource_->WaitForRetiredJetties();
            LOG_IF(ERROR, drainStatus.IsError()) << drainStatus.ToString();
        }
    }
    {
        std::lock_guard<std::mutex> lock(orphanSweepMutex_);
        serverStop_ = true;
    }
    if (pollControl_.config.idleUs) {
        pollControl_.doorbell.Kick();
        for (auto &poll : extraPollers_) {
            poll->doorbell.Kick();
        }
    }
    orphanSweepCv_.notify_all();
    if (orphanSweepThread_ && orphanSweepThread_->joinable()) {
        orphanSweepThread_->join();
        orphanSweepThread_.reset();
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
    ClearRetainedTimeoutEvents();
    return drainStatus;
}

void UrmaManager::StartOrphanSweepThread(std::chrono::seconds interval)
{
    if (!clientMode_.load(std::memory_order_acquire)) {
        orphanSweepThread_ = std::make_unique<std::thread>(&UrmaManager::OrphanSweepThreadMain, this, interval);
    }
}

void UrmaManager::OrphanSweepThreadMain(std::chrono::seconds interval)
{
    std::unique_lock<std::mutex> lock(orphanSweepMutex_);
    while (!serverStop_.load(std::memory_order_acquire)) {
        INJECT_POINT_NO_RETURN("UrmaManager.OrphanSweepBeforeWait");
        if (orphanSweepCv_.wait_for(lock, interval, [this] { return serverStop_.load(std::memory_order_acquire); })) {
            break;
        }
        lock.unlock();
        SweepOrphanClientConnections(static_cast<uint64_t>(GetSteadyClockTimeStampMs()), true);
        lock.lock();
    }
}

Status UrmaManager::GetUrmaDeviceName(std::vector<std::string> &candidates, int &eidIndex)
{
    std::string configuredName = GetStringFromEnv(ENV_UB_DEVICE_NAME.c_str(), DEFAULT_UB_DEVICE_NAME.c_str());
    eidIndex = GetInt32FromEnv(ENV_UB_DEVICE_EID.c_str(), 0);
    if (configuredName.empty()) {
        RETURN_STATUS(K_INVALID, "env DS_UB_DEV_NAME is empty");
    }
    if (urma_read::PollOptions::Strict()) {
        candidates.emplace_back(configuredName);
    } else {
        RETURN_IF_NOT_OK(UrmaGetEffectiveDevices(configuredName, candidates));
    }
    LOG(INFO) << FormatString("Got %zu urma device candidate(s)", candidates.size());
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
    std::vector<std::string> candidates;
    int eidIndex = -1;
    if (packedDevices_.empty()) {
        RETURN_IF_NOT_OK(GetUrmaDeviceName(candidates, eidIndex));
    } else {
        candidates.emplace_back(packedDevices_[0].name);
        eidIndex = packedDevices_[0].eid;
    }
    OsXprtPipln::SetIsClientMode(clientMode_.load(std::memory_order_acquire));
    // Try each candidate device in order. UrmaResource::Init starts with Clear() (urma_resource.cpp), so a failed
    // attempt on one device is torn down before the next candidate is tried; the first device whose Init succeeds is
    // used. This lets a bare-metal worker start when its default bonding device (EID 0) is occupied by a container.
    Status lastErr(K_RUNTIME_ERROR, "No URMA device candidate available");
    for (size_t i = 0; i < candidates.size(); i++) {
        const std::string &candidate = candidates[i];
        LOG(INFO) << FormatString("Trying URMA device candidate[%zu/%zu]: %s", i + 1, candidates.size(), candidate);
        urma_device_t *device = nullptr;
        Status s = UrmaGetDeviceByName(candidate, device);
        if (!s.IsOk()) {
            lastErr = s;
            LOG(WARNING) << FormatString("UrmaGetDeviceByName failed for candidate %s: %s", candidate, s.GetMsg());
            continue;
        }
        if (!packedDevices_.empty() || urma_read::PollOptions::Strict()) {
            CHECK_FAIL_RETURN_STATUS(candidate == reinterpret_cast<const char *>(device->name), K_INVALID,
                                     "URMA device name does not match requested device");
            RETURN_IF_NOT_OK(CheckPackedEid(device, PackedDevice{ candidate, eidIndex }, expectedEid));
        }
        int candEidIndex = eidIndex;
        if (candEidIndex < 0) {
            s = GetEidIndex(device, candEidIndex);
            if (!s.IsOk()) {
                lastErr = s;
                LOG(WARNING) << FormatString("GetEidIndex failed for device %s: %s", candidate, s.GetMsg());
                continue;
            }
        }
        const bool isBondingDevice = candidate.find("bonding", 0) == 0;
#ifdef DS_URMA_PHYSICAL_ONLY
        if (isBondingDevice) {
            lastErr = Status(K_NOT_SUPPORTED, "This build requires a physical UDMA device");
            continue;
        }
#endif
        s = urmaResource_->Init(device, candEidIndex, isBondingDevice);
        if (s.IsOk()) {
            LOG(INFO) << FormatString("UrmaResource::Init succeeded with device %s (eid index %d)", candidate,
                                      candEidIndex);
            lastErr = Status::OK();
            break;
        }
        LOG(WARNING) << FormatString("UrmaResource::Init failed for device %s: %s, trying next candidate", candidate,
                                     s.GetMsg());
        lastErr = s;
    }
    RETURN_IF_NOT_OK(lastErr);
    RETURN_IF_NOT_OK(InitLocalUrmaInfo(hostport));
    CHECK_FAIL_RETURN_STATUS(expectedEid.empty() || expectedEid == localUrmaInfo_.eid, K_INVALID,
                             "Primary URMA context EID differs from requested index");
    CHECK_FAIL_RETURN_STATUS(pollControl_.config.Configure(urmaResource_->IsBonding(), urmaResource_->IsEventModeEnabled(),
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

    if (UrmaManager::clientMode_.load(std::memory_order_acquire)) {
        RETURN_IF_NOT_OK(InitMemoryBufferPool());
        RegisterCudaHostMemory(memoryBuffer_, ubTransportMemSize_.load());
        clientId_ = GetStringUuid();
        RETURN_IF_NOT_OK(RpcStubCacheMgr::Instance().Init(MAX_STUB_CACHE_NUM, hostport));
    }
    StartOrphanSweepThread(ORPHAN_SWEEP_INTERVAL);
    perfThread_ = std::make_unique<std::thread>(&UrmaManager::PerfThreadMain, this);
    needRollback = false;
    return Status::OK();
}

Status UrmaManager::InitClientPortHealthMonitor()
{
    if (!clientMode_.load(std::memory_order_acquire)) {
        return Status::OK();
    }
    std::shared_ptr<UbPortHealthMonitor> monitor;
    return GetOrCreatePortHealthMonitor(monitor);
}

Status UrmaManager::GetOrCreatePortHealthMonitor(std::shared_ptr<UbPortHealthMonitor> &monitor)
{
    std::lock_guard<bthread::Mutex> lock(clientPortHealthMutex_);
    CHECK_FAIL_RETURN_STATUS(!portHealthStopping_, K_SHUTTING_DOWN, "URMA port health monitor is stopping");
    auto current = std::atomic_load_explicit(&clientPortHealthMonitor_, std::memory_order_acquire);
    if (current != nullptr) {
        monitor = std::move(current);
        return Status::OK();
    }
    CHECK_FAIL_RETURN_STATUS(urmaResource_ != nullptr && urmaResource_->GetContext() != nullptr, K_NOT_READY,
                             "URMA context is not initialized for port status query");
    clientPortHealthAdmissionState_.store(0, std::memory_order_release);
    auto provider = std::make_shared<UrmaPortStatusProvider>(
        urmaResource_->GetContext(), urmaResource_->IsBonding() ? nullptr : urmaResource_->GetDevice());
    const auto owner = clientMode_.load(std::memory_order_acquire) ? UbPortHealthOwner::CLIENT
                                                                : UbPortHealthOwner::WORKER;
    auto observer = std::make_shared<ClientPortHealthAdmissionObserver>(clientPortHealthAdmissionState_);
    current = std::make_shared<UbPortHealthMonitor>(std::move(provider), observer, owner);
    clientPortHealthAdmissionState_.store(CLIENT_PORT_HEALTH_READY_MASK, std::memory_order_release);
    auto rc = current->Start();
    if (rc.IsError()) {
        clientPortHealthAdmissionState_.store(0, std::memory_order_release);
        return rc;
    }
    clientPortHealthAdmissionObserver_ = std::move(observer);
    std::atomic_store_explicit(&clientPortHealthMonitor_, current, std::memory_order_release);
    monitor = std::move(current);
    return Status::OK();
}

void UrmaManager::TriggerClientPortHealthQuery()
{
    auto monitor = std::atomic_load_explicit(&clientPortHealthMonitor_, std::memory_order_acquire);
    if (monitor != nullptr) {
        monitor->TriggerRefresh();
    } else {
        LOG_EVERY_N(ERROR, K_URMA_ERROR_LOG_EVERY_N)
            << "Ignored client-local CQE 4 because the UB port health monitor is unavailable";
    }
}

Status UrmaManager::CheckClientPortHealthAdmission() const
{
    const uint64_t state = clientPortHealthAdmissionState_.load(std::memory_order_acquire);
    if ((state & CLIENT_PORT_HEALTH_READY_MASK) == 0) {
        LOG(ERROR) << "Client-local UB port health admission is unavailable";
        return Status::OK();
    }
    const auto totalPortCount = static_cast<uint32_t>((state >> CLIENT_PORT_COUNT_SHIFT) & CLIENT_PORT_COUNT_MASK);
    const auto badPortCount = static_cast<uint32_t>(state);
    if (totalPortCount == 0 || badPortCount != totalPortCount) {
        return Status::OK();
    }
    return Status(K_URMA_WORKER_UNAVAILABLE, "Client-local UB endpoint unavailable: all ports are BAD");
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
        CHECK_FAIL_RETURN_STATUS(rail->pollControl_.config.Configure(false, urmaResource_->IsEventModeEnabled(), i, packedDevices_.size()),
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
        std::shared_ptr<UrmaJetty> recv;
        RETURN_IF_NOT_OK(rail->GetLocalJetty(peer, recv, JettyType::RECV));
        urma_rjetty_t *blob = nullptr;
        uint32_t length = 0;
        auto status = ds_urma_get_rjetty(recv->Raw(), &blob, &length);
        if (blob != nullptr) {
            if (status == URMA_SUCCESS && length) {
                info.rjettyBuf.assign(reinterpret_cast<const char *>(blob), length);
            }
            ds_urma_put_rjetty(blob);
        }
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
        RETURN_IF_NOT_OK(packedRails_[i]->FinalizeOutboundConnection(extra, ConnectionOwnership::WORKER_OWNED));
    }
    return FinalizeOutboundConnection(rsp, ConnectionOwnership::WORKER_OWNED);
}

Status UrmaManager::InitMemoryBufferPool()
{
    // Parse max get data size and max set buffer size from environment
    RETURN_IF_NOT_OK(ParseEnvUint64(UB_MAX_GET_DATA_SIZE, ubMaxGetDataSize_));
    RETURN_IF_NOT_OK(ParseEnvUint64(UB_MAX_SET_BUFFER_SIZE, ubMaxSetBufferSize_));
    const uint32_t arenaNum = UB_TRANSPORT_ARENA_NUM;
    const long pageSize = getpagesize();
    uint64_t poolSize = 0;
    RETURN_IF_NOT_OK(NormalizeClientTransportPoolSize(ubTransportMemSize_.load(), arenaNum,
                                                      pageSize > 0 ? static_cast<uint64_t>(pageSize) : 0, poolSize));
    ubTransportMemSize_.store(poolSize, std::memory_order_relaxed);
    AllocatorFuncRegister regFunc;
    BuildTransportRegFunc(regFunc);

    auto *allocator = Allocator::Instance();
    auto rc = allocator->InitWithFlexibleRegister(AllocateType::UB_TRANSPORT, ubTransportMemSize_, regFunc);
    if (rc.IsOk()) {
        // Allocate phyica memory buffer pool for client
        std::shared_ptr<ArenaGroup> arenaGroup;
        rc =
            allocator->CreateArenaGroup(DEFAULT_TENANT_ID, ubTransportMemSize_, arenaGroup, AllocateType::UB_TRANSPORT);
        RETURN_IF_NOT_OK_PRINT_ERROR_MSG(rc, "Failed to get arena group for client");
        LOG(INFO) << FormatString("UB transport memory pool initialized, poolSize=%lu, arenaNum=%u, arenaSize=%lu",
                                  poolSize, arenaNum, poolSize / arenaNum);
    }
    if (rc.IsError()) {
        rc = rc.GetCode() == K_DUPLICATED ? Status::OK() : rc;
        LOG(WARNING) << "Failed to register memory buffer pool for client, error: " << rc.ToString();
    }

    return rc;
}

Status UrmaManager::NormalizeClientTransportPoolSize(uint64_t requestedSize, uint32_t arenaNum, uint64_t pageSize,
    uint64_t &effectiveSize)
{
    CHECK_FAIL_RETURN_STATUS(requestedSize > 0 && requestedSize <= MAX_TRANSPORT_MEM_SIZE, K_INVALID,
                             FormatString("ubTransportMemSize %lu is invalid, must be between 0 and %lu", requestedSize,
                                          MAX_TRANSPORT_MEM_SIZE));
    CHECK_FAIL_RETURN_STATUS(arenaNum > 0, K_INVALID, "Transport arena count must be greater than 0");
    CHECK_FAIL_RETURN_STATUS(pageSize > 0 && pageSize <= MAX_TRANSPORT_MEM_SIZE / arenaNum, K_INVALID,
                             "System page size is invalid for the configured transport arena count");

    const uint64_t alignment = pageSize * arenaNum;
    const uint64_t remainder = requestedSize % alignment;
    const uint64_t increment = remainder == 0 ? 0 : alignment - remainder;
    CHECK_FAIL_RETURN_STATUS(
        requestedSize <= MAX_TRANSPORT_MEM_SIZE - increment, K_INVALID,
        FormatString("Aligned UB transport memory size exceeds limit %lu", MAX_TRANSPORT_MEM_SIZE));
    effectiveSize = requestedSize + increment;
    return Status::OK();
}

void UrmaManager::BuildTransportRegFunc(AllocatorFuncRegister &regFunc)
{
    const uint64_t poolSize = ubTransportMemSize_.load();
    regFunc.createFunc = [this, poolSize](void **ptr, size_t arenaSize) -> Status {
        CHECK_FAIL_RETURN_STATUS(arenaSize > 0 && poolSize % arenaSize == 0, K_RUNTIME_ERROR,
                                 "Invalid UB transport arena size");
        CHECK_FAIL_RETURN_STATUS(clientTransportSegmentIndex_ < poolSize / arenaSize, K_RUNTIME_ERROR,
                                 "UB transport arena count exceeds the mapped pool");
        if (memoryBuffer_ == nullptr) {
            memory::ExplicitHugePage page;
            CHECK_FAIL_RETURN_STATUS(
                memory::ExplicitHugePage::Parse(std::getenv("DS_URMA_CLIENT_HUGEPAGE_MB"), poolSize, false, page),
                K_INVALID, "Explicit Client HugeTLB requires 2/32/512/1024 MiB, supported headers and an aligned pool");
            memory::TransparentPageAdvice thp;
            CHECK_FAIL_RETURN_STATUS(
                memory::TransparentPageAdvice::Parse(std::getenv("DS_URMA_CLIENT_THP"), page.bytes != 0, thp),
                K_INVALID, "DS_URMA_CLIENT_THP requires on/off and a non-HugeTLB pool");
            memory::TransportNuma placement;
            CHECK_FAIL_RETURN_STATUS(placement.Parse(std::getenv("DS_URMA_CLIENT_NUMA_NODE")), K_INVALID,
                                     "DS_URMA_CLIENT_NUMA_NODE must be a decimal node in [0, 254]");
            memoryBuffer_ = mmap(nullptr, poolSize, PROT_READ | PROT_WRITE,
                                 MAP_PRIVATE | MAP_ANONYMOUS | page.mapFlags, -1, 0);
            if (page.bytes && memoryBuffer_ != MAP_FAILED) {
                LOG(INFO) << "[URMA_HUGETLB] Client pool bytes=" << poolSize << " page_bytes=" << page.bytes;
            }
            if (memoryBuffer_ == MAP_FAILED) {
                memoryBuffer_ = nullptr;
                RETURN_STATUS(K_OUT_OF_MEMORY, "Failed to allocate memory buffer pool for client");
            }
            int err = thp.Apply(memoryBuffer_, poolSize);
            if (!err) {
                err = placement.BindAndPopulate(memoryBuffer_, poolSize, page.bytes);
            }
            if (err != 0) {
                (void)munmap(memoryBuffer_, poolSize);
                memoryBuffer_ = nullptr;
                RETURN_STATUS(K_RUNTIME_ERROR, "Client page advice, NUMA binding or prefault failed, errno="
                                                 + std::to_string(err));
            }
            Status bindRc = placement.Enabled() ? Status::OK() : BindClientTransportMemory(memoryBuffer_, poolSize);
            if (bindRc.IsError()) {
                (void)munmap(memoryBuffer_, poolSize);
                memoryBuffer_ = nullptr;
                return bindRc;
            }
            Status rc = RegisterSegment(reinterpret_cast<uint64_t>(memoryBuffer_), poolSize);
            if (rc.IsError()) {
                (void)munmap(memoryBuffer_, poolSize);
                memoryBuffer_ = nullptr;
                return rc;
            }
            if (memory::TransportPageAudit::Enabled()) {
                if (placement.Enabled()) {
                    LOG(INFO) << placement.RegistrationTiming("client", poolSize);
                }
                LOG(INFO) << memory::TransportPageAudit::Describe("client", memoryBuffer_, poolSize);
                LOG(INFO) << placement.Describe("client", memoryBuffer_, poolSize, page.bytes, true);
            }
        }
        *ptr = reinterpret_cast<uint8_t *>(memoryBuffer_)
            + static_cast<uint64_t>(clientTransportSegmentIndex_) * arenaSize;
        ++clientTransportSegmentIndex_;
        return Status::OK();
    };
    regFunc.destroyFunc = [](void *, size_t) { return Status::OK(); };
}


Status UrmaManager::BindClientTransportMemory(void *pointer, size_t size)
{
    if (!ubNumaAffinityEnabled_ || !FLAGS_urma_register_whole_arena) {
        return Status::OK();
    }

    std::vector<int> nodeIds;
    auto rc = GetNumaNodeIds(nodeIds);
    if (rc.IsError()) {
        LOG(WARNING) << "Skip client transport NUMA binding because topology discovery failed: " << rc.ToString();
        return Status::OK();
    }
    return BindClientTransportMemoryToNumaNodes(pointer, size, nodeIds);
}

Status UrmaManager::BindClientTransportMemoryToNumaNodes(void *pointer, size_t size,
                                                         const std::vector<int> &nodeIds)
{
    if (nodeIds.empty()) {
        LOG(WARNING) << "Skip client transport NUMA binding because no NUMA nodes are available";
        return Status::OK();
    }

    const uint32_t arenaNum = UB_TRANSPORT_ARENA_NUM;
    Timer timer;
    std::vector<NumaBindingRange> ranges;
    RETURN_IF_NOT_OK(BuildRoundRobinNumaBindingPlan(static_cast<uint8_t *>(pointer), size, arenaNum, nodeIds, ranges));
    for (const auto &range : ranges) {
        auto rc = BindMemoryToNumaNode(range.pointer, range.size, range.nodeId);
        if (rc.IsError()) {
            LOG(WARNING) << "Skip remaining client transport NUMA bindings after mbind failure: " << rc.ToString();
            return Status::OK();
        }
    }
    LOG(INFO) << "Binding " << arenaNum << " client transport arenas to NUMA nodes took "
              << timer.ElapsedMilliSecond() << "ms";
    return Status::OK();
}

Status UrmaManager::EnsureClientPipelineH2DEnv()
{
#ifdef BUILD_PIPLN_H2D
    RETURN_RUNTIME_ERROR_IF_NULL(urmaResource_);
    RETURN_IF_NOT_OK(urmaResource_->InitPipelineH2DEnv());
#endif
    return Status::OK();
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
    if (!datasystem::urma_dlopen::Init()) {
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
        // Provider messages can repeat once per call on a hot path (e.g. perf slot exhaustion logs on
        // every perf timestamp read). Throttle by severity so the first occurrence is still visible.
        // Slot exhaustion silently disables URMA latency instrumentation for the affected threads
        // (liburma URMA_PERF_THREAD_MAX_NUM). Flag it explicitly: otherwise the missing samples are
        // indistinguishable from "no traffic", and perf data from this process reads as complete.
        if (message != nullptr && strstr(message, "no available thread slot") != nullptr) {
            LOG_EVERY_N(ERROR, K_URMA_ERROR_LOG_EVERY_N)
                << "[URMA_PERF_INCOMPLETE] liburma ran out of perf thread slots: URMA latency instrumentation "
                   "is disabled for the affected threads, so URMA_ELAPSED/URMA_PERF data from this process is "
                   "partial. Original: " << message;
            return;
        }
        if (level <= (int)URMA_VLOG_LEVEL_ERR) {
            LOG_UNSAMPLED(ERROR) << message;
        } else if (level <= (int)URMA_VLOG_LEVEL_NOTICE) {
            LOG_UNSAMPLED(WARNING) << message;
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

Status UrmaManager::UrmaGetEffectiveDevices(const std::string &configuredName, std::vector<std::string> &candidates)
{
    LOG(INFO) << FormatString("Start UrmaGetEffectiveDevices() with %s", configuredName);
    int devNums = 0;
    urma_device_t **list = nullptr;
    list = ds_urma_get_device_list(&devNums);
    if (list == nullptr) {
        RETURN_STATUS_LOG_ERROR(K_RUNTIME_ERROR,
                                FormatString("Got empty[%d] ub device list with errno = %d", devNums, errno));
    }
    // The configured name (env or default) is tried first to honor operator intent and preserve the previous
    // default behavior when its device is available.
    int index = CompareDeviceName(configuredName, list, devNums);
    if (index >= 0) {
        candidates.emplace_back(reinterpret_cast<const char *>(list[index]->name));
    }
    // Then collect every bonding device as a fallback for the bare-metal case where the first device is occupied
    // by a container (its EID 0 is unavailable, so UrmaResource::Init fails and the next candidate is tried).
    const std::string prefixName = "bonding";
    for (int i = 0; i < devNums; i++) {
        if (list[i] == nullptr) {
            LOG(ERROR) << FormatString("Got empty device index %d from devList.", i);
            continue;
        }
        if (strncmp(reinterpret_cast<const char *>(list[i]->name), prefixName.c_str(), prefixName.length()) == 0) {
            std::string name = reinterpret_cast<const char *>(list[i]->name);
            if (std::find(candidates.begin(), candidates.end(), name) == candidates.end()) {
                candidates.emplace_back(std::move(name));
            }
        }
    }
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(!candidates.empty(), K_RUNTIME_ERROR, "Cannot get effective bonding device");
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
    if (jettyType == JettyType::RECV) {
        std::shared_ptr<UrmaJetty> jetty;
        RETURN_IF_NOT_OK(urmaResource_->GetOrCreateSharedRecvJetty(jetty));
        jettyId = jetty->GetJettyId();
        LOG(INFO) << "Using shared recv Jetty id " << jettyId << " for " << key;
        return Status::OK();
    }

    const std::string &jettyCacheKey = key;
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

Status UrmaManager::GetLocalJetty(const std::string &key, std::shared_ptr<UrmaJetty> &jetty, JettyType jettyType)
{
    if (jettyType == JettyType::RECV) {
        RETURN_IF_NOT_OK_APPEND_MSG(urmaResource_->GetOrCreateSharedRecvJetty(jetty),
                                    FormatString("Failed to get shared recv Jetty for %s", key.c_str()));
        return Status::OK();
    }

    const std::string &jettyCacheKey = key;
    TbbJettyMap::const_accessor accessor;
    if (!localJettyMap_.find(accessor, jettyCacheKey) || accessor->second == nullptr) {
        RETURN_STATUS(K_URMA_NEED_CONNECT, FormatString("Local jetty not found for %s", jettyCacheKey.c_str()));
    }
    if (!accessor->second->IsValid()) {
        RETURN_STATUS(K_URMA_NEED_CONNECT, FormatString("Local jetty is invalid for %s", jettyCacheKey.c_str()));
    }
    jetty = accessor->second;
    return Status::OK();
}

Status UrmaManager::AcquireRecvTarget(uint64_t segAddress, uint64_t segSize, const std::string &address,
                                      UrmaRecvTargetLease &lease)
{
    lease.Reset();
    RETURN_IF_NOT_OK(GetOrRegisterSegment(segAddress, segSize, lease.segmentAccessor_));

    HostPort remoteSenderAddr;
    remoteSenderAddr.ParseString(address);
    std::string remoteConnectionId = remoteSenderAddr.ToString();

    std::shared_lock<std::shared_timed_mutex> lock(remoteMapMutex_);
    TbbUrmaConnectionMap::const_accessor connectionAccessor;
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(
        urmaConnectionMap_.find(connectionAccessor, remoteConnectionId) && connectionAccessor->second != nullptr,
        K_URMA_NEED_CONNECT,
        FormatString("[AcquireRecvTarget] No exchanged URMA connection for %s; cannot use exchanged recv Jetty",
                     remoteConnectionId));
    connectionAccessor.release();

    std::shared_ptr<UrmaJetty> recvJetty;
    RETURN_IF_NOT_OK_APPEND_MSG(
        urmaResource_->GetOrCreateSharedRecvJetty(recvJetty),
        FormatString("[AcquireRecvTarget] Failed to get shared recv Jetty for %s", remoteConnectionId));

    lease.postPermit_ = recvJetty->TryAcquirePostPermit();
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(
        lease.postPermit_, K_URMA_TRY_AGAIN,
        FormatString("[AcquireRecvTarget] Shared recv Jetty is closing for %s", remoteConnectionId));
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(
        lease.TargetJetty() != nullptr, K_RUNTIME_ERROR,
        FormatString("[AcquireRecvTarget] Shared recv Jetty raw handle is null for %s", remoteConnectionId));
    lease.targetJfr_ = recvJetty->SharedJfrRaw();
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(
        lease.TargetJfr() != nullptr, K_RUNTIME_ERROR,
        FormatString("[AcquireRecvTarget] Shared recv Jetty JFR is null for %s", remoteConnectionId));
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

Status UrmaManager::GetRecoveryProbeSegmentInfo(uint64_t &segmentAddress, uint64_t &dataOffset)
{
    RETURN_IF_NOT_OK(GetOrCreateRecoveryProbeBuffer(recoveryProbeBuffer_, recoveryProbeMutex_, "destination"));
    segmentAddress = reinterpret_cast<uint64_t>(recoveryProbeBuffer_);
    dataOffset = 0;
    return Status::OK();
}

Status UrmaManager::GetRecoveryProbeSourceInfo(uint64_t &segmentAddress, uint64_t &segmentSize, uint64_t &dataAddress)
{
    RETURN_IF_NOT_OK(GetOrCreateRecoveryProbeBuffer(recoveryProbeSourceBuffer_, recoveryProbeSourceMutex_, "source"));
    segmentAddress = reinterpret_cast<uint64_t>(recoveryProbeSourceBuffer_);
    segmentSize = URMA_RECOVERY_PROBE_SEGMENT_SIZE;
    dataAddress = segmentAddress;
    return Status::OK();
}

Status UrmaManager::GetOrCreateRecoveryProbeBuffer(void *&probeBuffer, std::mutex &mutex, const std::string &purpose)
{
    std::lock_guard<std::mutex> lock(mutex);
    RETURN_OK_IF_TRUE(probeBuffer != nullptr);
    void *buffer =
        mmap(nullptr, URMA_RECOVERY_PROBE_SEGMENT_SIZE, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    CHECK_FAIL_RETURN_STATUS(buffer != MAP_FAILED, K_OUT_OF_MEMORY,
                             FormatString("Failed to allocate Worker URMA recovery probe %s segment", purpose));
    Status rc = RegisterSegment(reinterpret_cast<uint64_t>(buffer), URMA_RECOVERY_PROBE_SEGMENT_SIZE);
    if (rc.IsError()) {
        LOG_IF(ERROR, munmap(buffer, URMA_RECOVERY_PROBE_SEGMENT_SIZE) != 0)
            << "Failed to unmap Worker URMA recovery probe " << purpose << " segment: " << StrErr(errno);
        return rc;
    }
    probeBuffer = buffer;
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

        urma_seg_t *segCtx = nullptr;
        uint32_t segCtxSize = 0;
        urma_status_t urmaStatus = ds_urma_get_seg_ctx(iter->second->Raw(), &segCtx, &segCtxSize);
        if (urmaStatus == URMA_SUCCESS && segCtx != nullptr && segCtxSize > 0) {
            segInfo->mutable_seg_ctx()->set_seg_blob(reinterpret_cast<const char *>(segCtx), segCtxSize);
            ds_urma_put_seg_ctx(segCtx);
            LOG(INFO) << "[URMA_CONNECT] Got delegated seg context, va=" << iter->second->Raw()->seg.ubva.va
                      << ", length=" << segCtxSize;
        } else {
            LOG(WARNING) << "[URMA_CONNECT] Failed to get delegated seg context, va="
                         << iter->second->Raw()->seg.ubva.va << ", status=" << urmaStatus;
        }
        LOG(INFO) << "local seg info: " << UrmaSeg::ToString(iter->second->Raw()->seg);
    }
    return Status::OK();
}

Status UrmaManager::GetSegmentInfo(uint64_t segmentAddress, UrmaImportSegmentPb &segmentInfo)
{
    PerfPoint point(PerfKey::URMA_GET_LOCAL_SEGMENT_INFO);
    std::shared_lock<std::shared_timed_mutex> lock(localMapMutex_);
    UrmaLocalSegmentMap::const_accessor accessor;
    CHECK_FAIL_RETURN_STATUS(localSegmentMap_->find(accessor, segmentAddress), K_NOT_FOUND,
                             "Local recovery probe segment is not registered");
    CHECK_FAIL_RETURN_STATUS(accessor->second != nullptr, K_RUNTIME_ERROR, "Local segment is null");
    auto *rawSegment = accessor->second->Raw();
    UrmaSeg::ToProto(rawSegment->seg, *segmentInfo.mutable_seg());

    urma_seg_t *segmentContext = nullptr;
    uint32_t segmentContextSize = 0;
    urma_status_t urmaStatus = ds_urma_get_seg_ctx(rawSegment, &segmentContext, &segmentContextSize);
    if (urmaStatus == URMA_SUCCESS && segmentContext != nullptr && segmentContextSize > 0) {
        segmentInfo.mutable_seg_ctx()->set_seg_blob(reinterpret_cast<const char *>(segmentContext),
                                                    segmentContextSize);
        ds_urma_put_seg_ctx(segmentContext);
        LOG(INFO) << "[URMA_CONNECT] Got delegated recovery segment context, va=" << rawSegment->seg.ubva.va
                  << ", length=" << segmentContextSize;
    } else {
        LOG(WARNING) << "[URMA_CONNECT] Failed to get delegated recovery segment context, va="
                     << rawSegment->seg.ubva.va << ", status=" << urmaStatus;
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

        urma_seg_t *segCtx = nullptr;
        uint32_t segCtxSize = 0;
        urma_status_t urmaStatus = ds_urma_get_seg_ctx(iter->second->Raw(), &segCtx, &segCtxSize);
        if (urmaStatus == URMA_SUCCESS && segCtx != nullptr && segCtxSize > 0) {
            segInfo->mutable_seg_ctx()->set_seg_blob(reinterpret_cast<const char *>(segCtx), segCtxSize);
            ds_urma_put_seg_ctx(segCtx);
            LOG(INFO) << "[URMA_CONNECT] Got delegated seg context (rsp), va=" << iter->second->Raw()->seg.ubva.va
                      << ", length=" << segCtxSize;
        } else {
            LOG(WARNING) << "[URMA_CONNECT] Failed to get delegated seg context (rsp), va="
                         << iter->second->Raw()->seg.ubva.va << ", status=" << urmaStatus;
        }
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
    auto traceGuard = Trace::Instance().SetTraceNewID(Trace::GenerateComponentTraceId("UrmaPerf"));
    // This is a startup-only flag. Disabled diagnostics must not invoke the provider's perf APIs.
    const bool enabled = FLAGS_enable_urma_perf;
    LOG(INFO) << "[URMA_PERF_CONTROL] enabled=" << static_cast<int>(enabled);
    RETURN_OK_IF_TRUE(!enabled);
    INJECT_POINT("UrmaManager.PerfBeforeSdk",
                 []() { return Status(K_RUNTIME_ERROR, "Stop before perf SDK for testing"); });
    constexpr uint32_t perfBufferLen = 16 * 1024;
    constexpr int sleepIntervalMs = 10;

    while (!serverStop_.load()) {
        urma_status_t ret = ds_urma_start_perf();
        if (ret != URMA_SUCCESS) {
            LOG_EVERY_N(WARNING, K_URMA_WARNING_LOG_EVERY_N) << "[URMA_PERF] Failed to start perf, ret = " << ret;
        }

        Timer timer;
        while (timer.ElapsedMilliSecond() < FLAGS_urma_perf_interval_ms && !serverStop_) {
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
    auto traceGuard = Trace::Instance().SetTraceNewID(Trace::GenerateComponentTraceId("UrmaPollJfc"));
    const auto setSchedRuntimeResult = SetCurrentThreadSchedRuntime(FLAGS_enable_sched_runtime);
    if (!setSchedRuntimeResult.success && !setSchedRuntimeResult.skipped) {
        char errMsg[256] = { 0 };
#if defined(__GLIBC__) && defined(_GNU_SOURCE)
        const char *error = strerror_r(setSchedRuntimeResult.err, errMsg, sizeof(errMsg));
#else
        const char *error =
            strerror_r(setSchedRuntimeResult.err, errMsg, sizeof(errMsg)) == 0 ? errMsg : "Unknown error";
#endif
        LOG(WARNING) << FormatString("Failed to set UrmaPollJfc sched runtime to %llu ns, errno: %d, error: %s",
                                     static_cast<unsigned long long>(GetSchedRuntimeNs()), setSchedRuntimeResult.err,
                                     error);
    } else if (setSchedRuntimeResult.success) {
        LOG(INFO) << "Set UrmaPollJfc sched runtime to " << GetSchedRuntimeNs() << " ns.";
    }
    // Keep the trace across poll attempts. In particular, sleepStartUs/sleepEndUs
    // describe the most recent sleep before polling, including when the next
    // PollJfcWait invocation gets a completion without sleeping first.
    UrmaWriteTrace pollTrace;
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
        Status rc = PollJfcWait(poll, urmaResource_->SendJfc(shard), MAX_POLL_JFC_TRY_CNT, pollTrace);
        if (rc.IsError() && rc.GetCode() != K_TRY_AGAIN) {
            LOG_EVERY_N(ERROR, K_URMA_ERROR_LOG_EVERY_N)
                << "[URMA_POLL_ERROR] PollJfcWait failed: " << rc.ToString();
        }

        // notify threads waiting on any finishedRequests
        NotifyPolled(poll, pollTrace);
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

Status UrmaManager::CheckAndNotify(const UrmaWriteTrace &pollTrace)
{
    return NotifyPolled(pollControl_, pollTrace);
}

Status UrmaManager::NotifyPolled(CompletionPoller &poll, const UrmaWriteTrace &pollTrace)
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
    const auto nextPruneMs = nextRetainedTimeoutPruneMs_.load(std::memory_order_acquire);
    if (poll.shard == 0 && nextPruneMs != 0) {
        const auto nowMs = static_cast<uint64_t>(GetSteadyClockTimeStampMs());
        if (nowMs >= nextPruneMs) {
            PruneRetainedTimeoutEvents(nowMs);
        }
    }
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
        std::shared_ptr<UrmaEvent> event;
        // Get the event for request Id
        if (GetEvent(requestId, event).IsOk()) {
            event->SetPollTrace(pollTrace);
            auto failedIt = poll.failed.find(requestId);
            int cqeStatus = 0;
            if (failedIt != poll.failed.end()) {
                cqeStatus = failedIt->second;
                event->SetFailed(cqeStatus);
                poll.failed.erase(failedIt);
            }
            // Business completion is independent from lane/WR accounting, which was already
            // settled by local_id while classifying this CQE.
            event->ObserveReadCompletion(poll.timing);
            const auto disposition = event->NotifyAllAndGetDisposition();
            event->CompleteReadGroup();
            const bool retainedTimeout = disposition == UrmaEvent::CompletionDisposition::RETAINED_TIMEOUT;
            const bool retained = retainedTimeout && ConsumeRetainedTimeoutEvent(requestId);
            if (retainedTimeout || disposition == UrmaEvent::CompletionDisposition::DISCARDED_TIMEOUT) {
                DeleteEvent(requestId);
            }
            if (retained || (cqeStatus == URMA_REMOTE_ACK_TIMEOUT_STATUS &&
                             disposition == UrmaEvent::CompletionDisposition::WAKE_WAITER)) {
                DispatchObservedCompletion(event, cqeStatus, disposition, retained);
            }
            VLOG(1) << "[UrmaEventHandler] [urma_request_id:" << requestId << "] Notifying the request";
            // remove request id from poll.finished set
            // we dont need lock for poll.finished as its accessed only by single thread
            it = poll.finished.erase(it);
        } else {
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
    INJECT_POINT_NO_RETURN("UrmaManager.DeleteEvent");
}

void UrmaManager::RegisterRetainedTimeoutEvent(uint64_t requestId)
{
    const uint64_t nowMs = GetSteadyClockTimeStampMs();
    PruneRetainedTimeoutEvents(nowMs);
    std::vector<uint64_t> evicted;
    {
        std::lock_guard<std::mutex> lock(retainedTimeoutMutex_);
        while (retainedTimeoutOrder_.size() >= MAX_RETAINED_TIMEOUT_EVENTS) {
            const auto oldest = retainedTimeoutOrder_.front();
            retainedTimeoutOrder_.pop_front();
            if (retainedTimeoutDeadlines_.erase(oldest) != 0) {
                evicted.emplace_back(oldest);
            }
        }
        const uint64_t expiresAtMs = nowMs + RETAINED_TIMEOUT_EVENT_TTL_MS;
        auto [iter, inserted] = retainedTimeoutDeadlines_.insert_or_assign(requestId, expiresAtMs);
        (void)iter;
        if (inserted) {
            retainedTimeoutOrder_.push_back(requestId);
        }
        const auto nextPruneMs = nextRetainedTimeoutPruneMs_.load(std::memory_order_relaxed);
        if (nextPruneMs == 0 || expiresAtMs < nextPruneMs) {
            nextRetainedTimeoutPruneMs_.store(expiresAtMs, std::memory_order_release);
        }
    }
    for (const auto eventId : evicted) {
        DeleteEvent(eventId);
        LOG_EVERY_N(WARNING, K_URMA_WARNING_LOG_EVERY_N)
            << "[URMA_RETAINED_EVENT_EVICTED] Evict oldest timed-out URMA Event, requestId=" << eventId
            << ", capacity=" << MAX_RETAINED_TIMEOUT_EVENTS;
    }
}

bool UrmaManager::ConsumeRetainedTimeoutEvent(uint64_t requestId)
{
    std::lock_guard<std::mutex> lock(retainedTimeoutMutex_);
    return retainedTimeoutDeadlines_.erase(requestId) != 0;
}

void UrmaManager::PruneRetainedTimeoutEvents(uint64_t nowMs)
{
    const auto nextPruneMs = nextRetainedTimeoutPruneMs_.load(std::memory_order_acquire);
    if (nextPruneMs == 0 || nowMs < nextPruneMs) {
        return;
    }
    std::vector<uint64_t> expired;
    {
        std::lock_guard<std::mutex> lock(retainedTimeoutMutex_);
        const auto lockedNextPruneMs = nextRetainedTimeoutPruneMs_.load(std::memory_order_relaxed);
        if (lockedNextPruneMs == 0 || nowMs < lockedNextPruneMs) {
            return;
        }
        while (!retainedTimeoutOrder_.empty()) {
            const auto requestId = retainedTimeoutOrder_.front();
            auto iter = retainedTimeoutDeadlines_.find(requestId);
            if (iter != retainedTimeoutDeadlines_.end() && iter->second > nowMs) {
                nextRetainedTimeoutPruneMs_.store(iter->second, std::memory_order_release);
                break;
            }
            retainedTimeoutOrder_.pop_front();
            if (iter != retainedTimeoutDeadlines_.end()) {
                expired.emplace_back(requestId);
                retainedTimeoutDeadlines_.erase(iter);
            }
        }
        if (retainedTimeoutOrder_.empty()) {
            nextRetainedTimeoutPruneMs_.store(0, std::memory_order_release);
        }
    }
    for (const auto requestId : expired) {
        DeleteEvent(requestId);
        LOG_EVERY_N(WARNING, K_URMA_WARNING_LOG_EVERY_N)
            << "[URMA_RETAINED_EVENT_EXPIRED] Delete timed-out URMA Event without completion, requestId="
            << requestId << ", ttlMs=" << RETAINED_TIMEOUT_EVENT_TTL_MS;
    }
}

void UrmaManager::ClearRetainedTimeoutEvents()
{
    std::vector<uint64_t> retained;
    {
        std::lock_guard<std::mutex> lock(retainedTimeoutMutex_);
        retained.reserve(retainedTimeoutDeadlines_.size());
        for (const auto &[requestId, deadline] : retainedTimeoutDeadlines_) {
            (void)deadline;
            retained.emplace_back(requestId);
        }
        retainedTimeoutDeadlines_.clear();
        retainedTimeoutOrder_.clear();
        nextRetainedTimeoutPruneMs_.store(0, std::memory_order_release);
    }
    for (const auto requestId : retained) {
        DeleteEvent(requestId);
    }
}

void UrmaManager::DispatchObservedCompletion(const std::shared_ptr<UrmaEvent> &event, int cqeStatus,
                                             UrmaEvent::CompletionDisposition disposition, bool retained)
{
    const auto &context = event->GetLateCompletionContext();
    const bool immediateAckTimeout = disposition == UrmaEvent::CompletionDisposition::WAKE_WAITER &&
                                     cqeStatus == URMA_REMOTE_ACK_TIMEOUT_STATUS && context.has_value() &&
                                     context->notifyRemoteAckTimeout;
    if (retained || immediateAckTimeout) {
        DispatchLateCompletion(event, cqeStatus);
    }
}

void UrmaManager::DispatchLateCompletion(const std::shared_ptr<UrmaEvent> &event, int cqeStatus)
{
    const bool isolationCompletion = cqeStatus == URMA_PORT_UNAVAILABLE_STATUS
                                     || cqeStatus == URMA_REMOTE_ACK_TIMEOUT_STATUS;
    if (event == nullptr || !isolationCompletion
        || !event->GetLateCompletionContext().has_value()) {
        return;
    }
    const auto &context = *event->GetLateCompletionContext();
    auto observer = context.observer.lock();
    if (observer == nullptr) {
        return;
    }
    UrmaLateCompletion completion{ event->GetRequestId(), cqeStatus, event->GetRemoteAddress(),
                                   event->GetRemoteInstanceId() };
    observer->OnLateUrmaCompletion(completion, context.ownerToken, context.peerToken);
}

Status UrmaManager::SealSendLaneLease(const std::shared_ptr<UrmaSendLaneLease> &laneLease)
{
    if (laneLease == nullptr) {
        return Status::OK();
    }
    return urmaResource_->SealActiveSendLane(laneLease);
}

bool UrmaManager::MaterializeRead(uint64_t requestId, std::shared_ptr<UrmaEvent> &event)
{
    return nativeRoutes_->Materialize(requestId, event, [&](const auto &owner, const auto &data, uint64_t createdUs) {
        auto item = std::make_shared<UrmaEvent>(requestId, owner, std::string{}, std::string{}, data.bytes,
                                                UrmaEvent::OperationType::READ, nullptr);
        item->SetReadCreateTimeUs(createdUs);
        item->SetLocalPortId(data.port);
        item->SetLocalPortChipId(data.chip);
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
    RETURN_STATUS(K_NOT_FOUND, FormatString("[urma_request_id:%zu] doesnt exist in event map", requestId));
}

Status UrmaManager::CreateEvent(uint64_t requestId, const std::shared_ptr<UrmaConnection> &connection,
                                const std::shared_ptr<UrmaSendLaneLease> &laneLease, const std::string &remoteAddress,
                                uint64_t dataSize, UrmaEvent::OperationType operationType,
                                std::atomic<int> *srcChipInflightCounter,
                                std::shared_ptr<EventWaiter> waiter, std::shared_ptr<UrmaEvent> *event,
                                std::optional<UrmaLateCompletionContext> lateCompletionContext,
                                bool observeGatherInflightDrain, const urma_read::Submitted *batch, size_t index)
{
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(laneLease != nullptr, K_RUNTIME_ERROR, "URMA send lane lease is null");
    auto jetty = laneLease->GetJetty();
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(jetty != nullptr, K_RUNTIME_ERROR, "URMA send lane Jetty is null");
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
        RETURN_STATUS_LOG_ERROR(K_DUPLICATED,
                                FormatString("[urma_request_id:%zu] already exists in event map", requestId));
    } else {
        CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(
            connection != nullptr, K_RUNTIME_ERROR,
            FormatString("[urma_request_id:%zu] Urma connection is null, remoteAddress=%s, op=%s", requestId,
                         remoteAddress, UrmaEvent::OperationTypeName(operationType)));
        const bool grouped = batch && batch->group;
        mapAccessor->second = std::make_shared<UrmaEvent>(
            requestId, laneLease, grouped ? std::string{} : remoteAddress,
            grouped ? std::string{} : connection->GetUrmaJfrInfo().uniqueInstanceId, dataSize, operationType,
            srcChipInflightCounter, std::move(waiter), std::move(lateCompletionContext), observeGatherInflightDrain);
        if (grouped) {
            mapAccessor->second->AttachReadGroup(batch->group, index);
        }
        if (batch && batch->trace) {
            mapAccessor->second->AttachReadTrace(batch->trace, index);
        }
        if (event != nullptr) {
            *event = mapAccessor->second;
        }
    }
    return Status::OK();
}

const char *UrmaManager::GetSrcChipInflightWrCountsString() const
{
    static thread_local char buffer[URMA_CHIP_INFLIGHT_LOG_BUFFER_SIZE];
    size_t length = 0;
    buffer[length++] = '{';
    bool first = true;
    for (size_t i = 0; i < srcChipInflightWrCounts_.size(); ++i) {
        const auto count = srcChipInflightWrCounts_[i].value.load(std::memory_order_relaxed);
        if (count == 0) {
            continue;
        }
        const auto written =
            std::snprintf(buffer + length, sizeof(buffer) - length, "%s%zu:%d", first ? "" : ",", i, count);
        if (written < 0 || static_cast<size_t>(written) >= sizeof(buffer) - length) {
            break;
        }
        length += static_cast<size_t>(written);
        first = false;
    }
    std::snprintf(buffer + length, sizeof(buffer) - length, "}");
    return buffer;
}

std::atomic<int> *UrmaManager::GetSrcChipInflightWrCounter(uint8_t chipId)
{
    if (chipId == INVALID_CHIP_ID || chipId >= srcChipInflightWrCounts_.size()) {
        return nullptr;
    }
    return &srcChipInflightWrCounts_[chipId].value;
}

void UrmaManager::RecordNumaWriteChipCounts(uint8_t srcChipId, uint8_t dstChipId)
{
    if (srcChipId < srcChipWriteCounts_.size() && srcChipId != INVALID_CHIP_ID) {
        srcChipWriteCounts_[srcChipId].fetch_add(1, std::memory_order_relaxed);
    }
    if (dstChipId < dstChipWriteCounts_.size() && dstChipId != INVALID_CHIP_ID) {
        dstChipWriteCounts_[dstChipId].fetch_add(1, std::memory_order_relaxed);
    }
}

void UrmaManager::RecordNumaWriteSourceSwitchCount(uint8_t transmittedSrcChipId, uint8_t selectedSrcChipId)
{
    if (transmittedSrcChipId == URMA_AFFINITY_SRC_CHIP_MIN && selectedSrcChipId == URMA_AFFINITY_SRC_CHIP_MAX) {
        src1Src2WriteCount_.fetch_add(1, std::memory_order_relaxed);
    } else if (transmittedSrcChipId == URMA_AFFINITY_SRC_CHIP_MAX
               && selectedSrcChipId == URMA_AFFINITY_SRC_CHIP_MIN) {
        src2Src1WriteCount_.fetch_add(1, std::memory_order_relaxed);
    }
}

const char *UrmaManager::GetNumaWriteChipCountsString() const
{
    static thread_local char buffer[URMA_CHIP_INFLIGHT_LOG_BUFFER_SIZE];
    const auto src1 = srcChipWriteCounts_[URMA_AFFINITY_SRC_CHIP_MIN].load(std::memory_order_relaxed);
    const auto src2 = srcChipWriteCounts_[URMA_AFFINITY_SRC_CHIP_MAX].load(std::memory_order_relaxed);
    const auto dst1 = dstChipWriteCounts_[URMA_AFFINITY_SRC_CHIP_MIN].load(std::memory_order_relaxed);
    const auto dst2 = dstChipWriteCounts_[URMA_AFFINITY_SRC_CHIP_MAX].load(std::memory_order_relaxed);
    const auto src1Src2 = src1Src2WriteCount_.load(std::memory_order_relaxed);
    const auto src2Src1 = src2Src1WriteCount_.load(std::memory_order_relaxed);
    static constexpr char initialFormat[] =
        "{src1:%lu,src2:%lu,dst1:%lu,dst2:%lu,src1_src2:%lu,"
        "src2_src1:%lu";
    size_t length = static_cast<size_t>(
        std::snprintf(buffer, sizeof(buffer), initialFormat, src1, src2, dst1, dst2, src1Src2, src2Src1));
    for (size_t chipId = URMA_AFFINITY_SRC_CHIP_MAX + 1;
         chipId < srcChipWriteCounts_.size() && length < sizeof(buffer); ++chipId) {
        const auto srcCount = srcChipWriteCounts_[chipId].load(std::memory_order_relaxed);
        const auto dstCount = dstChipWriteCounts_[chipId].load(std::memory_order_relaxed);
        if (srcCount == 0 && dstCount == 0) {
            continue;
        }
        const auto written = std::snprintf(buffer + length, sizeof(buffer) - length, ",src%zu:%lu,dst%zu:%lu",
                                           chipId, srcCount, chipId, dstCount);
        if (written < 0 || static_cast<size_t>(written) >= sizeof(buffer) - length) {
            break;
        }
        length += static_cast<size_t>(written);
    }
    if (length < sizeof(buffer)) {
        std::snprintf(buffer + length, sizeof(buffer) - length, "}");
    }
    return buffer;
}

UrmaManager::SrcChipSelectionDecision UrmaManager::BuildSrcChipSelectionDecision(uint8_t transmittedChipId,
                                                                                 uint64_t logicalWriteWrCount)
{
    const uint64_t sequence = affinitySrcChipIdSequence_.fetch_add(1, std::memory_order_relaxed);
    const uint8_t candidate =
        static_cast<uint8_t>(URMA_AFFINITY_SRC_CHIP_MIN + sequence % URMA_AFFINITY_SRC_CHIP_COUNT);
    return BuildSrcChipSelectionDecisionWithCandidate(transmittedChipId, logicalWriteWrCount, candidate);
}

UrmaManager::SrcChipSelectionDecision UrmaManager::BuildSrcChipSelectionDecisionWithCandidate(
    uint8_t transmittedChipId, uint64_t logicalWriteWrCount, uint8_t candidateChipId)
{
    const uint32_t srcChipPolicy = FLAGS_ub_numa_src_chip_policy;
    if (srcChipPolicy == static_cast<uint32_t>(UbNumaSrcChipPolicy::ROUND_ROBIN)) {
#ifdef WITH_TESTS
        INJECT_POINT_NO_RETURN("UrmaManager.SrcChipPolicy.RoundRobin");
#endif
    } else {
#ifdef WITH_TESTS
        INJECT_POINT_NO_RETURN("UrmaManager.SrcChipPolicy.RoundRobinWithAffinity");
#endif
    }
    const uint32_t threshold = ubNumaInflightWrDiffThreshold_;
    SrcChipSelectionDecision decision{ candidateChipId, candidateChipId, srcChipPolicy, threshold,
                                       std::max<uint64_t>(logicalWriteWrCount, 1) };
    if (threshold == 0) {
        return decision;
    }
    decision.chip1Inflight =
        std::max(srcChipInflightWrCounts_[URMA_AFFINITY_SRC_CHIP_MIN].value.load(std::memory_order_relaxed), 0);
    decision.chip2Inflight =
        std::max(srcChipInflightWrCounts_[URMA_AFFINITY_SRC_CHIP_MAX].value.load(std::memory_order_relaxed), 0);
#ifdef WITH_TESTS
    INJECT_POINT_NO_RETURN("UrmaManager.OverrideSrcChipInflightSnapshot", [&decision](int chip1, int chip2) {
        decision.chip1Inflight = std::max(chip1, 0);
        decision.chip2Inflight = std::max(chip2, 0);
    });
    auto overrideSrcChipPolicyDecision = [&decision](int chipId, int chip1, int chip2, int) {
        if (chipId >= URMA_AFFINITY_SRC_CHIP_MIN && chipId <= URMA_AFFINITY_SRC_CHIP_MAX) {
            decision.candidate = static_cast<uint8_t>(chipId);
        }
        decision.chip1Inflight = std::max(chip1, 0);
        decision.chip2Inflight = std::max(chip2, 0);
    };
    INJECT_POINT_NO_RETURN("UrmaManager.OverrideSrcChipPolicyDecision", std::move(overrideSrcChipPolicyDecision));
#endif
    decision.selected = decision.candidate;
    ApplySrcChipDepthFeedback(transmittedChipId, decision);
    return decision;
}

void UrmaManager::ApplySrcChipDepthFeedback(uint8_t transmittedChipId, SrcChipSelectionDecision &decision)
{
    decision.difference = decision.chip1Inflight >= decision.chip2Inflight
                              ? static_cast<uint64_t>(decision.chip1Inflight - decision.chip2Inflight)
                              : static_cast<uint64_t>(decision.chip2Inflight - decision.chip1Inflight);
    if (decision.difference > decision.threshold) {
        decision.selected =
            decision.chip1Inflight < decision.chip2Inflight ? URMA_AFFINITY_SRC_CHIP_MIN : URMA_AFFINITY_SRC_CHIP_MAX;
        decision.depthOverride = decision.selected != decision.candidate;
        return;
    }
    if (decision.policy != static_cast<uint32_t>(UbNumaSrcChipPolicy::ROUND_ROBIN_WITH_AFFINITY)
        || transmittedChipId < URMA_AFFINITY_SRC_CHIP_MIN || transmittedChipId > URMA_AFFINITY_SRC_CHIP_MAX
        || transmittedChipId == decision.candidate) {
        return;
    }
    const uint64_t affinityInflight = transmittedChipId == URMA_AFFINITY_SRC_CHIP_MIN
                                          ? static_cast<uint64_t>(decision.chip1Inflight)
                                          : static_cast<uint64_t>(decision.chip2Inflight);
    const uint64_t candidateInflight = decision.candidate == URMA_AFFINITY_SRC_CHIP_MIN
                                           ? static_cast<uint64_t>(decision.chip1Inflight)
                                           : static_cast<uint64_t>(decision.chip2Inflight);
    if (affinityInflight <= candidateInflight && decision.estimatedWrCount <= candidateInflight - affinityInflight) {
        decision.selected = transmittedChipId;
        decision.affinityOverride = true;
    }
}

bool UrmaManager::ShouldLogSrcChipSelection(const SrcChipSelectionDecision &decision)
{
    return decision.depthOverride;
}

void UrmaManager::ObserveSrcChipSelection(const SrcChipSelectionDecision &decision)
{
    if (ShouldLogSrcChipSelection(decision)) {
        LOG(INFO) << "[URMA_SRC_CHIP_BALANCE] override policy candidate " << static_cast<uint32_t>(decision.candidate)
            << " with chip " << static_cast<uint32_t>(decision.selected) << ", policy=" << decision.policy
            << ", chip1Inflight=" << decision.chip1Inflight << ", chip2Inflight=" << decision.chip2Inflight
            << ", difference=" << decision.difference << ", threshold=" << decision.threshold;
#ifdef WITH_TESTS
        INJECT_POINT_NO_RETURN("UrmaManager.SrcChipInflightBalanceOverride");
#endif
        return;
    }
#ifdef WITH_TESTS
    if (decision.affinityOverride) {
        INJECT_POINT_NO_RETURN("UrmaManager.SrcChipAffinityOverride");
    }
#endif
}

uint8_t UrmaManager::FinalizeSrcChipSelection(const SrcChipSelectionDecision &decision)
{
    ObserveSrcChipSelection(decision);
#ifdef WITH_TESTS
    if (decision.selected == URMA_AFFINITY_SRC_CHIP_MIN) {
        INJECT_POINT_NO_RETURN("UrmaManager.SrcChipSelected.1");
    } else {
        INJECT_POINT_NO_RETURN("UrmaManager.SrcChipSelected.2");
    }
#endif
    return decision.selected;
}

uint8_t UrmaManager::GetAffinitySrcChipId(uint8_t transmittedChipId, bool useNumaAffinity, uint64_t logicalWriteWrCount,
                                          uint8_t *candidateChipId)
{
    if (!useNumaAffinity || FLAGS_ub_numa_rr_type == static_cast<uint32_t>(UbNumaRrType::DISABLED)) {
        return transmittedChipId;
    }
    const auto decision = BuildSrcChipSelectionDecision(transmittedChipId, logicalWriteWrCount);
    if (candidateChipId != nullptr) {
        *candidateChipId = decision.candidate;
    }
    return FinalizeSrcChipSelection(decision);
}

uint8_t UrmaManager::GetAffinitySrcChipIdForPost(uint8_t transmittedChipId, bool useNumaAffinity, bool firstPost,
                                                 uint8_t logicalWriteChipId, uint64_t logicalWriteWrCount,
                                                 uint8_t *candidateChipId)
{
    if (!useNumaAffinity || FLAGS_ub_numa_rr_type == static_cast<uint32_t>(UbNumaRrType::DISABLED)) {
        if (candidateChipId != nullptr) {
            *candidateChipId = transmittedChipId;
        }
        return transmittedChipId;
    }
    if (FLAGS_ub_numa_rr_type == static_cast<uint32_t>(UbNumaRrType::PER_POST) || firstPost) {
        const uint64_t selectionWrCount =
            FLAGS_ub_numa_rr_type == static_cast<uint32_t>(UbNumaRrType::PER_POST) ? 1 : logicalWriteWrCount;
        return GetAffinitySrcChipId(transmittedChipId, true, selectionWrCount, candidateChipId);
    }
    return logicalWriteChipId;
}

uint8_t UrmaManager::GetAffinitySrcChipIdWithCandidate(uint8_t transmittedChipId, bool useNumaAffinity,
                                                       uint64_t logicalWriteWrCount, uint8_t candidateChipId)
{
    if (!useNumaAffinity || FLAGS_ub_numa_rr_type == static_cast<uint32_t>(UbNumaRrType::DISABLED)) {
        return transmittedChipId;
    }
    const auto decision =
        BuildSrcChipSelectionDecisionWithCandidate(transmittedChipId, logicalWriteWrCount, candidateChipId);
    return FinalizeSrcChipSelection(decision);
}

UrmaManager::UrmaNumaPostConfig UrmaManager::ResolveNumaPostConfig(uint8_t transmittedSrcChipId, uint8_t dstChipId,
                                                                   bool firstPost, uint8_t logicalWriteChipId,
                                                                   uint64_t logicalWriteWrCount,
                                                                   uint8_t candidateChipId)
{
    bool enabled = urmaResource_->IsBonding() && IsUbNumaAffinityEnabled() && transmittedSrcChipId != INVALID_CHIP_ID
                   && dstChipId != INVALID_CHIP_ID;
#ifdef WITH_TESTS
    // URMA Mock remaps anonymous registered memory onto memfd-backed VMAs for cross-process access. That remap
    // intentionally cannot preserve physical NUMA placement, so end-to-end tests inject a valid chip while allocator
    // and binding-plan tests independently cover placement.
    INJECT_POINT_NO_RETURN("UrmaManager.ForceNumaAffinityForMock",
                           [&enabled, &transmittedSrcChipId](bool forceEnabled) {
        if (forceEnabled) {
            enabled = true;
            if (transmittedSrcChipId < URMA_AFFINITY_SRC_CHIP_MIN
                || transmittedSrcChipId > URMA_AFFINITY_SRC_CHIP_MAX) {
                transmittedSrcChipId = URMA_AFFINITY_SRC_CHIP_MIN;
            }
        }
    });
#endif
    uint8_t resolvedCandidateChipId = candidateChipId;
    const bool reuseLogicalWriteCandidate =
        candidateChipId >= URMA_AFFINITY_SRC_CHIP_MIN && candidateChipId <= URMA_AFFINITY_SRC_CHIP_MAX
        && FLAGS_ub_numa_rr_type == static_cast<uint32_t>(UbNumaRrType::PER_LOGICAL_WRITE);
    const auto srcChipId =
        reuseLogicalWriteCandidate
            ? GetAffinitySrcChipIdWithCandidate(transmittedSrcChipId, enabled, logicalWriteWrCount, candidateChipId)
            : GetAffinitySrcChipIdForPost(transmittedSrcChipId, enabled, firstPost, logicalWriteChipId,
                                          logicalWriteWrCount, &resolvedCandidateChipId);
    return { enabled, srcChipId, resolvedCandidateChipId, GetSrcChipInflightWrCounter(srcChipId) };
}

void UrmaManager::LogUrmaWaitToFinishElapsed(uint64_t requestId, const std::shared_ptr<UrmaEvent> &event,
                                             uint64_t totalElapsedUs, double totalElapsedMs, double waitElapsedMs,
                                             uint64_t wakeSchedLatencyUs, uint64_t completionObservationLatencyUs,
                                             uint64_t eventProcessingAndWaitLatencyUs, const Status &waitRc,
                                             bool isWaitTimeout) const
{
    auto config = GetServerLatencyTraceConfig();
    auto formatWrTokenSnapshot = [this] {
        if (urmaResource_->WrTokenCapacity() == 0) {
            return std::string("{outstanding:0,capacity:0,waiting:0,peak:0}");
        }
        const auto snapshot = urmaResource_->GetWrTokenSnapshot();
        return FormatString("{outstanding:%u,capacity:%u,waiting:%zu,peak:%u}", snapshot.outstanding,
                            snapshot.capacity, snapshot.waiting, snapshot.peak);
    };
    UrmaWriteTrace trace;
    if (!isWaitTimeout) {
        trace = event->GetWriteTrace();
    } else {
        trace.postUs = URMA_TIMEOUT_LOG_INVALID_U64;
        trace.waitUs = URMA_TIMEOUT_LOG_INVALID_U64;
        trace.pollBeginUs = URMA_TIMEOUT_LOG_INVALID_U64;
        trace.sleepStartUs = URMA_TIMEOUT_LOG_INVALID_U64;
        trace.sleepEndUs = URMA_TIMEOUT_LOG_INVALID_U64;
        trace.pollEndUs = URMA_TIMEOUT_LOG_INVALID_U64;
        trace.notifyUs = URMA_TIMEOUT_LOG_INVALID_U64;
        trace.awakeUs = URMA_TIMEOUT_LOG_INVALID_U64;
        trace.observedUs = URMA_TIMEOUT_LOG_INVALID_U64;
        trace.writeChunkIndex = URMA_TIMEOUT_LOG_INVALID_U64;
        trace.writeChunkCount = URMA_TIMEOUT_LOG_INVALID_U64;
    }
    const auto sendChipId = event->GetSendChipId();
    const auto dstChipId = event->GetDstChipId();
    const auto portChipId =
        isWaitTimeout ? URMA_TIMEOUT_LOG_INVALID_PORT_CHIP_ID : event->GetLocalPortChipId();
    const auto portId = isWaitTimeout ? URMA_TIMEOUT_LOG_INVALID_PORT_ID : event->GetLocalPortId();
    const ChipPath chipPath{ sendChipId, portChipId, dstChipId };
    SLOW_LOG_IF_OR_VLOG(
        INFO, (config.rpcSlowerThanUs > 0 && totalElapsedUs >= config.rpcSlowerThanUs) || FLAGS_enable_perf_trace_log,
        1,
        "[URMA_ELAPSED_TOTAL] [urma_request_id:"
            << requestId << "] urma post to completion cost: " << totalElapsedMs
            << "ms, condition_wait: " << waitElapsedMs
            << "ms, src:" << localUrmaInfo_.localAddress.ToString()
            << ", dst:" << event->GetRemoteAddress() << ", data_size:" << event->GetDataSize()
            << ", write_chunk_idx:" << trace.writeChunkIndex << ", write_chunk_cnt:" << trace.writeChunkCount
            << ", cpu_id:" << sched_getcpu() << ", status: " << waitRc.ToString()
            << ", cqe_status:"
            << (isWaitTimeout ? URMA_TIMEOUT_LOG_INVALID_CQE_STATUS : event->GetStatusCode())
            << ", inflight_wr_cnt: " << InflightEvents()
            << ", urma_event_map_size:" << tbbEventMap_.size()
            << ", wr_token:" << formatWrTokenSnapshot()
            << ", wake_delay:" << wakeSchedLatencyUs
            << ", observe_delay:" << completionObservationLatencyUs
            << ", chain_delay:" << eventProcessingAndWaitLatencyUs
            << ", chip_inflight:{post:[" << event->GetPostSrcChipInflight()
            << "],cur:[" << GetSrcChipInflightWrCountsString() << "]}"
            << ", port_id:" << portId
            << ", chip_id:" << chipPath
            << ", active_jetty:" << urmaResource_->GetActiveSendJettyCount()
            << ", trace_us:{post:" << trace.postUs << ", wait:" << GetTraceOffsetUs(trace.waitUs, trace.postUs)
            << ", poll_begin:" << GetTraceOffsetUs(trace.pollBeginUs, trace.postUs)
            << ", sleep_start:" << GetTraceOffsetUs(trace.sleepStartUs, trace.postUs)
            << ", sleep_end:" << GetTraceOffsetUs(trace.sleepEndUs, trace.postUs)
            << ", poll_end:" << GetTraceOffsetUs(trace.pollEndUs, trace.postUs)
            << ", notify:" << GetTraceOffsetUs(trace.notifyUs, trace.postUs)
            << ", awake:" << GetTraceOffsetUs(trace.awakeUs, trace.postUs)
            << ", observed:" << GetTraceOffsetUs(trace.observedUs, trace.postUs)
            << ", waited:" << trace.waitedForNotification << ", pre_ready:" << trace.preCompletedBeforeWait
            << ", prior_wake:" << trace.wokenByPreviousEvent << ", chain_valid:"
            << trace.eventProcessingAndWaitLatencyValid << "}");
}

Status UrmaManager::CreateUrmaWaitTimeoutStatus(uint64_t requestId, const std::shared_ptr<UrmaEvent> &event,
                                                double elapsedMs, const std::string &reason) const
{
    const auto srcAddress = localUrmaInfo_.localAddress.ToString();
    uint32_t jettyId = 0;
    uint32_t pendingWrs = 0;
    uint32_t orphanWrs = 0;
    if (auto laneLease = event->GetLaneLease().lock(); laneLease != nullptr) {
        if (auto jetty = laneLease->GetJetty(); jetty != nullptr) {
            jettyId = jetty->GetJettyId();
            pendingWrs = laneLease->GetPendingWrCount();
            orphanWrs = jetty->GetOrphanWrCount();
        }
    }
    const auto formatWrTokenSnapshot = [this] {
        if (urmaResource_->WrTokenCapacity() == 0) {
            return std::string("{outstanding:0,capacity:0,waiting:0,peak:0}");
        }
        const auto snapshot = urmaResource_->GetWrTokenSnapshot();
        return FormatString("{outstanding:%u,capacity:%u,waiting:%zu,peak:%u}", snapshot.outstanding,
                            snapshot.capacity, snapshot.waiting, snapshot.peak);
    };
    const auto message = FormatString(
        "[URMA_WAIT_TIMEOUT] [urma_request_id:%zu] timedout waiting, elapsedMs=%f, srcAddress=%s, "
        "targetAddress=%s, remoteInstanceId=%s, dataSize=%zu, op=%s, reason=%s, event_map_size=%zu, "
        "retained_timeout=%d, jetty_id=%u, pending_wrs=%u, orphan_wrs=%u, wr_token=%s",
        requestId, elapsedMs, srcAddress.c_str(), event->GetRemoteAddress().c_str(),
        event->GetRemoteInstanceId().c_str(), static_cast<size_t>(event->GetDataSize()),
        UrmaEvent::OperationTypeName(event->GetOperationType()), reason.c_str(), tbbEventMap_.size(),
        event->IsTimedOutRetained(), jettyId, pendingWrs, orphanWrs, formatWrTokenSnapshot());
    // Message also propagates inside the returned Status.
    LOG(WARNING) << message;
    return Status(K_URMA_WAIT_TIMEOUT, message);
}

Status UrmaManager::WaitForUrmaEvent(uint64_t requestId, int64_t timeoutMs,
                                     const std::shared_ptr<UrmaEvent> &event, UrmaWriteFailure *failure,
                                     UrmaSequentialWaitContext *waitContext)
{
    auto scheduleTimedOutLane = [this, requestId, &event]() {
        auto laneLease = event->GetLaneLease().lock();
        if (laneLease != nullptr) {
            urmaResource_->ScheduleTimedOutSendLane(laneLease, requestId, event->GetRemoteAddress(),
                                                    event->GetRemoteInstanceId());
        }
    };
    if (timeoutMs < 0) {
        event->MarkWaitTimedOut([this, requestId]() { RegisterRetainedTimeoutEvent(requestId); });
        scheduleTimedOutLane();
        return CreateUrmaWaitTimeoutStatus(requestId, event, 0, "request deadline already expired");
    }
    // Test-only: simulate a real UB link-down (URMA completion never arrives).
    // Sleep a fixed 2000ms instead of timeoutMs so teardown cannot race a long request timeout.
    // The delay exceeds the test client's 1s RPC deadline, allowing the circuit breaker to
    // observe the timeout before this injected worker-side timeout is returned.
    INJECT_POINT("UrmaManager.UrmaWaitNoCompletionHang", [this, &event]() {
        constexpr int64_t hangMs = 2000;
        SleepCurrentFor(std::chrono::milliseconds(hangMs));
        auto jetty = event->GetJetty().lock();
        if (jetty != nullptr) {
            LOG_IF_ERROR(urmaResource_->RetireActiveSendLane(jetty->GetJettyId()),
                         "Failed to retire active URMA lane for no-completion-hang inject");
        }
        return Status(K_URMA_WAIT_TIMEOUT,
                      FormatString("[URMA_WAIT_TIMEOUT] inject no-completion hang (link down): %ldms", hangMs));
    });
    PerfPoint waitPoint(PerfKey::URMA_WAIT_TIME);
    Timer waitTimer;
    event->SetWriteWaitTimeUs(waitTimer.GetStartTimeStampUs());
    Status waitRc = event->WaitFor(std::chrono::milliseconds(timeoutMs), waitContext,
                                   [this, requestId]() { RegisterRetainedTimeoutEvent(requestId); });
    waitTimer.Stop();
    const auto endWaitTimeUs = waitTimer.GetEndTimeStampUs();
    constexpr double US_TO_MS = 1000.0;
    auto totalElapsedUs = endWaitTimeUs - event->GetCreateTimeUs();
    // UrmaEvent::WaitFor returns K_URMA_WAIT_TIMEOUT; keep K_RPC_DEADLINE_EXCEEDED for older Event paths.
    const bool isUrmaWaitTimeout =
        waitRc.GetCode() == StatusCode::K_URMA_WAIT_TIMEOUT || waitRc.GetCode() == StatusCode::K_RPC_DEADLINE_EXCEEDED;
    uint64_t completionObservationLatencyUs = URMA_TIMEOUT_LOG_INVALID_U64;
    uint64_t urmaElapsedUs = totalElapsedUs;
    if (!isUrmaWaitTimeout) {
        completionObservationLatencyUs = event->GetCompletionObservationLatencyUs();
        urmaElapsedUs = totalElapsedUs >= completionObservationLatencyUs
                            ? totalElapsedUs - completionObservationLatencyUs
                            : 0;
    }
    auto totalElapsedMs = static_cast<double>(urmaElapsedUs) / US_TO_MS;
    metrics::GetHistogram(static_cast<uint16_t>(metrics::KvMetricId::URMA_WAIT_LATENCY)).Observe(totalElapsedUs);
    auto waitElapsedMs = waitTimer.ElapsedMicroSecond() / US_TO_MS;
    GetWorkerTimeCost().Append("Urma wait time.", static_cast<uint64_t>(totalElapsedMs));
    if (isUrmaWaitTimeout) {
        LogUrmaWaitToFinishElapsed(requestId, event, totalElapsedUs, totalElapsedMs, waitElapsedMs,
                                   URMA_TIMEOUT_LOG_INVALID_U64, URMA_TIMEOUT_LOG_INVALID_U64,
                                   URMA_TIMEOUT_LOG_INVALID_U64, waitRc, true);
        scheduleTimedOutLane();
        return CreateUrmaWaitTimeoutStatus(requestId, event, totalElapsedMs, waitRc.GetMsg());
    }
    auto wakeSchedLatencyUs = event->GetWakeSchedLatencyUs();
    auto eventProcessingAndWaitLatencyUs = event->GetEventProcessingAndWaitLatencyUs();
    LogUrmaWaitToFinishElapsed(requestId, event, totalElapsedUs, totalElapsedMs, waitElapsedMs, wakeSchedLatencyUs,
                               completionObservationLatencyUs, eventProcessingAndWaitLatencyUs, waitRc, false);
    if (event->IsFailed() && failure != nullptr) {
        const int cqeStatus = event->GetStatusCode();
        if (!failure->cqeStatus.has_value() || cqeStatus == URMA_PORT_UNAVAILABLE_STATUS) {
            failure->cqeStatus = cqeStatus;
        }
    }
    RETURN_IF_NOT_OK(waitRc);
    waitPoint.Record();
    return Status::OK();
}

Status UrmaManager::WaitToFinish(uint64_t requestId, int64_t timeoutMs, UrmaWriteFailure *failure,
                                 UrmaSequentialWaitContext *waitContext)
{
    PerfPoint point(PerfKey::URMA_WAIT_TO_FINISH);
    // This legacy injection models a wait call that fails before it obtains an event.
    // Keep it before GetEvent: moving it below changes the ST from a fallback error-path
    // test into a destructive in-flight lane-retirement test.
    INJECT_POINT("UrmaManager.UrmaWaitError", []() { return Status(K_URMA_WAIT_TIMEOUT, "Inject urma wait error"); });
    std::shared_ptr<UrmaEvent> event;
    RETURN_IF_NOT_OK(GetEvent(requestId, event));
    // Unlike UrmaWaitError, this test hook models a timeout after an event owns an in-flight lane.
    INJECT_POINT("UrmaManager.UrmaWaitInFlightTimeout", [&timeoutMs](int64_t injectedTimeoutMs) {
        timeoutMs = injectedTimeoutMs;
        return Status::OK();
    });
    // use this unique request id as key to wait
    // wait until timeout

    bool retainTimedOutEvent = false;
    Raii deleteEvent([this, &requestId, &retainTimedOutEvent]() {
        if (!retainTimedOutEvent) {
            DeleteEvent(requestId);
        }
    });
    Status waitRc = WaitForUrmaEvent(requestId, timeoutMs, event, failure, waitContext);
    retainTimedOutEvent = event->IsTimedOutRetained();
    RETURN_IF_NOT_OK(waitRc);
    RETURN_IF_NOT_OK(HandleUrmaEvent(requestId, event));
    return Status::OK();
}

Status UrmaManager::HandleUrmaEvent(uint64_t requestId, const std::shared_ptr<UrmaEvent> &event)
{
    RETURN_OK_IF_TRUE(!event->IsFailed());

    const auto statusCode = event->GetStatusCode();
    auto errMsg = FormatString(
        "Polling failed with an error, urma_request_id:%zu, localAddress=%s, remoteAddress=%s, "
        "remoteInstanceId=%s, op=%s, dataSize=%zu, cqeStatus=%d",
        requestId, localUrmaInfo_.localAddress.ToString(),
        event->GetRemoteAddress().empty() ? "unknown" : event->GetRemoteAddress().c_str(),
        event->GetRemoteInstanceId(), UrmaEvent::OperationTypeName(event->GetOperationType()),
        static_cast<size_t>(event->GetDataSize()), statusCode);

    Status rc(K_URMA_ERROR, errMsg);
    LOG(ERROR) << "[URMA_COMPLETION_FAILED] " << rc.ToString();
    return rc;
}

Status UrmaManager::AcquireSendLaneFromConnection(const std::shared_ptr<UrmaConnection> &connection,
                                                  std::shared_ptr<UrmaJetty> &jetty, urma_target_jetty_t *&targetJetty,
                                                  bool *blocked)
{
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(connection != nullptr, K_RUNTIME_ERROR, "Urma connection is null");
    connection->lastActiveMs_.store(static_cast<uint64_t>(GetSteadyClockTimeStampMs()), std::memory_order_relaxed);
    // Bound the per-peer wait by the remaining API deadline so stuck Jettys cannot block callers indefinitely.
    const int64_t remainingUs = ApiDeadline::Instance().ApiRemainingUs();
    RETURN_IF_NOT_OK(connection->AcquireInflightSlot(remainingUs, blocked));
    const auto acquireJettyStartUs = static_cast<uint64_t>(GetSteadyClockTimeStampUs());
    auto rc = urmaResource_->AcquireJetty(jetty);
    const auto acquireJettyUs = static_cast<uint64_t>(GetSteadyClockTimeStampUs()) - acquireJettyStartUs;
    const auto config = GetServerLatencyTraceConfig();
    SLOW_LOG_IF_OR_VLOG(
        INFO, config.processSlowerThanUs > 0 && acquireJettyUs >= config.processSlowerThanUs, 1,
        "[URMA_SEND_LANE_PHASE] phase=acquireJetty, costUs="
            << acquireJettyUs << ", target=" << connection->GetUrmaJfrInfo().localAddress.ToString()
            << ", remoteInstanceId=" << connection->GetUrmaJfrInfo().uniqueInstanceId
            << ", status=" << rc.ToString());
    if (rc.IsError()) {
        if (blocked && rc.GetCode() == K_URMA_TRY_AGAIN) {
            connection->ReleaseInflightSlot();
            *blocked = true;
            return rc;
        }
        connection->OnTransferFinished(false);
        connection->ReleaseInflightSlot();
        if (rc.GetCode() == K_URMA_TRY_AGAIN) {
            INJECT_POINT("UrmaManager.AcquireSendLaneFromConnection.PoolExhausted");
            const auto stats = urmaResource_->GetSendJettyPoolStats();
            const auto &jfrInfo = connection->GetUrmaJfrInfo();
            const auto srcAddress = localUrmaInfo_.localAddress.ToString();
            const auto targetAddress = jfrInfo.localAddress.ToString();
            const Status backpressure(
                K_URMA_TRY_AGAIN,
                FormatString("URMA send Jetty lane pool exhausted, poolSize=%zu, idleCount=%zu, inUseCount=%zu, "
                             "srcAddress=%s, targetAddress=%s, remoteInstanceId=%s, cause=%s",
                             stats.poolSize, stats.idleCount, stats.inUseCount, srcAddress.c_str(),
                             targetAddress.c_str(), jfrInfo.uniqueInstanceId.c_str(), rc.ToString().c_str()));
            LOG_EVERY_N(ERROR, K_URMA_POOL_EXHAUSTED_LOG_EVERY_N) << backpressure.ToString();
            return backpressure;
        }
        return rc;
    }
    jetty->BindConnection(connection);
    targetJetty = connection->GetTargetJetty();
    if (targetJetty == nullptr) {
        urmaResource_->ReleaseJetty(jetty);
        jetty.reset();
        connection->OnTransferFinished(false);
        connection->ReleaseInflightSlot();
        const auto &jfrInfo = connection->GetUrmaJfrInfo();
        const auto srcAddress = localUrmaInfo_.localAddress.ToString();
        const auto targetAddress = jfrInfo.localAddress.ToString();
        RETURN_STATUS_LOG_ERROR(
            K_RUNTIME_ERROR,
            FormatString("Connection has no imported remote target Jetty, srcAddress=%s, targetAddress=%s, "
                         "remoteInstanceId=%s",
                         srcAddress.c_str(), targetAddress.c_str(), jfrInfo.uniqueInstanceId.c_str()));
    }
    return Status::OK();
}

Status UrmaManager::TryRecoverFailedJettyFromCompletion(uint64_t requestId, int statusCode, uint32_t jettyId)
{
    const auto policy = GetUrmaErrorHandlePolicy(statusCode);
    if (policy != UrmaErrorHandlePolicy::RECREATE_JETTY) {
        return Status::OK();
    }

    const auto activeRetireRc = urmaResource_->RetireActiveSendLane(jettyId);
    if (activeRetireRc.IsOk()) {
        LOG_EVERY_N(WARNING, K_URMA_WARNING_LOG_EVERY_N)
            << "[URMA_RECREATE_JETTY] [urma_request_id:" << requestId
            << "] Retired active lane from completion, jettyId=" << jettyId << ", cqeStatus=" << statusCode;
        return Status::OK();
    }
    // The shared JFC can report a Jetty that is not represented by the active send-lane registry,
    // or another fault path may already have removed its lane. Preserve the registry lookup so
    // retirement remains compatible and idempotent for those completions.
    std::shared_ptr<UrmaJetty> failedJetty;
    auto lookupRc = urmaResource_->GetJettyById(jettyId, failedJetty);
    if (lookupRc.IsError() || failedJetty == nullptr) {
        LOG_EVERY_N(WARNING, K_URMA_WARNING_LOG_EVERY_N)
            << "[URMA_RECREATE_JETTY_SKIP] [urma_request_id:" << requestId << "] Completion Jetty " << jettyId
            << " is not found, cqeStatus=" << statusCode << ", rc=" << lookupRc.ToString();
        return Status::OK();
    }

    LOG_EVERY_N(WARNING, K_URMA_WARNING_LOG_EVERY_N)
        << "[URMA_RECREATE_JETTY] [urma_request_id:" << requestId << "] Trigger from completion, jettyId=" << jettyId
        << ", cqeStatus=" << statusCode;
    return urmaResource_->RetireJetty(failedJetty);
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
    INJECT_POINT(
        "UrmaManager.CheckCompletionRecordStatus.AfterPrimaryInject", [&completeRecords](int index, int status) {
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
        // FLUSH_ERR_DONE is a Jetty-lifecycle event. Its user_ctx is a fake value, so only
        // local_id may be used to advance the already-published pending-delete record.
        if (crStatus == URMA_CR_WR_FLUSH_ERR_DONE) {
            LOG(INFO) << "[URMA_POLL_JFC] Write flush error done for jetty id: " << jettyId;
            LOG_IF_ERROR(urmaResource_->HandleFlushErrDone(jettyId),
                         FormatString("[URMA_FLUSH_JETTY_FAILED] jettyId=%u", jettyId));
            continue;
        }
        const auto userCtx = completeRecords[i].user_ctx;
        uint32_t portId = UINT8_MAX;
        auto portChipId = URMA_TIMEOUT_LOG_INVALID_PORT_CHIP_ID;
#if defined(BONDP_HAS_DATAPATH_QUERY) && !defined(DS_URMA_PHYSICAL_ONLY)
        if (urmaResource_->IsBonding()) {
            const auto localPort = ds_bondp_get_cr_local_port_id(&completeRecords[i]);
            portId = localPort.bs.port_idx;
            portChipId = localPort.bs.chip_id;
        }
#endif
        auto routed = nativeRoutes_ ? nativeRoutes_->ObservePort(userCtx, portId, portChipId) : std::nullopt;
        if (!routed.has_value()) {
            std::shared_ptr<UrmaEvent> event;
            if (GetEvent(userCtx, event).IsOk()) {
                event->SetLocalPortId(portId);
                event->SetLocalPortChipId(portChipId);
            } else {
                LOG(INFO) << "[UrmaEventHandler] [urma_request_id:" << userCtx
                          << "] Event is missing, dropping request, port_id=" << portId;
            }
        } else if (!*routed) {
            if (crStatus == URMA_CR_SUCCESS) {
                continue;
            }
            if (GetUrmaErrorHandlePolicy(crStatus) != UrmaErrorHandlePolicy::RECREATE_JETTY) {
                failedCompletedReqs[userCtx] = crStatus;
                continue;
            }
        }

        if (urmaResource_->WrTokenCapacity() != 0) {
            std::shared_ptr<UrmaJetty> completedJetty;
            if (urmaResource_->GetJettyById(jettyId, completedJetty).IsOk()) {
                completedJetty->CompleteWr(userCtx);
            }
        }
        // Settle transport ownership by Jetty identity and request generation before notifying
        // the business request. This prevents an old CQE from consuming a reused lane's WR count.
        if (crStatus == URMA_CR_SUCCESS
            || GetUrmaErrorHandlePolicy(crStatus) != UrmaErrorHandlePolicy::RECREATE_JETTY) {
            LOG_IF_ERROR(urmaResource_->CompleteActiveSendLane(jettyId, userCtx, crStatus),
                         FormatString("[URMA_SEND_LANE_COMPLETE_FAILED] jettyId=%u", jettyId));
        } else {
            uint64_t requestIdFloor = 0;
            if (urmaResource_->IsStaleSendCompletion(jettyId, userCtx, requestIdFloor)) {
                LOG_EVERY_N(WARNING, K_URMA_WARNING_LOG_EVERY_N)
                    << "[URMA_STALE_FATAL_CQE] [urma_request_id:" << userCtx
                    << "] A stale fatal CQE still invalidates the physical Jetty, jettyId=" << jettyId
                    << ", floor_urma_request_id=" << requestIdFloor << ", cqeStatus=" << crStatus;
            }
            LOG_IF_ERROR(TryRecoverFailedJettyFromCompletion(userCtx, crStatus, jettyId),
                         FormatString("[URMA_RECREATE_JETTY_FAILED] [urma_request_id:%zu] jettyId=%u, cqeStatus=%d",
                                      userCtx, jettyId, crStatus));
        }
#ifdef BUILD_PIPLN_H2D
        bool consumed = false;
        if (!packedSecondary_ && !routed.has_value()) {
            std::unique_lock<std::mutex> lock(pipelineCallbackMutex_, std::defer_lock);
            if (urmaResource_->CompletionShards() > 1) {
                lock.lock();
            }
            consumed = OsXprtPipln::PiplnH2DRecvEventHook(&completeRecords[i]);
        }
        if (consumed) {
            std::shared_ptr<UrmaEvent> event;
            if (GetEvent(completeRecords[i].user_ctx, event).IsOk()) {
                // The send lane was already settled by local_id before the pipeline consumed this event.
                DeleteEvent(completeRecords[i].user_ctx);
            }
            continue;
        }
#endif

        // Classify the business result by request identity for CheckAndNotify().
        if (crStatus == URMA_CR_SUCCESS) {
            VLOG(1) << "[URMA_POLL_JFC] [urma_request_id:" << userCtx << "] Got event";
            if (batch) {
                candidates[candidateCount++] = userCtx;
            } else {
                successCompletedReqs.insert(userCtx);
            }
        } else {
            LOG_EVERY_N(ERROR, FAILURE_LOG_RATE) << FormatString(
                "[URMA_POLL_JFC]: [urma_request_id:%zu] urma_poll_jfc return failed completion record, "
                "CR.status: %d, port_id: %u",
                userCtx, crStatus, portId);
            failedCompletedReqs[userCtx] = crStatus;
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

Status UrmaManager::DrainJfcCompletions(urma_jfc_t *jfc, UrmaWriteTrace &pollTrace)
{
    Status pollStatus = Status::OK();
    std::array<urma_cr_t, URMA_COMPLETION_POLL_BATCH_SIZE> records{};
    int completionCount = 0;
    do {
        Timer pollTimer;
        completionCount = PollCompletions(pollControl_, jfc, URMA_COMPLETION_POLL_BATCH_SIZE, records.data());
        pollTimer.Stop();
        CHECK_FAIL_RETURN_STATUS(completionCount >= 0
                                     && static_cast<uint32_t>(completionCount) <= URMA_COMPLETION_POLL_BATCH_SIZE,
                                 K_URMA_ERROR, "Failed to poll URMA event completions");
        if (completionCount > 0) {
            pollTrace.pollBeginUs = pollTimer.GetStartTimeStampUs();
            pollTrace.pollEndUs = pollTimer.GetEndTimeStampUs();
            auto status = CheckCompletionRecordStatus(records.data(), completionCount, pollControl_.finished,
                                                      pollControl_.failed, &pollControl_);
            // A busy JFC may never become empty while other requests keep submitting.
            CheckAndNotify(pollTrace);
            if (status.IsError() && pollStatus.IsOk()) {
                pollStatus = status;
            }
        }
    } while (completionCount > 0 && !serverStop_.load());
    return pollStatus;
}

Status UrmaManager::PollJfcEvent(urma_jfc_t *jfc, UrmaWriteTrace &pollTrace)
{
    CHECK_FAIL_RETURN_STATUS(jfc != nullptr, K_URMA_ERROR, "URMA JFC is null");
    constexpr int maxEvents = 1;
    constexpr int eventWaitTimeoutMs = 100;
    std::array<urma_jfc_t *, maxEvents> eventJfcs{};
    Timer waitTimer;
    const int eventCount = ds_urma_wait_jfc(urmaResource_->GetJfce(), maxEvents, eventWaitTimeoutMs, eventJfcs.data());
    waitTimer.Stop();
    pollTrace.sleepStartUs = waitTimer.GetStartTimeStampUs();
    pollTrace.sleepEndUs = waitTimer.GetEndTimeStampUs();
    CHECK_FAIL_RETURN_STATUS(eventCount >= 0 && eventCount <= maxEvents, K_URMA_ERROR,
                             "Failed to wait for URMA completion notification");
    if (eventCount != 0) {
        auto *eventJfc = eventJfcs.front();
        CHECK_FAIL_RETURN_STATUS(eventJfc != nullptr, K_URMA_ERROR, "URMA returned a null completion queue");
        uint32_t ack = 1;
        ds_urma_ack_jfc(&eventJfc, &ack, 1);
        CHECK_FAIL_RETURN_STATUS(eventJfc == jfc, K_URMA_ERROR, "Unexpected URMA completion queue");
    }
    if (serverStop_.load()) {
        return Status::OK();
    }
    if (eventCount != 0 || jfcNeedsRearm_) {
        jfcNeedsRearm_ = ds_urma_rearm_jfc(jfc, false) != URMA_SUCCESS;
    }
    // Arm before draining so a completion racing the last empty poll triggers the next wakeup.
    auto rc = DrainJfcCompletions(jfc, pollTrace);
    CHECK_FAIL_RETURN_STATUS(!jfcNeedsRearm_, K_URMA_ERROR, "Failed to rearm URMA completion queue");
    return rc;
}

Status UrmaManager::PollJfcWait(CompletionPoller &poll, urma_jfc_t *urmaJfc, const uint64_t maxTryCount,
                                UrmaWriteTrace &pollTrace)
{
    if (urmaResource_->IsEventModeEnabled()) {
        return PollJfcEvent(urmaJfc, pollTrace);
    }
    const auto batch = poll.config.batch ? poll.config.batch : URMA_COMPLETION_POLL_BATCH_SIZE;
    std::array<urma_cr_t, urma_read::PollOptions::MAX_BATCH> completeRecords;
    int cnt;

    const uint32_t logThresholdUs = GetUrmaLogThresholdUs();
    // trys maxTryCount times to get an event
    for (uint64_t i = 0; i < maxTryCount; ++i) {
        const auto pollStartUs = static_cast<uint64_t>(GetSteadyClockTimeStampUs());
        const auto pollGapAfterLastEndUs = poll.lastEndUs == 0 ? 0 : pollStartUs - poll.lastEndUs;
        const auto pollStartIntervalUs = poll.lastStartUs == 0 ? 0 : pollStartUs - poll.lastStartUs;
        const auto gapLimitUs = static_cast<uint64_t>(logThresholdUs) + poll.expectedIdleUs;
        poll.expectedIdleUs = 0;
        if (pollGapAfterLastEndUs > gapLimitUs || pollStartIntervalUs > gapLimitUs) {
            LOG(INFO) << "[URMA_ELAPSED_THREAD_SHED]: urma_poll_jfc loop gap, lastPollEndToThisPollStart "
                      << pollGapAfterLastEndUs << "us, lastPollStartToThisPollStart " << pollStartIntervalUs
                      << "us, cpuid: " << sched_getcpu() << ", suggest: " << URMA_ELAPSED_THREAD_SCHED_SUGGEST;
        }
        Timer timer;
        cnt = PollCompletions(poll, urmaJfc, batch, completeRecords.data());
        timer.Stop();
        auto pollElapsedUs = timer.ElapsedMicroSecond();
        poll.lastStartUs = pollStartUs;
        poll.lastEndUs = static_cast<uint64_t>(GetSteadyClockTimeStampUs());
        LOG_IF(INFO, pollElapsedUs > logThresholdUs)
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
            Timer sleepTimer;
            const struct timespec ts{ 0, 1000 };
            const bool idle = InflightEvents() == 0;
            if (idle) {
                poll.Rest(ts, true);
            } else {
                METRIC_TIMER(metrics::KvMetricId::URMA_NANOSLEEP_LATENCY);
                poll.Rest(ts);
            }
            const uint32_t idleUs = idle ? poll.config.idleUs : 0;
            sleepTimer.Stop();
            auto sleepElapsedUs = sleepTimer.ElapsedMicroSecond();
            // Preserve this across PollJfcWait invocations so a completion
            // observed by a later invocation still reports the latest sleep.
            pollTrace.sleepStartUs = sleepTimer.GetStartTimeStampUs();
            pollTrace.sleepEndUs = sleepTimer.GetEndTimeStampUs();
            poll.expectedIdleUs = std::min<uint64_t>(idleUs, pollTrace.sleepEndUs - pollTrace.sleepStartUs);
            LOG_IF(INFO, sleepElapsedUs > static_cast<uint64_t>(logThresholdUs) + idleUs)
                << "[URMA_ELAPSED_THREAD_SHED]: urma_poll_jfc thread wake up after wait("
                << (idleUs ? idleUs : 1) << "us) cost "
                << sleepElapsedUs << "us, cpuid: " << sched_getcpu()
                << ", suggest: " << URMA_ELAPSED_THREAD_SCHED_SUGGEST;
        } else if (cnt < 0) {
            RETURN_STATUS_LOG_ERROR(K_URMA_ERROR,
                                    FormatString("[URMA_POLL_JFC]: call urma_poll_jfc failed, ret:%d, suggest: %s", cnt,
                                                 URMA_ERROR_SUGGEST));
        } else if (cnt > 0) {
            pollTrace.pollBeginUs = timer.GetStartTimeStampUs();
            pollTrace.pollEndUs = timer.GetEndTimeStampUs();
            return CheckCompletionRecordStatus(completeRecords.data(), cnt, poll.finished,
                                               poll.failed, &poll);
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
    std::shared_lock<std::shared_timed_mutex> lock(remoteMapMutex_);
    return ImportRemoteJettyLocked(jfrInfo, localJettyId);
}

Status UrmaManager::ImportRemoteJettyLocked(const UrmaJfrInfo &jfrInfo, uint32_t &localJettyId)
{
    LOG(INFO) << "Begin to import remote jfr.";
    PerfPoint point(PerfKey::URMA_SETUP_CONNECTION);
    const std::string remoteConnectionId =
        jfrInfo.clientId.empty() ? jfrInfo.localAddress.ToString() : jfrInfo.clientId;
    // Insert or update the connection (in case the sending worker restarts)
    std::shared_ptr<UrmaConnection> previous;
    TbbUrmaConnectionMap::accessor accessor;
    auto res = urmaConnectionMap_.insert(accessor, remoteConnectionId);
    if (!res && accessor->second != nullptr) {
        if (accessor->second->GetUrmaJfrInfo().ToString() == jfrInfo.ToString()
            && !accessor->second->IsCircuitBroken()) {
            // Identical connection already exists, return existing local Jetty ID
            RETURN_IF_NOT_OK(GetOrCreateLocalJetty(remoteConnectionId, localJettyId, JettyType::RECV));
            return Status::OK();
        }
        previous = accessor->second;
        if (previous->GetUrmaJfrInfo().uniqueInstanceId == jfrInfo.uniqueInstanceId) {
            CHECK_FAIL_RETURN_STATUS(previous->CanReconnect(), K_URMA_TRY_AGAIN,
                                     "Peer circuit-broken; reconnect cooldown has not elapsed");
        }
    }
    bool success = false;
    Raii raii([&success, &accessor, &previous, res, this]() {
        if (!success && previous != nullptr) {
            previous->RequireReconnect();
        }
        if (!success && res) {
            LOG(INFO) << "Fail to import remote jfr.";
            urmaConnectionMap_.erase(accessor);
        }
    });

    // Import the remote JFR as a target Jetty (no local Jetty needed at import time).
    std::unique_ptr<UrmaTargetJetty> targetJetty;
    RETURN_IF_NOT_OK(ImportTargetJetty(jfrInfo, targetJetty, nullptr));

    // Get or create a local JETTY for this connection (reused across reconnections)
    RETURN_IF_NOT_OK(GetOrCreateLocalJetty(remoteConnectionId, localJettyId, JettyType::RECV));

    auto connection = std::make_shared<UrmaConnection>(std::move(targetJetty), jfrInfo);
    if (previous != nullptr) {
        RETURN_IF_NOT_OK(connection->PrepareReplacement(*previous));
    }
    accessor->second = std::move(connection);
    success = true;
    return Status::OK();
}

Status UrmaManager::ImportRemoteInfo(const UrmaHandshakeReqPb &req)
{
    std::shared_lock<std::shared_timed_mutex> lock(remoteMapMutex_);
    return ImportRemoteInfoLocked(req);
}

Status UrmaManager::ImportRemoteInfoLocked(const UrmaHandshakeReqPb &req)
{
    PerfPoint point(PerfKey::URMA_SETUP_CONNECTION);
    const HostPort requestAddress(req.address().host(), req.address().port());
    const std::string remoteConnectionId = req.client_id().empty() ? requestAddress.ToString() : req.client_id();
    TbbUrmaConnectionMap::accessor accessor;
    // The comm layer has already exchanged the jfr, and we should be able to locate the entry.
    auto res = urmaConnectionMap_.find(accessor, remoteConnectionId);
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(res, K_RUNTIME_ERROR,
                                         FormatString("Failed to find jfr from %s", remoteConnectionId));

    CHECK_FAIL_RETURN_STATUS(accessor->second != nullptr, K_RUNTIME_ERROR, "Urma connection is null");
    CHECK_FAIL_RETURN_STATUS(accessor->second->GetUrmaJfrInfo().uniqueInstanceId == req.urma_instance_id(),
                             K_URMA_NEED_CONNECT, "Peer changed before importing URMA segments");
    point.RecordAndReset(PerfKey::URMA_IMPORT_REMOTE_SEGMENT);
    for (int i = 0; i < req.seg_infos_size(); i++) {
        auto &segInfo = req.seg_infos(i);
        auto rc = accessor->second->ImportRemoteSeg(segInfo, urmaResource_->GetContext(), urmaResource_->GetUrmaToken(),
                                                    importSegmentFlag_);
        if (rc.IsError()) {
            // Retain the peer budget while requesting a new transport after import failure.
            accessor->second->RequireReconnect();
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
    Timer timer;
    METRIC_TIMER(metrics::KvMetricId::URMA_IMPORT_JFR);
    if (!remoteInfo.rjettyBuf.empty()) {
        if (remoteInfo.rjettyBuf.size() < sizeof(urma_rjetty_t)) {
            RETURN_STATUS(K_RUNTIME_ERROR,
                          FormatString("Invalid delegated rjetty length=%zu", remoteInfo.rjettyBuf.size()));
        }
        // Make a local mutable copy of the delegated blob. The UMDK import API takes a
        // non-const urma_rjetty_t*, and we must not modify the caller's const object.
        std::string localRjettyBuf = remoteInfo.rjettyBuf;
        auto *rjetty = reinterpret_cast<urma_rjetty_t *>(localRjettyBuf.data());
        rjetty->tp_type = URMA_CTP;
        LOG(INFO) << "[URMA_CONNECT] Import target jetty using delegated context, length=" << localRjettyBuf.size();
        RETURN_IF_NOT_OK_PRINT_ERROR_MSG(
            UrmaTargetJetty::Import(urmaResource_->GetContext(), rjetty, urmaResource_->GetUrmaToken(), targetJetty),
            FormatString("Failed to import target jetty, remoteInfo: %s", remoteInfo.ToString()));
    } else {
        bondp_rjetty_t bondpRemoteJetty{};
        urma_rjetty_t remoteJetty{};
        RETURN_IF_NOT_OK(BuildRemoteJetty(remoteInfo, remoteJetty));
        bondpRemoteJetty.base = remoteJetty;
        bondpRemoteJetty.jetty = localJetty;
        bondpRemoteJetty.base.flag.bs.has_drv_ext = urmaResource_->IsBonding() ? 1 : 0;
        LOG(INFO) << "[URMA_CONNECT] Import target jetty using legacy handshake";
        RETURN_IF_NOT_OK_PRINT_ERROR_MSG(
            UrmaTargetJetty::Import(urmaResource_->GetContext(), &(bondpRemoteJetty.base),
                                    urmaResource_->GetUrmaToken(), targetJetty),
            FormatString("Failed to import target jetty, remoteInfo: %s", remoteInfo.ToString()));
    }
    LOG_IF(INFO, timer.ElapsedMilliSecond() > 1)
        << "[URMA_CONNECT] Import target jetty elapsed = " << timer.ElapsedMilliSecond() << "ms"
        << ", cpuid: " << sched_getcpu() << ", remoteInfo: " << remoteInfo.ToString();
    return Status::OK();
}

Status UrmaManager::ImportOutboundSegments(const UrmaHandshakeReqPb &handShake, UrmaConnection &connection)
{
    PerfPoint segPoint(PerfKey::URMA_IMPORT_REMOTE_SEGMENT);
    for (int i = 0; i < handShake.seg_infos_size(); i++) {
        const auto &segInfo = handShake.seg_infos(i);
        RETURN_IF_NOT_OK_APPEND_MSG(
            connection.ImportRemoteSeg(segInfo, urmaResource_->GetContext(), urmaResource_->GetUrmaToken(),
                                       importSegmentFlag_),
            "Failed to import remote segment in FinalizeOutboundConnection");
    }
    segPoint.Record();
    return Status::OK();
}

Status UrmaManager::InitializeOutboundConnection(const UrmaHandshakeReqPb &handShake,
    const UrmaJfrInfo &remoteInfo, std::shared_ptr<UrmaConnection> &connection)
{
    std::unique_ptr<UrmaTargetJetty> targetJetty;
    RETURN_IF_NOT_OK(ImportTargetJetty(remoteInfo, targetJetty, nullptr));
    connection = std::make_shared<UrmaConnection>(std::move(targetJetty), remoteInfo);
    return ImportOutboundSegments(handShake, *connection);
}

Status UrmaManager::TryReuseOutboundConnection(const UrmaHandshakeReqPb &handShake,
                                                const std::shared_ptr<UrmaConnection> &connection,
                                                const UrmaJfrInfo &remoteInfo, ConnectionOwnership ownership,
                                                std::shared_ptr<UrmaConnection> *clientOwner, bool &reused)
{
    reused = false;
    if (connection == nullptr || connection->GetUrmaJfrInfo().ToString() != remoteInfo.ToString()
        || connection->IsCircuitBroken()) {
        return Status::OK();
    }

    // A matching JFR does not imply that the worker's registered segment set is unchanged.
    auto importStatus = ImportOutboundSegments(handShake, *connection);
    if (importStatus.IsError()) {
        connection->RequireReconnect();
        return importStatus;
    }

    RetainFinalizedConnection(connection, ownership, clientOwner);
    reused = true;
    return Status::OK();
}

Status UrmaManager::FindReusableOutboundConnection(const UrmaHandshakeReqPb &handShake, const std::string &id,
                                                   const UrmaJfrInfo &remoteInfo, ConnectionOwnership ownership,
                                                   std::shared_ptr<UrmaConnection> *clientOwner, bool &reused)
{
    // Healthy reuse needs only shared map access, but still observes the peer circuit breaker.
    TbbUrmaConnectionMap::const_accessor existing;
    reused = false;
    if (!urmaConnectionMap_.find(existing, id)) {
        return Status::OK();
    }
    return TryReuseOutboundConnection(handShake, existing->second, remoteInfo, ownership, clientOwner, reused);
}

void UrmaManager::RetainClientConnection(const std::shared_ptr<UrmaConnection> &connection,
                                         std::shared_ptr<UrmaConnection> &clientOwner)
{
    connection->clientOwners_.fetch_add(1, std::memory_order_relaxed);
    clientOwner = connection;
}

void UrmaManager::MarkWorkerConnectionOwned(const std::shared_ptr<UrmaConnection> &connection)
{
    connection->workerOwned_.store(true, std::memory_order_relaxed);
}

void UrmaManager::RetainFinalizedConnection(const std::shared_ptr<UrmaConnection> &connection,
                                            ConnectionOwnership ownership, std::shared_ptr<UrmaConnection> *clientOwner)
{
    if (ownership == ConnectionOwnership::CLIENT_REF) {
        RetainClientConnection(connection, *clientOwner);
    } else {
        MarkWorkerConnectionOwned(connection);
    }
}

Status UrmaManager::ValidateConnectionOwnership(ConnectionOwnership ownership,
                                                const std::shared_ptr<UrmaConnection> *clientOwner)
{
    CHECK_FAIL_RETURN_STATUS(ownership != ConnectionOwnership::CLIENT_REF || clientOwner != nullptr, K_INVALID,
                             "Client connection ownership requires an output owner");
    CHECK_FAIL_RETURN_STATUS(ownership != ConnectionOwnership::WORKER_OWNED || clientOwner == nullptr, K_INVALID,
                             "Worker connection ownership does not accept a client owner");
    return Status::OK();
}

Status UrmaManager::FinalizeOutboundConnection(const UrmaHandshakeRspPb &rsp, ConnectionOwnership ownership,
                                               std::shared_ptr<UrmaConnection> *clientOwner)
{
    METRIC_TIMER(metrics::KvMetricId::URMA_CONNECTION_SETUP_LATENCY);
    PerfPoint point(PerfKey::URMA_FINALIZE_OUTBOUND_CONNECTION);
    RETURN_IF_NOT_OK(ValidateConnectionOwnership(ownership, clientOwner));
    CHECK_FAIL_RETURN_STATUS(rsp.has_hand_shake(), K_INVALID, "UrmaHandshakeRspPb has no hand_shake");

    const auto &handShake = rsp.hand_shake();
    UrmaJfrInfo remoteInfo;
    RETURN_IF_NOT_OK(remoteInfo.FromProto(handShake));
    LOG(INFO) << "Start import remote jetty, remote urma info: " << remoteInfo.ToString()
              << ", local address:" << localUrmaInfo_.localAddress;

    const HostPort requestAddress(handShake.address().host(), handShake.address().port());
    const std::string remoteConnectionId = requestAddress.ToString();

    std::shared_lock<std::shared_timed_mutex> l(remoteMapMutex_);
    bool reused = false;
    RETURN_IF_NOT_OK(FindReusableOutboundConnection(handShake, remoteConnectionId, remoteInfo, ownership,
                                                    clientOwner, reused));
    RETURN_OK_IF_TRUE(reused);
    std::shared_ptr<UrmaConnection> previous;
    TbbUrmaConnectionMap::accessor accessor;
    auto res = urmaConnectionMap_.insert(accessor, remoteConnectionId);
    if (!res && accessor->second != nullptr) {
        RETURN_IF_NOT_OK(TryReuseOutboundConnection(handShake, accessor->second, remoteInfo, ownership,
                                                    clientOwner, reused));
        RETURN_OK_IF_TRUE(reused);
        previous = accessor->second;
        if (previous->GetUrmaJfrInfo().uniqueInstanceId == remoteInfo.uniqueInstanceId) {
            CHECK_FAIL_RETURN_STATUS(previous->CanReconnect(), K_URMA_TRY_AGAIN,
                                     "Peer circuit-broken; reconnect cooldown has not elapsed");
        }
    }
    bool success = false;
    Raii raii([&success, &accessor, &previous, res, this]() {
        if (!success && previous != nullptr) {
            previous->RequireReconnect();
        }
        if (!success && res) {
            LOG(INFO) << "Erase outbound connection.";
            urmaConnectionMap_.erase(accessor);
        }
    });

    std::shared_ptr<UrmaConnection> connection;
    RETURN_IF_NOT_OK(InitializeOutboundConnection(handShake, remoteInfo, connection));
    if (previous != nullptr) {
        RETURN_IF_NOT_OK(connection->PrepareReplacement(*previous));
    }
    accessor->second = connection;
    RetainFinalizedConnection(connection, ownership, clientOwner);
    success = true;
    point.Record();
    return Status::OK();
}

uint64_t UrmaManager::GenerateReqId()
{
    return requestId_.fetch_add(1) & URMA_EFFECTIVE_REQUEST_ID_MASK;
}

struct UrmaRwRequest {
    urma_sge_t localSge{};
    urma_sge_t remoteSge{};
    urma_opcode_t opcode = URMA_OPC_WRITE;
    urma_target_jetty_t *targetJetty = nullptr;
    urma_jfs_wr_flag_t flag{};
    uint64_t requestId = 0;
    bool useNumaAffinity = false;
    uint32_t srcChipId = INVALID_CHIP_ID;
    uint32_t dstChipId = INVALID_CHIP_ID;
};

static UrmaPostResult PostJettyRw(UrmaResource &resource, const std::shared_ptr<UrmaJetty> &jetty,
                                  UrmaRwRequest &request, const std::shared_ptr<void> &localBufferOwner,
                                  WrToken reservation)
{
    urma_sg_t src{};
    urma_sg_t dst{};
    if (request.opcode == URMA_OPC_READ) {
        src = { .sge = &request.remoteSge, .num_sge = 1 };
        dst = { .sge = &request.localSge, .num_sge = 1 };
    } else {
        src = { .sge = &request.localSge, .num_sge = 1 };
        dst = { .sge = &request.remoteSge, .num_sge = 1 };
    }

    bondp_jfs_wr_t bondpWr{};
    urma_jfs_wr_t *base = &bondpWr.base;
    base->opcode = request.opcode;
    base->flag = request.flag;
    base->flag.bs.has_drv_ext = request.useNumaAffinity ? 1 : 0;
    base->tjetty = request.targetJetty;
    base->user_ctx = request.requestId;
    base->rw = { .src = src, .dst = dst, .target_hint = 0, .notify_data = 0 };
    base->next = nullptr;
    bondpWr.src_chip_id = request.srcChipId;
    bondpWr.dst_chip_id = request.dstChipId;

    return resource.PostReservedWr(jetty, base, 1, std::move(reservation), localBufferOwner);
}

Status UrmaManager::UrmaWriteImpl(const UrmaWriteArgs &args, std::vector<uint64_t> &eventKeys,
                                  const std::shared_ptr<UrmaSendLaneLease> &externalLaneLease,
                                  UrmaWriteFailure *failure)
{
    if (args.size == 0) {
        return Status::OK();
    }
    urma_jfs_wr_flag_t flag{};
    flag.bs.complete_enable = 1;
    uint8_t transmittedSrcChipId = args.srcChipId;
    // Type 0 keeps the transmitted chip, type 1 selects on the first post and reuses it for the logical write,
    // and type 2 selects independently for every post. Keep this decision inside GetAffinitySrcChipIdForPost so
    // tests can guard the loop granularity rather than only the underlying candidate policy.
    uint8_t srcChipId = transmittedSrcChipId;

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
    const uint64_t targetChunkCount = args.size > URMA_WRITE_BALANCE_THRESHOLD_BYTES ? 2 : 1;
    const uint64_t deviceChunkCount = args.size / maxWriteSize + (args.size % maxWriteSize == 0 ? 0 : 1);
    const uint64_t writeChunkCount = std::max(targetChunkCount, deviceChunkCount);
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(writeChunkCount > 0, K_RUNTIME_ERROR, "URMA write chunk count is zero");
    const uint64_t balancedWriteChunkSize =
        args.size / writeChunkCount + (args.size % writeChunkCount == 0 ? 0 : 1);
    uint64_t writeChunkIndex = 0;
    Timer timer;
    std::shared_ptr<UrmaJetty> jetty;
    urma_target_jetty_t *targetJetty = nullptr;
    const bool ownsLaneLease = externalLaneLease == nullptr;
    auto laneLease = externalLaneLease;
    if (ownsLaneLease) {
        RETURN_IF_NOT_OK(AcquireSendLaneFromConnection(args.connection, jetty, targetJetty));
        const auto registerLaneStartUs = static_cast<uint64_t>(GetSteadyClockTimeStampUs());
        laneLease =
            std::make_shared<UrmaSendLaneLease>(jetty, requestId_.load(std::memory_order_relaxed), args.connection);
        auto registerRc = urmaResource_->RegisterActiveSendLane(laneLease);
        const auto registerLaneUs = static_cast<uint64_t>(GetSteadyClockTimeStampUs()) - registerLaneStartUs;
        const auto config = GetServerLatencyTraceConfig();
        SLOW_LOG_IF_OR_VLOG(
            INFO, config.processSlowerThanUs > 0 && registerLaneUs >= config.processSlowerThanUs, 1,
            "[URMA_SEND_LANE_PHASE] phase=createAndRegisterLane, costUs="
                << registerLaneUs << ", dataSize=" << args.size << ", target=" << args.remoteAddress
                << ", status=" << registerRc.ToString());
        if (registerRc.IsError()) {
            LOG_IF_ERROR(urmaResource_->RetireJetty(jetty),
                         "Failed to retire URMA send Jetty after lane registration failure");
            args.connection->OnTransferFinished(false);
            args.connection->ReleaseInflightSlot();
            return registerRc;
        }
    } else {
        laneLease = externalLaneLease;
        jetty = laneLease->GetJetty();
        CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(jetty != nullptr, K_RUNTIME_ERROR,
                                             "Batch Get URMA send lane Jetty is null");
        targetJetty = args.connection == nullptr ? nullptr : args.connection->GetTargetJetty();
    }
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(targetJetty != nullptr, K_RUNTIME_ERROR,
                                         "Batch Get write got empty remote target Jetty");
    bool laneLeaseSealed = false;
    auto sealLaneLease = [this, &laneLease, &laneLeaseSealed]() {
        if (laneLeaseSealed) {
            return Status::OK();
        }
        laneLeaseSealed = true;
        // A Batch Get RPC owns an external lease and seals it at RPC scope.
        // Object-level writes must not settle that lease independently.
        return SealSendLaneLease(laneLease);
    };
    Raii sealOnExit([&sealLaneLease, ownsLaneLease]() {
        if (ownsLaneLease) {
            LOG_IF_ERROR(sealLaneLease(), "Failed to seal URMA write lane lease");
        }
    });
    auto cleanupSubmittedEvents = [this, &eventKeys, &sealLaneLease, ownsLaneLease, failure]() {
        if (ownsLaneLease) {
            LOG_IF_ERROR(sealLaneLease(), "Failed to seal URMA write lane lease during cleanup");
        }
        if (eventKeys.empty()) {
            return;
        }
        auto remainingTime = []() { return GetRequestContext()->reqTimeoutDuration.CalcRemainingTime(); };
        auto errorHandler = [](Status &status) { return status; };
        LOG_IF_ERROR(WaitFastTransportEventWithFailure(eventKeys, remainingTime, errorHandler, failure),
                     "Failed to cleanup submitted URMA write events");
        eventKeys.clear();
    };
    WrToken reservation;
    const auto firstRequestId = GenerateReqId();
    const auto reserveRc = urmaResource_->ReserveWrTokens(firstRequestId, writeChunkCount, reservation);
    if (reserveRc.IsError()) {
        if (ownsLaneLease) {
            laneLease->MarkLocalRejection();
        }
        return reserveRc;
    }
    while (remainSize > 0) {
        const auto numaConfig = ResolveNumaPostConfig(transmittedSrcChipId, args.dstChipId, writeChunkIndex == 0,
                                                      srcChipId, writeChunkCount);
        srcChipId = numaConfig.srcChipId;
        const bool useNumaAffinity = numaConfig.enabled;
        auto *srcChipInflightCounter = numaConfig.inflightCounter;
        const uint64_t writeSize = std::min(remainSize, balancedWriteChunkSize);
        ++writeChunkIndex;
        const uint64_t key = writeChunkIndex == 1 ? firstRequestId : GenerateReqId();
        const uint64_t remoteAddress = args.remoteDataAddress + writtenSize;
        const uint64_t localAddress = args.localDataAddress + writtenSize;
        if (policy.audit && args.localSeg && args.remoteSeg) {
            const auto &src = args.localSeg->seg;
            const auto &dst = args.remoteSeg->seg;
            LOG(INFO) << "[URMA_WRITE_AUDIT] key=" << key << " jetty=" << jetty->GetJettyId()
                      << " total=" << args.size << " offset=" << writtenSize << " bytes=" << writeSize
                      << " src_len=" << src.len << " dst_len=" << dst.len
                      << " src_ok=" << urma_write::RegisteredRange(src.ubva.va, src.len, localAddress, writeSize)
                      << " dst_ok=" << urma_write::RegisteredRange(dst.ubva.va, dst.len, remoteAddress, writeSize)
                      << " src_chip=" << static_cast<unsigned>(args.srcChipId)
                      << " dst_chip=" << static_cast<unsigned>(args.dstChipId) << " numa=" << useNumaAffinity;
        }
        PerfPoint pointWrite(PerfKey::URMA_WRITE_SINGLE);
        auto injectRc = []() -> Status {
            INJECT_POINT("UrmaManager.UrmaWriteError",
                         []() { return Status(K_RUNTIME_ERROR, "Injcect urma write error"); });
            return Status::OK();
        }();
        if (injectRc.IsError()) {
            if (ownsLaneLease) {
                LOG_IF_ERROR(urmaResource_->RequestRetireActiveSendLane(laneLease),
                             "Failed to request URMA write lane retirement after injected write failure");
            }
            cleanupSubmittedEvents();
            return injectRc;
        }
        std::shared_ptr<UrmaEvent> event;
        auto createRc = CreateEvent(key, args.connection, laneLease, args.remoteAddress, writeSize,
                                    UrmaEvent::OperationType::WRITE, srcChipInflightCounter, args.waiter, &event,
                                    args.lateCompletionContext);
        if (createRc.IsError()) {
            if (ownsLaneLease) {
                LOG_IF_ERROR(urmaResource_->RequestRetireActiveSendLane(laneLease),
                             "Failed to request URMA write lane retirement after event creation failure");
            }
            cleanupSubmittedEvents();
            return createRc;
        }
        event->SetWriteChunkInfo(writeChunkIndex, writeChunkCount);
        event->SetSendChipId(srcChipId);
        event->SetDstChipId(args.dstChipId);
        laneLease->AddWr();
        Timer t;
        event->SetWritePostTimeUs(t.GetStartTimeStampUs());
        METRIC_TIMER(metrics::KvMetricId::URMA_WRITE_LATENCY);
        auto jettyId = jetty->GetJettyId();
        RecordNumaWriteChipCounts(srcChipId, args.dstChipId);
        if (useNumaAffinity && FLAGS_ub_numa_rr_type != static_cast<uint32_t>(UbNumaRrType::DISABLED)) {
            RecordNumaWriteSourceSwitchCount(transmittedSrcChipId, srcChipId);
        }
        LOG_EVERY_T(INFO, LOG_TIME_LIMIT_LEVEL1)
            << "URMA write useNumaAffinity:" << useNumaAffinity << ", src:" << static_cast<uint32_t>(srcChipId)
            << ", dst:" << static_cast<uint32_t>(args.dstChipId) << ", jetty id:" << jettyId
            << ", urma_inflight_wr_count:" << InflightEvents()
            << ", numa_write_counts:" << GetNumaWriteChipCountsString();
        if (useNumaAffinity) {
            auto numaInjectRc = []() -> Status {
                INJECT_POINT("UrmaManager.UrmaWriteNumaAffinity");
                return Status::OK();
            }();
            if (numaInjectRc.IsError()) {
                LOG_IF_ERROR(urmaResource_->CancelActiveSendLane(laneLease),
                             "Failed to cancel URMA WR after NUMA-affinity post setup failure");
                if (ownsLaneLease) {
                    LOG_IF_ERROR(urmaResource_->RequestRetireActiveSendLane(laneLease),
                                 "Failed to request URMA lane retirement after NUMA-affinity post setup failure");
                }
                // Event lifetime is independent from the owned/shared lane policy. This key has not been appended to
                // eventKeys, so cleanupSubmittedEvents() cannot remove it.
                DeleteEvent(key);
                cleanupSubmittedEvents();
                return numaInjectRc;
            }
        }
        UrmaRwRequest request;
        request.localSge.addr = localAddress;
        request.localSge.len = static_cast<uint32_t>(writeSize);
        request.localSge.tseg = args.localSeg;
        request.remoteSge.addr = remoteAddress;
        request.remoteSge.len = static_cast<uint32_t>(writeSize);
        request.remoteSge.tseg = args.remoteSeg;
        request.opcode = URMA_OPC_WRITE;
        request.targetJetty = targetJetty;
        request.flag = flag;
        request.requestId = key;
        request.useNumaAffinity = useNumaAffinity;
        request.srcChipId = srcChipId;
        request.dstChipId = args.dstChipId;
        const auto post = PostJettyRw(*urmaResource_, jetty, request, args.localBufferOwner, reservation.TakeOne());
        if (pollControl_.config.idleUs) {
            Poller(jetty->CompletionShard()).doorbell.Kick();
        }
        if (post.status.IsError()) {
            if (failure != nullptr && !failure->providerStatus.has_value() && post.providerStatus != URMA_SUCCESS) {
                failure->providerStatus = static_cast<int>(post.providerStatus);
            }
            if (post.submittedCount == 0) {
                LOG_IF_ERROR(urmaResource_->CancelActiveSendLane(laneLease),
                             "Failed to cancel unaccepted URMA write WR");
                DeleteEvent(key);
            } else {
                eventKeys.emplace_back(key);
            }
            cleanupSubmittedEvents();
            if (post.providerStatus == URMA_SUCCESS) {
                return post.status;
            }
            INJECT_POINT_NO_RETURN("UrmaManager.ProviderPostFailure");
            const auto srcAddress = localUrmaInfo_.localAddress.ToString();
            const auto remoteInstanceId =
                args.connection == nullptr ? "" : args.connection->GetUrmaJfrInfo().uniqueInstanceId.c_str();
            const auto message = FormatString(
                "[URMA_WRITE]: [urma_request_id:%zu] call urma_post_jetty_send_wr failed, "
                "ret: %d, srcAddress=%s, targetAddress=%s, remoteInstanceId=%s, "
                "dataSize=%zu, srcChipId=%u, dstChipId=%u, useNumaAffinity=%s, "
                "suggest: %s",
                key, post.providerStatus, srcAddress.c_str(), args.remoteAddress.c_str(), remoteInstanceId,
                static_cast<size_t>(writeSize), static_cast<uint32_t>(srcChipId), static_cast<uint32_t>(args.dstChipId),
                useNumaAffinity ? "true" : "false", post.status.ToString().c_str());
            LOG_EVERY_N(ERROR, FAILURE_LOG_RATE) << message;
            return Status(post.status.GetCode(), message);
        }
        event->SetPostSrcChipInflight(GetSrcChipInflightWrCountsString());
        t.Stop();
        auto elapsedUs = t.ElapsedMicroSecond();
        auto vlogLevel = elapsedUs > URMA_WRITE_VLOG0_LIMIT_US ? 0 : 1;
        VLOG(vlogLevel) << "[UrmaWrite] [urma_request_id:" << key << "] URMA finish write, cpuid:" << sched_getcpu()
                        << ", elapsed:" << elapsedUs << " us, jetty id:" << jettyId;
        pointWrite.Record();
        remainSize -= writeSize;
        writtenSize += writeSize;
        eventKeys.emplace_back(key);
        INJECT_POINT("UrmaManager.UrmaWriteAfterPost");
    }
    GetWorkerTimeCost().Append("Urma total write.", timer.ElapsedMilliSecond());
    return Status::OK();
}

Status UrmaManager::AcquireSendLane(const UrmaRemoteAddrPb &urmaInfo, std::shared_ptr<UrmaSendLaneLease> &laneLease)
{
    laneLease.reset();
    const HostPort requestAddress(urmaInfo.request_address().host(), urmaInfo.request_address().port());
    std::string remoteConnectionId = urmaInfo.client_id().empty() ? requestAddress.ToString() : urmaInfo.client_id();
    std::shared_lock<std::shared_timed_mutex> l(remoteMapMutex_);
    TbbUrmaConnectionMap::const_accessor constAccessor;
    // The comm layer has already exchanged the jfr, and we should be able to locate the entry.
    auto res = urmaConnectionMap_.find(constAccessor, remoteConnectionId);
    if (!res && !urmaInfo.client_id().empty()) {
        remoteConnectionId = requestAddress.ToString();
        res = urmaConnectionMap_.find(constAccessor, remoteConnectionId);
    }
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(res, K_RUNTIME_ERROR,
                                         FormatString("Failed to find jfr from %s", remoteConnectionId));
    auto connection = constAccessor->second;
    constAccessor.release();
    l.unlock();
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(connection != nullptr, K_RUNTIME_ERROR, "Urma connection is null");
    std::shared_ptr<UrmaJetty> jetty;
    urma_target_jetty_t *targetJetty = nullptr;
    RETURN_IF_NOT_OK(AcquireSendLaneFromConnection(connection, jetty, targetJetty));
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(targetJetty != nullptr, K_RUNTIME_ERROR,
                                         "Batch Get got empty remote target Jetty");
    laneLease = std::make_shared<UrmaSendLaneLease>(jetty, requestId_.load(std::memory_order_relaxed), connection);
    auto registerRc = urmaResource_->RegisterActiveSendLane(laneLease);
    if (registerRc.IsError()) {
        LOG_IF_ERROR(urmaResource_->RetireJetty(jetty),
                     "Failed to retire URMA send Jetty after lane registration failure");
        connection->OnTransferFinished(false);
        connection->ReleaseInflightSlot();
        laneLease.reset();
        return registerRc;
    }
    return Status::OK();
}

Status UrmaManager::UrmaWritePayload(const UrmaRemoteAddrPb &urmaInfo, const uint64_t &localSegAddress,
                                     const uint64_t &localSegSize, const uint64_t &localObjectAddress,
                                     const uint64_t &readOffset, const uint64_t &readSize, const uint64_t &metaDataSize,
                                     uint8_t srcChipId, uint8_t dstChipId, bool blocking,
                                     std::vector<uint64_t> &eventKeys, std::shared_ptr<EventWaiter> waiter,
                                     UrmaWriteFailure *failure,
                                     std::optional<UrmaLateCompletionContext> lateCompletionContext,
                                     std::shared_ptr<void> localBufferOwner)
{
    return UrmaWritePayloadImpl(urmaInfo, localSegAddress, localSegSize, localObjectAddress, readOffset, readSize,
                                metaDataSize, srcChipId, dstChipId, blocking, eventKeys, nullptr, waiter, failure,
                                std::move(lateCompletionContext), std::move(localBufferOwner));
}

Status UrmaManager::UrmaWritePayloadWithLane(
    const UrmaRemoteAddrPb &urmaInfo, const uint64_t &localSegAddress, const uint64_t &localSegSize,
    const uint64_t &localObjectAddress, const uint64_t &readOffset, const uint64_t &readSize,
    const uint64_t &metaDataSize, uint8_t srcChipId, uint8_t dstChipId, bool blocking, std::vector<uint64_t> &eventKeys,
    const std::shared_ptr<UrmaSendLaneLease> &laneLease, std::shared_ptr<EventWaiter> waiter, UrmaWriteFailure *failure,
    std::optional<UrmaLateCompletionContext> lateCompletionContext, std::shared_ptr<void> localBufferOwner)
{
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(
        laneLease != nullptr, K_RUNTIME_ERROR,
        FormatString("Batch Get URMA send lane lease is null, remoteAddress=%s, clientId=%s",
                     urmaInfo.request_address().host().empty()
                         ? "unknown"
                         : HostPort(urmaInfo.request_address().host(), urmaInfo.request_address().port()).ToString(),
                     urmaInfo.client_id()));
    return UrmaWritePayloadImpl(urmaInfo, localSegAddress, localSegSize, localObjectAddress, readOffset, readSize,
                                metaDataSize, srcChipId, dstChipId, blocking, eventKeys, laneLease, waiter, failure,
                                std::move(lateCompletionContext), std::move(localBufferOwner));
}

Status UrmaManager::UrmaWritePayloadImpl(const UrmaRemoteAddrPb &urmaInfo, const uint64_t &localSegAddress,
                                         const uint64_t &localSegSize, const uint64_t &localObjectAddress,
                                         const uint64_t &readOffset, const uint64_t &readSize,
                                         const uint64_t &metaDataSize, uint8_t srcChipId, uint8_t dstChipId,
                                         bool blocking, std::vector<uint64_t> &eventKeys,
                                         const std::shared_ptr<UrmaSendLaneLease> &externalLaneLease,
                                         std::shared_ptr<EventWaiter> waiter, UrmaWriteFailure *failure,
                                         std::optional<UrmaLateCompletionContext> lateCompletionContext,
                                         std::shared_ptr<void> localBufferOwner)
{
    eventKeys.clear();
    CHECK_FAIL_RETURN_STATUS(!urmaInfo.has_pipeline_rh2d_req_id() || urmaResource_->WrTokenCapacity() == 0,
                             K_NOT_SUPPORTED, "Pipeline H2D does not support outstanding WR admission");
    const auto startUs = static_cast<uint64_t>(GetSteadyClockTimeStampUs());
    PerfPoint point(PerfKey::URMA_WRITE_TOTAL);
    const uint64_t segVa = urmaInfo.seg_va();
    const HostPort requestAddress(urmaInfo.request_address().host(), urmaInfo.request_address().port());
    const std::string remoteAddress = requestAddress.ToString();
    std::string remoteConnectionId = urmaInfo.client_id().empty() ? requestAddress.ToString() : urmaInfo.client_id();
    std::shared_ptr<UrmaConnection> connection;
    point.RecordAndReset(PerfKey::URMA_WRITE_FIND_CONNECTION);
    std::shared_lock<std::shared_timed_mutex> l(remoteMapMutex_);
    TbbUrmaConnectionMap::const_accessor constAccessor;
    auto res = urmaConnectionMap_.find(constAccessor, remoteConnectionId);
    if (!res && !urmaInfo.client_id().empty()) {
        remoteConnectionId = requestAddress.ToString();
        res = urmaConnectionMap_.find(constAccessor, remoteConnectionId);
    }
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(
        res, K_RUNTIME_ERROR,
        FormatString("Failed to find jfr, remoteAddress=%s, clientId=%s",
                     requestAddress.Empty() ? "unknown" : remoteAddress, urmaInfo.client_id()));
    connection = constAccessor->second;
    constAccessor.release();
    l.unlock();
    if (externalLaneLease != nullptr && externalLaneLease->GetJetty() != nullptr) {
        connection = externalLaneLease->GetConnection();
    }
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(
        connection != nullptr, K_RUNTIME_ERROR,
        FormatString("Urma connection is null, remoteAddress=%s",
                     requestAddress.Empty() ? "unknown" : remoteAddress));
    const auto findConnectionEndUs = static_cast<uint64_t>(GetSteadyClockTimeStampUs());

    point.RecordAndReset(PerfKey::URMA_WRITE_FIND_REMOTE_SEGMENT);
    UrmaRemoteSegmentMap::const_accessor remoteSegAccessor;
    RETURN_IF_NOT_OK(connection->GetRemoteSeg(segVa, remoteSegAccessor));
    const auto findRemoteSegmentEndUs = static_cast<uint64_t>(GetSteadyClockTimeStampUs());

    point.RecordAndReset(PerfKey::URMA_WRITE_REGISTER_LOCAL_SEGMENT);
    UrmaLocalSegmentMap::const_accessor localSegAccessor;
    auto segmentRc = GetOrRegisterSegment(localSegAddress, localSegSize, localSegAccessor);
    if (segmentRc.IsError()) {
        segmentRc.AppendMsg(FormatString("remoteAddress=%s", requestAddress.Empty() ? "unknown" : remoteAddress));
        LOG(ERROR) << segmentRc.ToString();
        return segmentRc;
    }
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(
        localSegAccessor->second != nullptr, K_RUNTIME_ERROR,
        FormatString("Local segment is null, remoteAddress=%s",
                     requestAddress.Empty() ? "unknown" : remoteAddress));
    const auto registerLocalSegmentEndUs = static_cast<uint64_t>(GetSteadyClockTimeStampUs());

    point.RecordAndReset(PerfKey::URMA_WRITE_LOOP);

    if (OsXprtPipln::IsPiplnH2DRequest(urmaInfo)) {
        std::shared_ptr<UrmaJetty> jetty;
        urma_target_jetty_t *targetJetty = nullptr;
        const bool ownsLaneLease = externalLaneLease == nullptr;
        auto laneLease = externalLaneLease;
        if (ownsLaneLease) {
            RETURN_IF_NOT_OK(AcquireSendLaneFromConnection(connection, jetty, targetJetty));
            laneLease =
                std::make_shared<UrmaSendLaneLease>(jetty, requestId_.load(std::memory_order_relaxed), connection);
            auto registerRc = urmaResource_->RegisterActiveSendLane(laneLease);
            if (registerRc.IsError()) {
                LOG_IF_ERROR(urmaResource_->RetireJetty(jetty),
                             "Failed to retire URMA send Jetty after lane registration failure");
                connection->OnTransferFinished(false);
                connection->ReleaseInflightSlot();
                return registerRc;
            }
        } else {
            jetty = externalLaneLease->GetJetty();
            targetJetty = connection->GetTargetJetty();
        }
        bool laneLeaseSealed = false;
        auto sealLaneLease = [this, &laneLease, &laneLeaseSealed]() {
            if (laneLeaseSealed) {
                return Status::OK();
            }
            laneLeaseSealed = true;
            return SealSendLaneLease(laneLease);
        };
        Raii sealOnExit([&sealLaneLease, ownsLaneLease]() {
            if (ownsLaneLease) {
                LOG_IF_ERROR(sealLaneLease(), "Failed to seal URMA pipeline lane lease");
            }
        });
        CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(jetty != nullptr, K_RUNTIME_ERROR,
                                             "Write got empty URMA send lane Jetty.");
        CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(targetJetty != nullptr, K_RUNTIME_ERROR, "Write got empty remote jetty.");
        laneLease->DisableRequestIdGenerationCheck();
        // The transport pipeline receives a raw handle and may issue several provider posts.
        // Keep one permit over the complete synchronous pipeline call, not merely argument setup.
        auto pipelinePermit = jetty->TryAcquirePostPermit();
        CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(pipelinePermit, K_URMA_TRY_AGAIN, "URMA pipeline Jetty is closing");
        OsXprtPipln::PiplnSndArgs args;
        args.jetty = pipelinePermit.Raw();
        args.tjetty = targetJetty;
        args.localAddr = localObjectAddress + readOffset + metaDataSize;
        args.localSeg = localSegAccessor->second->Raw();
        args.remoteAddr = segVa + urmaInfo.seg_data_offset() + readOffset;
        args.remoteSeg = remoteSegAccessor->second->Raw();
        args.len = readSize;
        args.serverKey = GenerateReqId();
        args.clientKey = urmaInfo.pipeline_rh2d_req_id();

        std::shared_ptr<UrmaEvent> event;
        RETURN_IF_NOT_OK(
            CreateEvent(args.serverKey, connection, laneLease, remoteAddress, readSize,
                        UrmaEvent::OperationType::WRITE, nullptr, nullptr, &event, lateCompletionContext));
        event->SetSendChipId(srcChipId);
        event->SetDstChipId(dstChipId);
        laneLease->AddWr();
        eventKeys.emplace_back(args.serverKey);
        Status rc;
        rc = OsXprtPipln::DoPiplnStep1_StartSender(args);
        if (rc.IsError()) {
            LOG_IF_ERROR(urmaResource_->CancelActiveSendLane(laneLease),
                         "Failed to cancel unaccepted URMA pipeline WR");
            // A failed object WR does not retire an RPC-shared lane.
            DeleteEvent(args.serverKey);
            eventKeys.clear();
        }
        return rc;
    }

    UrmaWriteArgs writeLoopArgs;
    writeLoopArgs.localBufferOwner = std::move(localBufferOwner);
    writeLoopArgs.connection = connection;
    writeLoopArgs.waiter = waiter;
    writeLoopArgs.remoteAddress = remoteAddress;
    writeLoopArgs.remoteSeg = remoteSegAccessor->second->Raw();
    writeLoopArgs.localSeg = localSegAccessor->second->Raw();
    writeLoopArgs.remoteDataAddress = segVa + urmaInfo.seg_data_offset() + readOffset;
    writeLoopArgs.localDataAddress = localObjectAddress + readOffset + metaDataSize;
    writeLoopArgs.size = readSize;
    writeLoopArgs.srcChipId = srcChipId;
    writeLoopArgs.dstChipId = dstChipId;
    writeLoopArgs.lateCompletionContext = std::move(lateCompletionContext);
    auto writeRc = UrmaWriteImpl(writeLoopArgs, eventKeys, externalLaneLease, failure);
    const auto postEndUs = static_cast<uint64_t>(GetSteadyClockTimeStampUs());
    point.Record();
    // If it is blocking wait, we will wait for the write to finish here.
    if (blocking && writeRc.IsOk()) {
        auto remainingTime = []() { return GetRequestContext()->reqTimeoutDuration.CalcRemainingTime(); };
        auto errorHandler = [](Status &status) { return status; };
        writeRc = WaitFastTransportEventWithFailure(eventKeys, remainingTime, errorHandler, failure);
        if (writeRc.IsOk()) {
            eventKeys.clear();
        }
    }
    const auto endUs = static_cast<uint64_t>(GetSteadyClockTimeStampUs());
    const auto findConnectionUs = findConnectionEndUs - startUs;
    const auto findRemoteSegmentUs = findRemoteSegmentEndUs - findConnectionEndUs;
    const auto registerLocalSegmentUs = registerLocalSegmentEndUs - findRemoteSegmentEndUs;
    const auto prepareAndPostUs = postEndUs - registerLocalSegmentEndUs;
    const auto waitUs = endUs - postEndUs;
    const auto totalUs = endUs - startUs;
    const auto config = GetServerLatencyTraceConfig();
    const auto thresholdUs = config.processSlowerThanUs;
    const bool isSlow = thresholdUs > 0 && totalUs >= thresholdUs;
    SLOW_LOG_IF_OR_VLOG(
        INFO, isSlow, 1,
        "[URMA_WRITE_PHASE] totalUs=" << totalUs << ", findConnectionUs=" << findConnectionUs
                                      << ", findRemoteSegmentUs=" << findRemoteSegmentUs
                                      << ", registerLocalSegmentUs=" << registerLocalSegmentUs
                                      << ", prepareAndPostUs=" << prepareAndPostUs << ", waitUs=" << waitUs
                                      << ", dataSize=" << readSize << ", blocking=" << blocking
                                      << ", status=" << writeRc.ToString());
    return writeRc;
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
        found.release();
        lock.unlock();
        RETURN_IF_NOT_OK(BindReadDestination(peer, segment));
        local = segment->second->Raw();
    }
    out.templatePost = peer.wrTemplate && ReadWork::FixedLayout(peer.dstSgeLimit, pieces[0].scaleDelta != 0);
    urma_read::ReadScratch<ReadWork> scratch(out.templatePost);
    auto &work = scratch.Get();
    RETURN_IF_NOT_OK(work.Prepare(pieces, count, *connection, local, peer.dstSgeLimit,
                                  std::min<uint64_t>(MaxNativeReadBytes(), UINT32_MAX), pollControl_.config.orderBits,
                                  out, batch));
    count = work.numWr;
    WrToken reservation;
    const bool useTokens = urmaResource_->WrTokenCapacity() != 0;
    if (useTokens) {
        RETURN_IF_NOT_OK(urmaResource_->ReserveWrTokens(requestId_.load(std::memory_order_relaxed), count, reservation));
    }
    if (peer.groupWait && count > 1) {
        using Group = urma_read::CompletionGroup<Event>;
        out.group = nativeGroupBlock_ ? Group::NewInBlock(count, peer)
                                      : std::make_shared<Group>(count, peer.address, peer.instanceId, peer.lazyWake);
    }
    if (peer.trace) {
        out.trace = std::make_shared<urma_read::ChainTrace>(count, peer.queueStats);
        out.trace->prepareNs = urma_read::TraceNowNs() - prepareStart;
    }
    std::shared_ptr<UrmaJetty> jetty;
    urma_target_jetty_t *target = nullptr;
    const auto acquireStart = out.trace ? urma_read::TraceNowNs() : 0;
    bool blocked = false;
    auto laneRc = AcquireSendLaneFromConnection(connection, jetty, target, out.canDrain ? &blocked : nullptr);
    if (laneRc.IsError()) {
        out.blockedCredits = blocked ? count : 0;
        return laneRc;
    }
    out.jettyId = jetty->GetJettyId();
    if (out.trace) {
        out.trace->shard = jetty->CompletionShard();
    }
    if (out.trace) {
        out.trace->laneAcquire = urma_read::TraceNowNs() - acquireStart;
    }
    const bool compact = nativeRoutes_ && out.group;
    const auto firstId = urma_read::ReserveRouteIds(requestId_, count, URMA_EFFECTIVE_REQUEST_ID_MASK, compact,
                                                     nativeChainRoutes_ != 0);
    auto lease = std::make_shared<UrmaSendLaneLease>(jetty, firstId, connection, count);
    auto rc = urmaResource_->RegisterActiveSendLane(lease);
    if (rc.IsError()) {
        LOG_IF_ERROR(urmaResource_->RetireJetty(jetty), "Failed to retire native READ jetty");
        connection->OnTransferFinished(false);
        connection->ReleaseInflightSlot();
        return rc;
    }
    Raii seal([&] { LOG_IF_ERROR(SealSendLaneLease(lease), "Failed to seal native READ send lane"); });
    auto permit = jetty->TryAcquirePostPermit();
    CHECK_FAIL_RETURN_STATUS(permit, K_URMA_TRY_AGAIN, "Native READ jetty closing");
    auto *raw = permit.Raw();
    CHECK_FAIL_RETURN_STATUS(target && raw,
                             K_URMA_ERROR, "Missing native READ endpoint");
#ifndef USE_URMA_MOCK
    CHECK_FAIL_RETURN_STATUS(peer.dstSgeLimit == 1 || peer.dstSgeLimit <= raw->jetty_cfg.jfs_cfg.max_sge,
                             K_NOT_SUPPORTED, "Native READ scatter exceeds the jetty SGE limit");
#else
    CHECK_FAIL_RETURN_STATUS(peer.dstSgeLimit == 1, K_NOT_SUPPORTED, "Mock READ does not support scatter");
#endif
    size_t created = 0;
    Raii cancel([&] {
        for (size_t i = out.count; i < created; ++i) {
            LOG_IF_ERROR(urmaResource_->CancelActiveSendLane(lease), "Failed to cancel unposted native READ");
            DeleteEvent(out.Key(i));
        }
    });
    const auto buildStart = out.trace ? urma_read::TraceNowNs() : 0;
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
        const auto state = nativeRoutes_->Insert(firstId, count, lease, out.group, out.trace,
                                                 GetSteadyClockTimeStampUs(),
                                                 [&](size_t i) { return work.wrs[i].rw.src.sge->len; });
        CHECK_FAIL_RETURN_STATUS(state != NativeRoutes::Registration::INVALID, K_DUPLICATED, "Invalid READ route");
        if (state == NativeRoutes::Registration::REGISTERED) {
            out.compactEvents = true;
            created = count;
            lease->AddWr(static_cast<uint32_t>(count));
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
            wr.user_ctx = (firstId + i) & URMA_EFFECTIVE_REQUEST_ID_MASK;
            auto &event = (*block)[i].emplace(wr.user_ctx, lease, std::string{}, std::string{}, wr.rw.src.sge->len,
                                              UrmaEvent::OperationType::READ, nullptr);
            event.AttachReadGroup(out.group, i);
            if (out.trace) {
                event.AttachReadTrace(out.trace, i);
            }
        }
        CHECK_FAIL_RETURN_STATUS(jetty->IsValid(), K_URMA_ERROR, "Urma jetty is invalid");
        const auto indexStart = out.trace ? urma_read::TraceNowNs() : 0;
        auto registered = RegisterReadBlock(block, out, created);
        lease->AddWr(static_cast<uint32_t>(created));
        RETURN_IF_NOT_OK(registered);
        if (out.trace) {
            out.trace->eventAllocNs = indexStart - buildStart;
            out.trace->eventIndexNs = urma_read::TraceNowNs() - indexStart;
        }
    } else if (!grouped) {
        for (; created < count; ++created) {
            auto &wr = work.wrs[created];
            wr.tjetty = target;
            wr.user_ctx = (firstId + created) & URMA_EFFECTIVE_REQUEST_ID_MASK;
            RETURN_IF_NOT_OK(CreateEvent(wr.user_ctx, connection, lease, peer.address, wr.rw.src.sge->len,
                                         UrmaEvent::OperationType::READ, nullptr, nullptr, nullptr, std::nullopt,
                                         false, &out, created));
            lease->AddWr();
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
    if (out.trace) {
        out.trace->postBegin = urma_read::TraceNowNs();
    }
    scratch.BeforePost();
    auto *provider = peer.scope && out.trace ? &out.trace->scope.provider : nullptr;
    UrmaPostResult post;
    if (useTokens) {
        post = urmaResource_->PostReservedWr(jetty, work.wrs.data(), static_cast<uint32_t>(count),
                                             std::move(reservation), nullptr, provider);
        if (!post.providerAttempted && post.submittedCount == 0) {
            lease->MarkLocalRejection();
        }
    } else {
        urma_jfs_wr_t *bad = nullptr;
        post.providerAttempted = true;
        if (provider) {
            provider->begin = urma_read::TraceNowNs();
        }
        const auto code = ds_urma_post_jetty_send_wr(raw, work.wrs.data(), &bad);
        if (provider) {
            provider->end = urma_read::TraceNowNs();
        }
        post.submittedCount = urma_read::Accepted(work.wrs.data(), count, bad, code == URMA_SUCCESS);
        if (code != URMA_SUCCESS || bad != nullptr) {
            post.status = Status(K_URMA_ERROR, "Native READ chain post failed");
        }
    }
    posts += post.providerAttempted;
    if (pollControl_.config.spin == 2) {
        Poller(jetty->CompletionShard()).doorbell.Kick();
    }
    if (out.trace) {
        out.trace->postEnd = urma_read::TraceNowNs();
    }
    out.count = post.submittedCount;
    work.Account(out);
    scratch.AfterPost(post.status.IsOk() && post.providerAttempted && out.count == count);
    return post.status;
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
        completed += submitted.count;
        return Status::OK();
    }
    // Partial posts, failed CQEs and timeouts must retain the per-WR cleanup and diagnostics.
    Status result;
    UrmaSequentialWaitContext context;
    for (size_t i = 0; i < submitted.count; ++i) {
        auto rc = WaitToFinish(submitted.Key(i), remainingMs(), nullptr, &context);
        if (rc.IsOk()) {
            ++completed;
        } else if (result.IsOk()) {
            result = rc;
        }
    }
    return result;
}

Status UrmaManager::UrmaRead(const UrmaRemoteAddrPb &urmaInfo, const uint64_t &localSegAddress,
                             const uint64_t &localSegSize, const uint64_t &localObjectAddress, const uint64_t &dataSize,
                             const uint64_t &metaDataSize, std::vector<uint64_t> &keys,
                             std::shared_ptr<void> localBufferOwner)
{
    keys.clear();
    if (dataSize == 0) {
        return Status::OK();
    }
    const uint64_t segVa = urmaInfo.seg_va();
    const HostPort requestAddress(urmaInfo.request_address().host(), urmaInfo.request_address().port());
    const std::string remoteAddress = requestAddress.ToString();
    std::string remoteConnectionId = urmaInfo.client_id().empty() ? requestAddress.ToString() : urmaInfo.client_id();
    std::shared_lock<std::shared_timed_mutex> l(remoteMapMutex_);
    TbbUrmaConnectionMap::const_accessor constAccessor;
    // The comm layer has already exchanged the jfr, and we should be able to locate the entry.
    auto res = urmaConnectionMap_.find(constAccessor, remoteConnectionId);
    if (!res && !urmaInfo.client_id().empty()) {
        remoteConnectionId = requestAddress.ToString();
        res = urmaConnectionMap_.find(constAccessor, remoteConnectionId);
    }
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(res, K_RUNTIME_ERROR,
                                         FormatString("Failed to find jfr from %s", remoteConnectionId));
    auto connection = constAccessor->second;
    constAccessor.release();
    l.unlock();
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(connection != nullptr, K_RUNTIME_ERROR, "Urma connection is null");
    UrmaRemoteSegmentMap::const_accessor remoteSegAccessor;
    RETURN_IF_NOT_OK(connection->GetRemoteSeg(segVa, remoteSegAccessor));

    UrmaLocalSegmentMap::const_accessor localSegAccessor;
    RETURN_IF_NOT_OK(GetOrRegisterSegment(localSegAddress, localSegSize, localSegAccessor));

    urma_jfs_wr_flag_t flag{};
    flag.bs.complete_enable = 1;

    uint64_t readOffset = 0;
    uint64_t remainSize = dataSize;
    std::shared_ptr<UrmaJetty> jetty;
    urma_target_jetty_t *targetJetty = nullptr;
    RETURN_IF_NOT_OK(AcquireSendLaneFromConnection(connection, jetty, targetJetty));
    auto laneLease = std::make_shared<UrmaSendLaneLease>(jetty, requestId_.load(std::memory_order_relaxed), connection);
    auto registerRc = urmaResource_->RegisterActiveSendLane(laneLease);
    if (registerRc.IsError()) {
        LOG_IF_ERROR(urmaResource_->RetireJetty(jetty),
                     "Failed to retire URMA send Jetty after lane registration failure");
        connection->OnTransferFinished(false);
        connection->ReleaseInflightSlot();
        return registerRc;
    }
    bool laneLeaseSealed = false;
    auto sealLaneLease = [this, &laneLease, &laneLeaseSealed]() {
        if (laneLeaseSealed) {
            return Status::OK();
        }
        laneLeaseSealed = true;
        return SealSendLaneLease(laneLease);
    };
    Raii sealOnExit([&sealLaneLease]() { LOG_IF_ERROR(sealLaneLease(), "Failed to seal URMA read lane lease"); });
    auto cleanupSubmittedEvents = [this, &keys, &sealLaneLease]() {
        LOG_IF_ERROR(sealLaneLease(), "Failed to seal URMA read lane lease during cleanup");
        if (keys.empty()) {
            return;
        }
        auto remainingTime = []() { return GetRequestContext()->reqTimeoutDuration.CalcRemainingTime(); };
        auto errorHandler = [](Status &status) { return status; };
        LOG_IF_ERROR(WaitFastTransportEvent(keys, remainingTime, errorHandler),
                     "Failed to cleanup submitted URMA read events");
        keys.clear();
    };
    const auto maxReadSize = urmaResource_->GetMaxReadSize();
    CHECK_FAIL_RETURN_STATUS(maxReadSize > 0, K_RUNTIME_ERROR, "URMA max read size is zero");
    WrToken reservation;
    const auto firstRequestId = GenerateReqId();
    const auto reserveRc = urmaResource_->ReserveWrTokens(
        firstRequestId, dataSize / maxReadSize + (dataSize % maxReadSize != 0), reservation);
    if (reserveRc.IsError()) {
        laneLease->MarkLocalRejection();
        return reserveRc;
    }
    while (remainSize > 0) {
        const uint64_t readSize = std::min(remainSize, urmaResource_->GetMaxReadSize());
        const uint64_t key = readOffset == 0 ? firstRequestId : GenerateReqId();
        CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(localSegAccessor->second != nullptr, K_RUNTIME_ERROR,
                                             "Local segment is null");
        std::shared_ptr<UrmaEvent> event;
        auto createRc = CreateEvent(key, connection, laneLease, remoteAddress, readSize, UrmaEvent::OperationType::READ,
                                   nullptr, nullptr, &event);
        if (createRc.IsError()) {
            cleanupSubmittedEvents();
            return createRc;
        }
        event->SetDstChipId(static_cast<uint8_t>(urmaInfo.chip_id()));
        laneLease->AddWr();
        UrmaRwRequest request;
        request.localSge.addr = localObjectAddress + metaDataSize + readOffset;
        request.localSge.len = static_cast<uint32_t>(readSize);
        request.localSge.tseg = localSegAccessor->second->Raw();
        request.remoteSge.addr = segVa + urmaInfo.seg_data_offset() + readOffset;
        request.remoteSge.len = static_cast<uint32_t>(readSize);
        request.remoteSge.tseg = remoteSegAccessor->second->Raw();
        request.opcode = URMA_OPC_READ;
        request.targetJetty = targetJetty;
        request.flag = flag;
        request.requestId = key;
        const auto post = PostJettyRw(*urmaResource_, jetty, request, localBufferOwner, reservation.TakeOne());
        if (pollControl_.config.idleUs) {
            Poller(jetty->CompletionShard()).doorbell.Kick();
        }
        if (post.status.IsError()) {
            if (post.submittedCount == 0) {
                LOG_IF_ERROR(urmaResource_->CancelActiveSendLane(laneLease),
                             "Failed to cancel unaccepted URMA read WR");
                DeleteEvent(key);
            } else {
                keys.emplace_back(key);
            }
            cleanupSubmittedEvents();
            if (post.providerStatus == URMA_SUCCESS) {
                return post.status;
            }
            INJECT_POINT_NO_RETURN("UrmaManager.ProviderPostFailure");
            const auto srcAddress = localUrmaInfo_.localAddress.ToString();
            const auto message = FormatString(
                "[URMA_READ]: [urma_request_id:%zu] call urma_post_jetty_send_wr failed, "
                "ret: %d, srcAddress=%s, targetAddress=%s, dataSize=%zu, "
                "suggest: %s",
                key, post.providerStatus, srcAddress.c_str(), remoteAddress.c_str(), static_cast<size_t>(readSize),
                post.status.ToString().c_str());
            LOG_EVERY_N(ERROR, FAILURE_LOG_RATE) << message;
            return Status(post.status.GetCode(), message);
        }

        remainSize -= readSize;
        readOffset += readSize;

        keys.emplace_back(key);
    }
    return Status::OK();
}

Status UrmaManager::UrmaGatherWrite(const RemoteSegInfo &remoteInfo, const std::vector<LocalSgeInfo> &objInfos,
                                    bool blocking, std::vector<uint64_t> &eventKeys,
                                    std::optional<UrmaLateCompletionContext> lateCompletionContext,
                                    const UrmaRemoteAddrPb *urmaInfo, std::shared_ptr<void> localBufferOwner)
{
    return UrmaGatherWriteImpl(remoteInfo, objInfos, blocking, eventKeys, nullptr, std::move(lateCompletionContext),
                               urmaInfo, std::move(localBufferOwner));
}

Status UrmaManager::UrmaGatherWriteTracked(const RemoteSegInfo &remoteInfo, const std::vector<LocalSgeInfo> &objInfos,
                                    bool blocking, std::vector<uint64_t> &eventKeys,
                                    std::optional<UrmaLateCompletionContext> lateCompletionContext,
                                    const UrmaRemoteAddrPb *urmaInfo, bool *postAttempted)
{
    return UrmaGatherWriteImpl(remoteInfo, objInfos, blocking, eventKeys, nullptr,
                               std::move(lateCompletionContext), urmaInfo, nullptr, postAttempted);
}

Status UrmaManager::UrmaGatherWriteWithLane(const RemoteSegInfo &remoteInfo, const std::vector<LocalSgeInfo> &objInfos,
                                            bool blocking, std::vector<uint64_t> &eventKeys,
                                            const std::shared_ptr<UrmaSendLaneLease> &laneLease,
                                            std::optional<UrmaLateCompletionContext> lateCompletionContext,
                                            std::shared_ptr<void> localBufferOwner)
{
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(
        laneLease != nullptr, K_RUNTIME_ERROR,
        FormatString("Batch Get URMA send lane lease is null, remoteAddress=%s",
                     remoteInfo.host.empty() ? "unknown" : HostPort(remoteInfo.host, remoteInfo.port).ToString()));
    return UrmaGatherWriteImpl(remoteInfo, objInfos, blocking, eventKeys, laneLease, std::move(lateCompletionContext),
                               nullptr, std::move(localBufferOwner));
}

Status UrmaManager::ResolveGatherWriteConnection(const UrmaRemoteAddrPb *urmaInfo, UrmaGatherWriteContext &context)
{
    std::shared_lock<std::shared_timed_mutex> lock(remoteMapMutex_);
    const bool foundByClient = urmaInfo != nullptr && !urmaInfo->client_id().empty() &&
                               urmaConnectionMap_.find(context.connectionAccessor, urmaInfo->client_id());
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(
        foundByClient || urmaConnectionMap_.find(context.connectionAccessor, context.remoteAddress),
        K_RUNTIME_ERROR, FormatString("Failed to find jfr from %s", context.remoteAddress));
    context.connection = context.connectionAccessor->second;
    context.connectionAccessor.release();
    return Status::OK();
}

Status UrmaManager::InitGatherWriteContext(const RemoteSegInfo &remoteInfo, size_t sgeNum,
                                           const std::shared_ptr<UrmaSendLaneLease> &externalLaneLease,
                                           UrmaGatherWriteContext &context, const UrmaRemoteAddrPb *urmaInfo)
{
    const size_t wrSgeMaxNum = remoteInfo.GatherSgeLimit();
    const HostPort requestAddress(remoteInfo.host, remoteInfo.port);
    context.remoteAddress = requestAddress.ToString();
    if (externalLaneLease != nullptr && externalLaneLease->GetJetty() != nullptr) {
        context.connection = externalLaneLease->GetConnection();
    } else {
        RETURN_IF_NOT_OK(ResolveGatherWriteConnection(urmaInfo, context));
    }
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(
        context.connection != nullptr, K_RUNTIME_ERROR,
        FormatString("Urma connection is null, remoteAddress=%s",
                     requestAddress.Empty() ? "unknown" : context.remoteAddress));
    CHECK_FAIL_RETURN_STATUS(!remoteInfo.packedInstance || context.connection->GetUrmaJfrInfo().uniqueInstanceId
                                 == *remoteInfo.packedInstance, K_URMA_NEED_CONNECT, "Packed peer changed");
    RETURN_IF_NOT_OK(context.connection->GetRemoteSeg(remoteInfo.segAddr, context.remoteSegAccessor));

    CHECK_FAIL_RETURN_STATUS(remoteInfo.ValidGatherCount(sgeNum), K_INVALID, "Invalid packed gather size");
    const size_t dstSgeNum = (sgeNum + wrSgeMaxNum - 1) / wrSgeMaxNum;
    context.packedWaiter = remoteInfo.packedWaiter;
    context.srcSgeList.resize(sgeNum);
    context.dstSgeList.resize(dstSgeNum);
    context.wrList.resize(dstSgeNum);
    context.transmittedSrcChipIds.resize(dstSgeNum, INVALID_CHIP_ID);
    context.createdEventKeys.reserve(dstSgeNum);
    context.submittedEventKeys.reserve(dstSgeNum);
    INJECT_POINT("UrmaManager.GatherWriteError", []() { return Status(K_RUNTIME_ERROR, "Injcect urma wait error"); });

    context.ownsLaneLease = externalLaneLease == nullptr;
    context.laneLease = externalLaneLease;
    if (context.ownsLaneLease) {
        RETURN_IF_NOT_OK(AcquireSendLaneFromConnection(context.connection, context.jetty, context.targetJetty));
        context.laneLease = std::make_shared<UrmaSendLaneLease>(
            context.jetty, requestId_.load(std::memory_order_relaxed), context.connection);
        auto registerRc = urmaResource_->RegisterActiveSendLane(context.laneLease);
        if (registerRc.IsError()) {
            LOG_IF_ERROR(urmaResource_->RetireJetty(context.jetty),
                         "Failed to retire URMA send Jetty after lane registration failure");
            context.connection->OnTransferFinished(false);
            context.connection->ReleaseInflightSlot();
            return registerRc;
        }
    } else {
        context.jetty = externalLaneLease->GetJetty();
        context.targetJetty = context.connection->GetTargetJetty();
    }
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(context.jetty != nullptr, K_RUNTIME_ERROR,
                                         "Batch Get URMA gather send lane Jetty is null");
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(context.targetJetty != nullptr, K_RUNTIME_ERROR,
                                         "Gather write got empty remote Jetty");
    INJECT_POINT("UrmaManager.GatherWriteAfterAcquire");
    return Status::OK();
}

uint8_t UrmaManager::SelectDominantGatherSrcChipId(const std::vector<LocalSgeInfo> &objInfos, size_t begin, size_t end)
{
    if (begin >= end || end > objInfos.size()) {
        return INVALID_CHIP_ID;
    }
    std::array<uint64_t, URMA_AFFINITY_SRC_CHIP_MAX + 1> bytesByChip{};
    uint8_t dominantChipId = INVALID_CHIP_ID;
    uint64_t dominantBytes = 0;
    for (size_t i = begin; i < end; ++i) {
        const auto chipId = objInfos[i].srcChipId;
        if (chipId < URMA_AFFINITY_SRC_CHIP_MIN || chipId > URMA_AFFINITY_SRC_CHIP_MAX) {
            continue;
        }
        bytesByChip[chipId] += objInfos[i].writeSize;
        if (bytesByChip[chipId] > dominantBytes) {
            dominantChipId = chipId;
            dominantBytes = bytesByChip[chipId];
        }
    }
#ifdef WITH_TESTS
    INJECT_POINT_NO_RETURN("UrmaManager.OverrideGatherDominantSrcChip", [&dominantChipId](int chipId) {
        if (chipId >= URMA_AFFINITY_SRC_CHIP_MIN && chipId <= URMA_AFFINITY_SRC_CHIP_MAX) {
            dominantChipId = static_cast<uint8_t>(chipId);
        }
    });
#endif
    return dominantChipId;
}

Status UrmaManager::AppendGatherWriteRequest(
    const RemoteSegInfo &remoteInfo, const std::vector<LocalSgeInfo> &objInfos, size_t dstSgeIdx, size_t &srcSgeIdx,
    const std::optional<UrmaLateCompletionContext> &lateCompletionContext, UrmaGatherWriteContext &context)
{
    const size_t wrSgeMaxNum = remoteInfo.GatherSgeLimit();
    const auto srcSgeStart = srcSgeIdx;
    const auto maxWriteSize = std::min<uint64_t>(urmaResource_->GetMaxWriteSize(), UINT32_MAX);
    uint64_t singleDstWriteSize = 0;
    while (srcSgeIdx < objInfos.size()) {
        const auto &element = objInfos[srcSgeIdx];
        CHECK_FAIL_RETURN_STATUS(element.writeSize <= maxWriteSize - singleDstWriteSize, K_OUT_OF_RANGE,
                                 "URMA gather write exceeds the device write size limit");
        CHECK_FAIL_RETURN_STATUS(GatherSpanFits(element.segAddr, element.segSize, element.sgeAddr, element.metaDataSize,
                                                element.readOffset, element.writeSize),
                                 K_INVALID, "URMA gather source exceeds the declared segment");
        UrmaLocalSegmentMap::const_accessor localSegAccessor;
        auto segmentRc = GetOrRegisterSegment(element.segAddr, element.segSize, localSegAccessor);
        if (segmentRc.IsError()) {
            segmentRc.AppendMsg(FormatString("remoteAddress=%s",
                remoteInfo.host.empty() ? "unknown" : context.remoteAddress));
            LOG(ERROR) << segmentRc.ToString();
            return segmentRc;
        }
        CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(
            localSegAccessor->second != nullptr, K_RUNTIME_ERROR,
            FormatString("Local segment is null, remoteAddress=%s",
                remoteInfo.host.empty() ? "unknown" : context.remoteAddress));
        auto &srcSge = context.srcSgeList[srcSgeIdx];
        srcSge = {};
        srcSge.tseg = localSegAccessor->second->Raw();
        CHECK_FAIL_RETURN_STATUS(srcSge.tseg != nullptr && srcSge.tseg->seg.ubva.va == element.segAddr
                                     && GatherSpanFits(element.segAddr, srcSge.tseg->seg.len, element.sgeAddr,
                                                       element.metaDataSize, element.readOffset, element.writeSize),
                                 K_INVALID, "URMA gather source exceeds the registered segment");
        srcSge.addr = element.sgeAddr + element.metaDataSize + element.readOffset;
        srcSge.len = static_cast<uint32_t>(element.writeSize);
        srcSge.user_tseg = nullptr;
        singleDstWriteSize += context.srcSgeList[srcSgeIdx].len;
        if (++srcSgeIdx % wrSgeMaxNum == 0) {
            break;
        }
    }

    urma_sg_t srcSg = { .sge = &context.srcSgeList[srcSgeStart],
                        .num_sge = static_cast<uint32_t>(srcSgeIdx - srcSgeStart) };
    auto &dstSge = context.dstSgeList[dstSgeIdx];
    dstSge = {};
    dstSge.tseg = context.remoteSegAccessor->second->Raw();
    CHECK_FAIL_RETURN_STATUS(dstSge.tseg != nullptr && dstSge.tseg->seg.ubva.va == remoteInfo.segAddr
                                 && GatherSpanFits(remoteInfo.segAddr, dstSge.tseg->seg.len, remoteInfo.segAddr,
                                                   remoteInfo.segOffset, context.totalWriteSize, singleDstWriteSize),
                             K_INVALID, "URMA gather destination exceeds the imported segment");
    dstSge.addr = remoteInfo.segAddr + remoteInfo.segOffset + context.totalWriteSize;
    dstSge.len = static_cast<uint32_t>(singleDstWriteSize);
    dstSge.user_tseg = nullptr;
    context.totalWriteSize += singleDstWriteSize;
    urma_sg_t dstSg = { .sge = &context.dstSgeList[dstSgeIdx], .num_sge = 1 };
    const auto dominantSrcChipId = SelectDominantGatherSrcChipId(objInfos, srcSgeStart, srcSgeIdx);
    return CreateGatherWriteEvent(dstSgeIdx, singleDstWriteSize, dominantSrcChipId, remoteInfo.dstChipId, srcSg, dstSg,
                                  lateCompletionContext, context);
}

Status UrmaManager::CreateGatherWriteEvent(
    size_t dstSgeIdx, uint64_t writeSize, uint8_t transmittedSrcChipId, uint8_t dstChipId,
    const urma_sg_t &srcSg, const urma_sg_t &dstSg,
    const std::optional<UrmaLateCompletionContext> &lateCompletionContext, UrmaGatherWriteContext &context)
{
    urma_jfs_wr_flag_t flag = { .value = 0 };
    flag.bs.complete_enable = 1;
    const bool firstPost = dstSgeIdx == 0;
    const uint64_t selectionWrCount = firstPost ? context.wrList.size() : 1;
    const auto numaConfig =
        ResolveNumaPostConfig(transmittedSrcChipId, dstChipId, firstPost, context.logicalWriteChipId, selectionWrCount,
                              firstPost ? INVALID_CHIP_ID : context.logicalWriteCandidateChipId);
    context.logicalWriteChipId = numaConfig.srcChipId;
    if (firstPost) {
        context.logicalWriteCandidateChipId = numaConfig.candidateChipId;
    }
    flag.bs.has_drv_ext = numaConfig.enabled ? 1 : 0;
    urma_rw_wr_t rw = { .src = srcSg, .dst = dstSg, .target_hint = 0, .notify_data = 0 };
    const uint64_t requestId = GenerateReqId();
    auto &bondpWr = context.wrList[dstSgeIdx];
    bondpWr = bondp_jfs_wr_t{};
    auto &wr = bondpWr.base;
    wr.opcode = URMA_OPC_WRITE;
    wr.flag = flag;
    wr.tjetty = context.targetJetty;
    wr.user_ctx = requestId;
    wr.rw = rw;
    wr.next = nullptr;
    bondpWr.src_chip_id = numaConfig.srcChipId;
    bondpWr.dst_chip_id = dstChipId;
    context.transmittedSrcChipIds[dstSgeIdx] = transmittedSrcChipId;
    std::shared_ptr<UrmaEvent> event;
    RETURN_IF_NOT_OK(CreateEvent(requestId, context.connection, context.laneLease, context.remoteAddress, writeSize,
                                 UrmaEvent::OperationType::WRITE, numaConfig.inflightCounter, context.packedWaiter,
                                 &event, lateCompletionContext, true));
    event->SetSendChipId(numaConfig.srcChipId);
    event->SetDstChipId(dstChipId);
    context.laneLease->AddWr();
    context.createdEventKeys.emplace_back(requestId);
    if (dstSgeIdx > 0) {
        context.wrList[dstSgeIdx - 1].base.next = &wr;
    }
#ifdef WITH_TESTS
    if (numaConfig.enabled && numaConfig.srcChipId == URMA_AFFINITY_SRC_CHIP_MIN) {
        INJECT_POINT_NO_RETURN("UrmaManager.GatherSrcChipSelected.1");
    } else if (numaConfig.enabled && numaConfig.srcChipId == URMA_AFFINITY_SRC_CHIP_MAX) {
        INJECT_POINT_NO_RETURN("UrmaManager.GatherSrcChipSelected.2");
    }
#endif
    return Status::OK();
}

Status UrmaManager::BuildGatherWriteRequests(
    const RemoteSegInfo &remoteInfo, const std::vector<LocalSgeInfo> &objInfos,
    const std::optional<UrmaLateCompletionContext> &lateCompletionContext, UrmaGatherWriteContext &context)
{
    size_t srcSgeIdx = 0;
    for (size_t dstSgeIdx = 0; dstSgeIdx < context.wrList.size(); ++dstSgeIdx) {
        auto rc = AppendGatherWriteRequest(remoteInfo, objInfos, dstSgeIdx, srcSgeIdx, lateCompletionContext, context);
        if (rc.IsError()) {
            CleanupGatherWriteEvents(context, 0);
            return rc;
        }
    }
    return Status::OK();
}

Status UrmaManager::SealGatherWriteLane(UrmaGatherWriteContext &context)
{
    if (context.laneLeaseSealed) {
        return Status::OK();
    }
    context.laneLeaseSealed = true;
    return SealSendLaneLease(context.laneLease);
}

Status UrmaManager::WaitGatherEvents(const std::vector<uint64_t> &keys)
{
    Status firstError;
    UrmaSequentialWaitContext context;
    for (auto key : keys) {
        auto timeout = GetRequestContext()->reqTimeoutDuration.CalcRemainingTime();
        auto rc = WaitToFinish(key, timeout, nullptr, &context);
        if (rc.IsError() && firstError.IsOk()) {
            firstError = rc;
        }
    }
    return firstError;
}

void UrmaManager::CleanupGatherWriteEvents(UrmaGatherWriteContext &context, size_t submittedCount)
{
    submittedCount = std::min(submittedCount, context.createdEventKeys.size());
    for (size_t i = submittedCount; i < context.createdEventKeys.size(); ++i) {
        LOG_IF_ERROR(urmaResource_->CancelActiveSendLane(context.laneLease),
                     "Failed to cancel unaccepted URMA gather WR");
        DeleteEvent(context.createdEventKeys[i]);
    }
    context.submittedEventKeys.assign(context.createdEventKeys.begin(),
                                      context.createdEventKeys.begin() + submittedCount);
    if (context.ownsLaneLease) {
        LOG_IF_ERROR(SealGatherWriteLane(context), "Failed to seal URMA gather write lane lease during cleanup");
    }
    if (context.submittedEventKeys.empty()) {
        return;
    }
    LOG_IF_ERROR(WaitGatherEvents(context.submittedEventKeys),
                 "Failed to cleanup submitted URMA gather write events");
    context.submittedEventKeys.clear();
}

Status UrmaManager::PostGatherWriteRequests(const RemoteSegInfo &remoteInfo, UrmaGatherWriteContext &context,
                                            bool *postAttempted)
{
    (void)remoteInfo;
    Timer timer;
    if (context.wrList.empty()) {
        return Status::OK();
    }
    const auto post = urmaResource_->PostSendWrWithAdmissionRetry(context.jetty, &context.wrList.front().base,
                                                                  static_cast<uint32_t>(context.wrList.size()),
                                                                  context.localBufferOwner);
    if (pollControl_.config.idleUs) {
        Poller(context.jetty->CompletionShard()).doorbell.Kick();
    }
    if (postAttempted != nullptr) {
        *postAttempted = post.providerAttempted;
    }
    for (size_t i = 0; i < post.submittedCount; ++i) {
        const auto &wr = context.wrList[i];
        RecordNumaWriteChipCounts(wr.src_chip_id, wr.dst_chip_id);
        if (wr.base.flag.bs.has_drv_ext != 0) {
            RecordNumaWriteSourceSwitchCount(context.transmittedSrcChipIds[i], wr.src_chip_id);
        }
    }
    if (post.status.IsError()) {
        CleanupGatherWriteEvents(context, post.submittedCount);
        if (post.admissionRejected && post.submittedCount == 0 && context.laneLease != nullptr) {
            context.laneLease->MarkLocalRejection();
        }
        return post.status;
    }
    GetWorkerTimeCost().Append("Urma gather write.", timer.ElapsedMilliSecond());
    return Status::OK();
}

Status UrmaManager::UrmaGatherWriteImpl(const RemoteSegInfo &remoteInfo, const std::vector<LocalSgeInfo> &objInfos,
                                        bool blocking, std::vector<uint64_t> &eventKeys,
                                        const std::shared_ptr<UrmaSendLaneLease> &externalLaneLease,
                                        std::optional<UrmaLateCompletionContext> lateCompletionContext,
                                        const UrmaRemoteAddrPb *urmaInfo, std::shared_ptr<void> localBufferOwner,
                                        bool *postAttempted)
{
    if (postAttempted != nullptr) {
        *postAttempted = false;
    }
    eventKeys.clear();
    if (objInfos.empty()) {
        return Status::OK();
    }
    UrmaGatherWriteContext context;
    context.localBufferOwner = std::move(localBufferOwner);
    RETURN_IF_NOT_OK(InitGatherWriteContext(remoteInfo, objInfos.size(), externalLaneLease, context, urmaInfo));
    Raii sealOnExit([this, &context]() {
        if (context.ownsLaneLease) {
            LOG_IF_ERROR(SealGatherWriteLane(context), "Failed to seal URMA gather write lane lease");
        }
    });
    RETURN_IF_NOT_OK(BuildGatherWriteRequests(remoteInfo, objInfos, lateCompletionContext, context));
    RETURN_IF_NOT_OK(PostGatherWriteRequests(remoteInfo, context, postAttempted));
    if (remoteInfo.packedSgeLimit) {
        VLOG(1) << "HiSparse packed URMA post wrs=" << context.wrList.size() << " sges=" << objInfos.size()
                << " bytes=" << context.totalWriteSize;
    }

    eventKeys = context.createdEventKeys;
    if (blocking) {
        RETURN_IF_NOT_OK(WaitGatherEvents(eventKeys));
        eventKeys.clear();
    }
    return Status::OK();
}

void UrmaManager::ReleaseClientConnection(const std::string &address,
                                          const std::shared_ptr<UrmaConnection> &owner)
{
    if (owner == nullptr) {
        LOG_EVERY_N(WARNING, K_URMA_WARNING_LOG_EVERY_N)
            << "Skip releasing URMA client connection with an empty owner, remoteAddress: " << address;
        return;
    }
    std::shared_lock<std::shared_timed_mutex> lock(remoteMapMutex_);
    TbbUrmaConnectionMap::accessor accessor;
    if (!urmaConnectionMap_.find(accessor, address)) {
        LOG_EVERY_N(WARNING, K_URMA_WARNING_LOG_EVERY_N)
            << "Skip releasing URMA client connection absent from the map, remoteAddress: " << address;
        return;
    }
    if (accessor->second != owner) {
        LOG(WARNING) << "Skip releasing replaced URMA client connection owner, remoteAddress: " << address;
        return;
    }
    if (owner->clientOwners_ == 0) {
        LOG_EVERY_N(WARNING, K_URMA_WARNING_LOG_EVERY_N)
            << "Skip releasing URMA client connection with zero retained owners, remoteAddress: " << address;
        return;
    }
    if (--owner->clientOwners_ != 0 || owner->workerOwned_.load(std::memory_order_relaxed)) {
        return;
    }
    urmaConnectionMap_.erase(accessor);
    // In-flight lane leases can still own this generation and its imported resources.
}

void UrmaManager::SweepOrphanClientConnections(uint64_t nowMs, bool stopAware)
{
    std::vector<RemovedOrphanConnection> removed;
    removed.reserve(ORPHAN_SWEEP_BATCH);
    {
        std::unique_lock<std::shared_timed_mutex> lock(remoteMapMutex_, std::defer_lock);
        if (stopAware) {
            while (!serverStop_.load(std::memory_order_acquire)
                   && !lock.try_lock_for(std::chrono::milliseconds(ORPHAN_SWEEP_LOCK_WAIT_MS))) {
                INJECT_POINT_NO_RETURN("UrmaManager.OrphanSweepWaitingForMap");
            }
            if (serverStop_.load(std::memory_order_acquire)) {
                return;
            }
        } else {
            lock.lock();
        }
        CollectExpiredOrphanConnections(nowMs, removed);
    }
    for (const auto &entry : removed) {
        LOG(INFO) << "[URMA_CONNECTION_SWEEP] Remove idle orphan client connection, key=" << entry.key
                  << ", remoteInstanceId=" << entry.connection->GetUrmaJfrInfo().uniqueInstanceId
                  << ", mapSize=" << entry.mapSize;
    }
}

void UrmaManager::CollectExpiredOrphanConnections(uint64_t nowMs, std::vector<RemovedOrphanConnection> &removed)
{
    const auto expired = [nowMs](const std::shared_ptr<UrmaConnection> &connection) {
        constexpr auto ttlMs = static_cast<uint64_t>(
            std::chrono::duration_cast<std::chrono::milliseconds>(ORPHAN_CONN_TTL).count());
        const auto lastActiveMs = connection->lastActiveMs_.load(std::memory_order_relaxed);
        return nowMs > lastActiveMs && nowMs - lastActiveMs > ttlMs && connection->Inflight() == 0;
    };
    std::unordered_set<std::string> ownedKeys;
    {
        std::lock_guard<std::mutex> clientLock(clientIdMutex_);
        ownedKeys.reserve(clientConnectionOwners_.size());
        for (const auto &entry : clientConnectionOwners_) {
            ownedKeys.insert(entry.first);
        }
    }
    std::vector<std::string> candidates;
    candidates.reserve(ORPHAN_SWEEP_BATCH);
    for (const auto &entry : urmaConnectionMap_) {
        const auto &connection = entry.second;
        if (candidates.size() < ORPHAN_SWEEP_BATCH && connection != nullptr
            && !connection->GetUrmaJfrInfo().clientId.empty() && ownedKeys.count(entry.first) == 0
            && expired(connection)) {
            candidates.emplace_back(entry.first);
        }
    }
    for (const auto &key : candidates) {
        TbbUrmaConnectionMap::accessor accessor;
        if (!urmaConnectionMap_.find(accessor, key) || accessor->second == nullptr || !expired(accessor->second)) {
            continue;
        }
        removed.push_back({key, accessor->second, urmaConnectionMap_.size()});
        urmaConnectionMap_.erase(accessor);
    }
}

Status UrmaManager::RemoveRemoteResources(const std::string &connectionKey)
{
    std::shared_ptr<UrmaConnection> removedConnection;
    std::shared_lock<std::shared_timed_mutex> lock(remoteMapMutex_);
    return RemoveRemoteResourcesLocked(connectionKey, removedConnection);
}

Status UrmaManager::RemoveRemoteResourcesLocked(const std::string &connectionKey,
                                                std::shared_ptr<UrmaConnection> &removedConnection)
{
    TbbUrmaConnectionMap::accessor connectionAccessor;
    if (!urmaConnectionMap_.find(connectionAccessor, connectionKey)) {
        const auto msg = FormatString(
            "Skip removing URMA resources, connection key %s not found; may be already "
            "cleaned up or not established",
            connectionKey.c_str());
        LOG(INFO) << msg;
        RETURN_STATUS(K_NOT_FOUND, msg);
    }
    LOG(INFO) << "Remove UrmaConnection for " << connectionKey;
    removedConnection = connectionAccessor->second;
    urmaConnectionMap_.erase(connectionAccessor);
    INJECT_POINT("UrmaManager.RemoveRemoteResources");
    return Status::OK();
}

Status UrmaManager::RemoveRemoteDevice(const std::string &deviceId)
{
    for (auto &rail : packedRails_) {
        LOG_IF_ERROR(rail->RemoveRemoteDevice(deviceId), "Failed to remove secondary URMA connection");
    }
    return RemoveRemoteResources(deviceId);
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

Status UrmaManager::CheckUrmaConnectionStable(const std::string &hostAddress, const std::string &instanceId,
                                              const std::string &fallbackAddress)
{
    std::shared_lock<std::shared_timed_mutex> lock(remoteMapMutex_);
    TbbUrmaConnectionMap::const_accessor constAccessor;
    bool found = urmaConnectionMap_.find(constAccessor, hostAddress);
    bool resolvedByFallback = false;
    if (!found && !fallbackAddress.empty() && fallbackAddress != hostAddress) {
        // AcquireSendLane resolves a missing client-id key through the peer address; mirror that so a
        // connection registered under the address is not reported as missing. Deliberately restricted to
        // the "no existing connection" branch: an address-keyed hit must never mask a stale instance id,
        // which is a real inconsistency and must stay visible.
        found = urmaConnectionMap_.find(constAccessor, fallbackAddress);
        resolvedByFallback = found;
        if (found) {
            LOG_EVERY_N(INFO, K_URMA_WARNING_LOG_EVERY_N)
                << "[URMA] Connection resolved by fallback address, connection key: " << hostAddress
                << ", fallback: " << fallbackAddress;
        }
    }
    if (!found) {
        LOG_EVERY_N(WARNING, K_URMA_WARNING_LOG_EVERY_N)
            << "[URMA_NEED_CONNECT] No existing connection for remoteAddress: " << hostAddress
            << ", fallbackAddress: " << (fallbackAddress.empty() ? "NONE" : fallbackAddress)
            << ", remoteInstanceId=" << (instanceId.empty() ? "UNKNOWN" : instanceId) << ", requires creation.";
        RETURN_STATUS(K_URMA_NEED_CONNECT, "No existing connection requires creation.");
    }
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(
        constAccessor->second != nullptr, K_RUNTIME_ERROR,
        FormatString("Urma connection is null. remoteAddress=%s, remoteInstanceId=%s", hostAddress.c_str(),
                     instanceId.empty() ? "UNKNOWN" : instanceId.c_str()));
    if (constAccessor->second->IsCircuitBroken()) {
        if (instanceId.empty() || instanceId == constAccessor->second->GetUrmaJfrInfo().uniqueInstanceId) {
            // A connection resolved through the fallback address is not the one the request key owns, and
            // K_URMA_TRY_AGAIN is outside both the worker-side remap and the read path's
            // K_URMA_NEED_CONNECT self-heal, so reporting it here would turn a recoverable miss into a hard
            // read failure. Report "needs connect" instead — the same code this state produces when no
            // fallback was consulted — so callers can rebuild the data plane.
            CHECK_FAIL_RETURN_STATUS(resolvedByFallback || constAccessor->second->CanReconnect(), K_URMA_TRY_AGAIN,
                                     "Peer circuit-broken; reconnect cooldown has not elapsed");
        }
        LOG_EVERY_N(WARNING, K_URMA_WARNING_LOG_EVERY_N)
            << "[URMA_NEED_CONNECT] Connection circuit-broken for remoteAddress: " << hostAddress
            << ", remoteInstanceId=" << (instanceId.empty() ? "UNKNOWN" : instanceId) << ", need reconnect.";
        RETURN_STATUS(K_URMA_NEED_CONNECT, "Urma connection is circuit-broken and needs to be reconnected!");
    }
    if (!instanceId.empty()) {
        const auto &cachedInstanceId = constAccessor->second->GetUrmaJfrInfo().uniqueInstanceId;
        if (cachedInstanceId != instanceId) {
            LOG_EVERY_N(WARNING, K_URMA_WARNING_LOG_EVERY_N)
                << "[URMA_NEED_CONNECT] Connection stale for remoteAddress: " << hostAddress
                << ", cachedRemoteInstanceId=" << cachedInstanceId << ", requestRemoteInstanceId=" << instanceId
                << ", need reconnect.";
            RETURN_STATUS(K_URMA_NEED_CONNECT, "Urma connect has disconnected and needs to be reconnected!");
        }
        return Status::OK();
    }
    LOG_EVERY_N(WARNING, K_URMA_WARNING_LOG_EVERY_N)
        << "[URMA_NEED_CONNECT] Connection unstable for remoteAddress: " << hostAddress
        << ", remoteInstanceId=UNKNOWN, need to reconnect.";
    RETURN_STATUS(K_URMA_NEED_CONNECT, "Urma connect unstable, need to reconnect!");
}

Status UrmaManager::ProcessHandshakePeer(const UrmaHandshakeReqPb &req, UrmaHandshakeRspPb *rsp)
{
    UrmaJfrInfo urmaInfo;
    RETURN_IF_NOT_OK(urmaInfo.FromProto(req));
    LOG(INFO) << "Start import remote jetty, remote urma info: " << urmaInfo.ToString()
              << ", local address:" << localUrmaInfo_.localAddress;
    std::shared_lock<std::shared_timed_mutex> lock(remoteMapMutex_);
    if (localUrmaInfo_.localAddress != urmaInfo.localAddress || !req.client_id().empty()
        || clientMode_.load(std::memory_order_acquire)) {
        uint32_t localJettyId = 0;
        METRIC_TIMER(metrics::KvMetricId::URMA_CONNECTION_SETUP_LATENCY);
        RETURN_IF_NOT_OK(ImportRemoteJettyLocked(urmaInfo, localJettyId));
        RETURN_IF_NOT_OK(ImportRemoteInfoLocked(req));
        if (rsp != nullptr) {
            auto localInfo = localUrmaInfo_;
            localInfo.jfrId = localJettyId;
            std::shared_ptr<UrmaJetty> localRecvJetty;
            const std::string remoteConnectionId =
                urmaInfo.clientId.empty() ? urmaInfo.localAddress.ToString() : urmaInfo.clientId;
            RETURN_IF_NOT_OK(GetLocalJetty(remoteConnectionId, localRecvJetty, JettyType::RECV));
            urma_rjetty_t *rjetty = nullptr;
            uint32_t rjettyLen = 0;
            urma_status_t urmaStatus = ds_urma_get_rjetty(localRecvJetty->Raw(), &rjetty, &rjettyLen);
            if (urmaStatus == URMA_SUCCESS && rjetty != nullptr && rjettyLen > 0) {
                localInfo.rjettyBuf.assign(reinterpret_cast<const char *>(rjetty), rjettyLen);
                ds_urma_put_rjetty(rjetty);
                LOG(INFO) << "[URMA_CONNECT] Got delegated rjetty context for response, length=" << rjettyLen;
            } else {
                LOG(WARNING) << "[URMA_CONNECT] Failed to get delegated rjetty context for response, status="
                             << urmaStatus << ", fallback to legacy handshake";
            }
            localInfo.ToProto(*rsp->mutable_hand_shake());
            RETURN_IF_NOT_OK(GetSegmentInfo(*rsp));
        }
    }
    INJECT_POINT_NO_RETURN("UrmaManager.HandshakeBeforeClientMapping");
    RegisterClientMapping(req.client_entity_id(), req.client_id());
    if (!req.client_id().empty() && req.client_entity_id().empty()) {
        LOG(INFO) << "[URMA_CONNECTION_HANDSHAKE] Routed data-plane client handshake succeeded, key="
                  << req.client_id() << ", remoteInstanceId=" << urmaInfo.uniqueInstanceId;
    }
    return Status::OK();
}

Status UrmaManager::ImportRecoveryProbeHandshake(const UrmaHandshakeReqPb &req)
{
    return ProcessHandshakePeer(req, nullptr);
}

Status UrmaManager::ExchangeJfr(const UrmaHandshakeReqPb &req, UrmaHandshakeRspPb &rsp)
{
    return ProcessHandshakePeer(req, &rsp);
}

void UrmaManager::SetClientUrmaConfig(FastTransportMode urmaMode, uint64_t transportSize, bool enablePipelineH2D)
{
    // Note: The parameter needs to be consistent in the same client process.
    if (urmaMode == FastTransportMode::UB) {
#ifdef BUILD_PIPLN_H2D
        if (enablePipelineH2D) {
            SetClientPipelineRH2DEnabled();
        }
#else
        (void)enablePipelineH2D;
#endif
        UrmaManager::clientMode_.store(true, std::memory_order_release);
        uint64_t expected = DEFAULT_TRANSPORT_MEM_SIZE;
        if (UrmaManager::ubTransportMemSize_.compare_exchange_strong(expected, transportSize)) {
            LOG(INFO) << "Set client UB transport memory size to " << transportSize;
        } else {
            LOG(WARNING) << FormatString(
                "Try to set client UB transport memory size to %lu, but it is already set to %lu", transportSize,
                UrmaManager::ubTransportMemSize_);
        }
        RequestClientUrmaRuntime();
    }
}

uint32_t UrmaManager::NormalizeUbNumaRrType(uint32_t rrType, const std::string &configSource)
{
    constexpr auto defaultRrType = UbNumaRrType::PER_LOGICAL_WRITE;
    constexpr auto maxRrType = UbNumaRrType::PER_POST;
    if (rrType > static_cast<uint32_t>(maxRrType)) {
        LOG(WARNING) << "Worker " << configSource << " reported invalid UB NUMA rrType=" << rrType
                     << ", use default rrType=" << static_cast<uint32_t>(defaultRrType);
        return static_cast<uint32_t>(defaultRrType);
    }
    return rrType;
}

uint32_t UrmaManager::NormalizeUbNumaSrcChipPolicy(uint32_t srcChipPolicy, const std::string &configSource)
{
    constexpr auto defaultPolicy = UbNumaSrcChipPolicy::ROUND_ROBIN_WITH_AFFINITY;
    if (srcChipPolicy > static_cast<uint32_t>(defaultPolicy)) {
        LOG(WARNING) << "Worker " << configSource << " reported invalid UB NUMA srcChipPolicy=" << srcChipPolicy
                     << ", use default srcChipPolicy=" << static_cast<uint32_t>(defaultPolicy);
        return static_cast<uint32_t>(defaultPolicy);
    }
    return srcChipPolicy;
}

void UrmaManager::SetClientUbNumaConfig(bool affinityEnabled, uint32_t rrType, uint32_t srcChipPolicy,
                                        uint32_t inflightWrDiffThreshold, const std::string &configSource)
{
    rrType = NormalizeUbNumaRrType(rrType, configSource);
    srcChipPolicy = NormalizeUbNumaSrcChipPolicy(srcChipPolicy, configSource);
    auto &manager = Instance();
    bool isFirstWorker = false;
    std::call_once(manager.clientUbNumaConfigOnce_, [&]() {
        manager.ubNumaAffinityEnabled_ = affinityEnabled;
        FLAGS_ub_numa_rr_type = rrType;
        FLAGS_ub_numa_src_chip_policy = srcChipPolicy;
        manager.ubNumaInflightWrDiffThreshold_ = inflightWrDiffThreshold;
        isFirstWorker = true;
        LOG(INFO) << "Set client UB NUMA config from worker " << configSource << ", affinityEnabled=" << affinityEnabled
                  << ", rrType=" << rrType << ", srcChipPolicy=" << srcChipPolicy
                  << ", inflightWrDiffThreshold=" << inflightWrDiffThreshold;
    });
    if (!isFirstWorker
        && (manager.ubNumaAffinityEnabled_ != affinityEnabled || FLAGS_ub_numa_rr_type != rrType
            || FLAGS_ub_numa_src_chip_policy != srcChipPolicy
            || manager.ubNumaInflightWrDiffThreshold_ != inflightWrDiffThreshold)) {
        LOG(WARNING) << "Worker " << configSource << " reported UB NUMA config affinityEnabled=" << affinityEnabled
                     << ", rrType=" << rrType << ", srcChipPolicy=" << srcChipPolicy
                     << ", inflightWrDiffThreshold=" << inflightWrDiffThreshold
                     << ", but the client keeps affinityEnabled=" << manager.ubNumaAffinityEnabled_
                     << ", rrType=" << FLAGS_ub_numa_rr_type << ", srcChipPolicy=" << FLAGS_ub_numa_src_chip_policy
                     << ", inflightWrDiffThreshold=" << manager.ubNumaInflightWrDiffThreshold_;
    }
}

void UrmaManager::RegisterClientMapping(const std::string &entityId, const std::string &connectionKey)
{
    if (entityId.empty() || connectionKey.empty()) {
        return;
    }
    std::lock_guard<std::mutex> lock(clientIdMutex_);
    auto &previous = clientIdMapping_[ClientKey::Intern(entityId)];
    if (previous == connectionKey) {
        return;
    }
    if (!previous.empty() && --clientConnectionOwners_.at(previous) == 0) {
        clientConnectionOwners_.erase(previous);
    }
    previous = connectionKey;
    ++clientConnectionOwners_[connectionKey];
}

bool UrmaManager::IsUbNumaAffinityConfigured() const
{
    return ubNumaAffinityEnabled_;
}

Status UrmaManager::RemoveRemoteClient(ClientKey clientEntityId)
{
    for (auto &rail : packedRails_) {
        auto rc = rail->RemoveRemoteClient(clientEntityId);
        if (rc.GetCode() != K_NOT_FOUND) {
            LOG_IF_ERROR(rc, "Failed to remove secondary URMA client");
        }
    }
    std::shared_ptr<UrmaConnection> removedConnection;
    std::string remoteConnectionId;
    std::unique_lock<std::shared_timed_mutex> mapLock(remoteMapMutex_);
    INJECT_POINT_NO_RETURN("UrmaManager.RemoveClientMapLocked");
    {
        std::lock_guard<std::mutex> clientLock(clientIdMutex_);
        auto it = clientIdMapping_.find(clientEntityId);
        if (it == clientIdMapping_.end()) {
            RETURN_STATUS(K_NOT_FOUND, FormatString("Cannot find remote connection for client entity id: %s",
                                                    clientEntityId.Data()));
        }
        remoteConnectionId = it->second;
        clientIdMapping_.erase(it);
        if (--clientConnectionOwners_.at(remoteConnectionId) != 0) {
            return Status::OK();
        }
        clientConnectionOwners_.erase(remoteConnectionId);
    }
    LOG(INFO) << "Remove URMA resources for client " << clientEntityId << ", connection key " << remoteConnectionId;
    RETURN_IF_NOT_OK(RemoveRemoteResourcesLocked(remoteConnectionId, removedConnection));
    return Status::OK();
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
