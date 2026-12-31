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

#include <unordered_set>
#include "datasystem/common/rdma/fast_transport_manager_wrapper.h"

#include <algorithm>
#include <chrono>
#include <cstdlib>

#include "datasystem/common/inject/inject_point.h"
#include "datasystem/common/flags/common_flags.h"
#include "datasystem/common/rpc/brpc_status_util.h"
#include "datasystem/common/util/rpc_util.h"

#ifdef USE_URMA
#include <mutex>
#include <sstream>
#include <unistd.h>
#include "datasystem/common/rdma/native_read_scope.h"
#include "datasystem/common/rdma/native_read_submit.h"
#endif

namespace datasystem {
bool NeedDelayReleaseShmUnit(const Status &status)
{
    if (status.IsOk() || IsBrpcRequestDefinitelyNotSent(status)) {
        return false;
    }
    // RPC retryability does not prove whether a request reached the peer; only definitely-not-sent is safe to release.
    return IsRetryableRpcError(status) || IsNonRetryableRpcError(status) || status.GetCode() == K_URMA_ERROR
           || status.GetCode() == K_URMA_WAIT_TIMEOUT;
}

uint64_t GenerateReqId()
{
#ifdef USE_URMA
    return UrmaManager::Instance().GenerateReqId();
#else
    static std::atomic<uint64_t> startReqId = 0;
    return startReqId.fetch_add(1);
#endif
}

void SetClientFastTransportMode(FastTransportMode fastTransportMode, uint64_t transportSize, bool enablePipelineH2D)
{
    (void)fastTransportMode;
    (void)transportSize;
    (void)enablePipelineH2D;
#ifdef USE_URMA
    UrmaManager::SetClientUrmaConfig(fastTransportMode, transportSize, enablePipelineH2D);
#endif
}

void SetClientUbNumaConfig(bool affinityEnabled, uint32_t rrType, uint32_t srcChipPolicy,
                           uint32_t inflightWrDiffThreshold,
                           const std::string &configSource)
{
    (void)affinityEnabled;
    (void)rrType;
    (void)srcChipPolicy;
    (void)inflightWrDiffThreshold;
    (void)configSource;
#ifdef USE_URMA
    UrmaManager::SetClientUbNumaConfig(affinityEnabled, rrType, srcChipPolicy, inflightWrDiffThreshold, configSource);
#endif
}

HostPort GetClientFastTransportLocalAddr()
{
    // SDK processes have no listening port; request_address only identifies the requester in
    // worker-side logs and UB admission keys, so port 0 means "no listener".
    const char *podIp = std::getenv("POD_IP");
    if (podIp == nullptr || podIp[0] == '\0') {
        return HostPort();
    }
    return HostPort(podIp, 0);
}

static Status InitializeUrmaRuntime(const HostPort &hostport)
{
    (void)hostport;
    INJECT_POINT("FastTransportManager.Initialize", [](int delayMs) {
        std::this_thread::sleep_for(std::chrono::milliseconds(delayMs));
        return Status(K_URMA_ERROR, "Inject fast transport init failed");
    });
#ifdef USE_URMA
    if (IsUrmaRuntimeConfigured()) {
        auto &manager = UrmaManager::Instance();
        RETURN_IF_NOT_OK(manager.Init(hostport));
        RETURN_IF_NOT_OK(manager.InitClientPortHealthMonitor());
        PublishClientUrmaInitResult();
    }
#endif
    return Status::OK();
}

Status InitializeFastTransportManager(const HostPort &hostport)
{
    RETURN_IF_NOT_OK(InitializeUrmaRuntime(hostport));
    return InitializeUcpRuntime();
}

Status InitializeClientUrmaRuntime()
{
    // Registration and routed traffic share one local result across all Worker generations.
    static const Status result = [] {
#ifdef USE_URMA
        auto rc = InitializeUrmaRuntime(GetClientFastTransportLocalAddr());
#else
        RequestClientUrmaRuntime();
        Status rc(K_NOT_SUPPORTED, "Client built without URMA support");
#endif
        if (rc.IsError()) {
            PublishClientUrmaInitResult(false);
        }
        return rc;
    }();
    return result;
}

Status InitializeUcpRuntime()
{
#ifdef USE_RDMA
    if (UcpManager::IsUcpEnabled()) {
        RETURN_IF_NOT_OK(UcpManager::Instance().Init());
    }
#endif
    return Status::OK();
}

Status CheckClientLocalUbPortHealth()
{
    if (!IsClientUbFaultIsolationEnabled()) {
        return Status::OK();
    }
#ifdef USE_URMA
    if (IsUrmaRuntimeConfigured()) {
        return UrmaManager::Instance().CheckClientPortHealthAdmission();
    }
#endif
    return Status::OK();
}

void TriggerClientLocalUbPortHealthQuery()
{
    if (!IsClientUbFaultIsolationEnabled()) {
        return;
    }
#ifdef USE_URMA
    if (IsUrmaRuntimeConfigured()) {
        UrmaManager::Instance().TriggerClientPortHealthQuery();
    }
#endif
}

Status GetLocalUbPortHealthMonitor(std::shared_ptr<UbPortHealthMonitor> &monitor)
{
    monitor.reset();
#ifdef USE_URMA
    return UrmaManager::Instance().GetOrCreatePortHealthMonitor(monitor);
#else
    return Status(K_NOT_SUPPORTED, "URMA port status query is unavailable in this build");
#endif
}

Status ProbeUbDataPlane(const UrmaHandshakeRspPb &response, UrmaWriteFailure *failure)
{
#ifdef USE_URMA
    CHECK_FAIL_RETURN_STATUS(response.has_recovery_probe_addr(), K_NOT_SUPPORTED,
                             "Worker handshake has no dedicated URMA WRITE recovery probe address");
    constexpr uint64_t probeSize = 1;
    uint64_t segmentAddress = 0;
    uint64_t segmentSize = 0;
    uint64_t dataAddress = 0;
    RETURN_IF_NOT_OK(UrmaManager::Instance().GetRecoveryProbeSourceInfo(segmentAddress, segmentSize, dataAddress));
    std::vector<uint64_t> eventKeys;
    RETURN_IF_NOT_OK(UrmaManager::Instance().UrmaWritePayload(
        response.recovery_probe_addr(), segmentAddress, segmentSize, dataAddress, 0, probeSize, 0, INVALID_CHIP_ID,
        INVALID_CHIP_ID, false, eventKeys, nullptr, failure));
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(500);
    auto remainingTime = [deadline]() {
        const auto remaining =
            std::chrono::duration_cast<std::chrono::milliseconds>(deadline - std::chrono::steady_clock::now());
        return std::max<int64_t>(0, remaining.count());
    };
    auto preserveError = [](Status &status) { return status; };
    RETURN_IF_NOT_OK(WaitFastTransportEventWithFailure(eventKeys, remainingTime, preserveError, failure));
    INJECT_POINT("DataPlaneManager.ProbeUbDataPlane.AfterCompletion");
    INJECT_POINT("FastTransportManager.ProbeUbDataPlane.AfterCompletion");
    return Status::OK();
#else
    (void)response;
    (void)failure;
    return Status(K_NOT_SUPPORTED, "URMA recovery probe is unavailable in this build");
#endif
}

Status RemoveRemoteFastTransportNode(const HostPort &remoteAddress)
{
    (void)remoteAddress;
#ifdef USE_URMA
    if (UrmaManager::IsUrmaEnabled()) {
        RETURN_IF_NOT_OK(UrmaManager::Instance().RemoveRemoteDevice(remoteAddress.ToString()));
    }
#endif

#ifdef USE_RDMA
    if (UcpManager::IsUcpEnabled()) {
        RETURN_IF_NOT_OK(UcpManager::Instance().RemoveEndpoint(remoteAddress));
    }
#endif
    return Status::OK();
}

Status RemoveRemoteFastTransportClient(const ClientKey &clientId)
{
    (void)clientId;
#ifdef USE_URMA
    if (UrmaManager::IsUrmaEnabled()) {
        RETURN_IF_NOT_OK(UrmaManager::Instance().RemoveRemoteClient(clientId));
    }
#endif
    return Status::OK();
}

void GetSegmentInfoFromShmUnit(std::shared_ptr<ShmUnit> shmUnit, uint64_t memoryAddress, uint64_t &segAddress,
                               uint64_t &segSize)
{
    // If we registered the whole arena to RDMA device,
    // then the segment address is the arena address,
    // and the segment size would be the mmaped size.
    // Otherwise the segment is for per object memory.
    bool is_register_whole_arena = FLAGS_urma_register_whole_arena;

#if defined(USE_URMA)
    is_register_whole_arena = UrmaManager::IsRegisterWholeArenaEnabled();
#elif defined(USE_RDMA)
    is_register_whole_arena = UcpManager::IsRegisterWholeArenaEnabled();
#endif
    if (is_register_whole_arena) {
        segAddress = memoryAddress - shmUnit->GetOffset();
        segSize = shmUnit->GetMmapSize();
    } else {
        segAddress = memoryAddress;
        segSize = shmUnit->GetSize();
    }
}

Status UrmaWritePayload(const UrmaRemoteAddrPb &urmaInfo, const uint64_t &localSegAddress, const uint64_t &localSegSize,
                        const uint64_t &localObjectAddress, const uint64_t &readOffset, const uint64_t &readSize,
                        const uint64_t &metaDataSize, uint8_t srcChipId, uint8_t dstChipId, bool blocking,
                        std::vector<uint64_t> &eventKeys, std::shared_ptr<EventWaiter> waiter,
                        UrmaWriteFailure *failure, std::optional<UrmaLateCompletionContext> lateCompletionContext,
                        std::shared_ptr<void> localBufferOwner)
{
    (void)urmaInfo;
    (void)localSegAddress;
    (void)localSegSize;
    (void)localObjectAddress;
    (void)readOffset;
    (void)readSize;
    (void)metaDataSize;
    (void)srcChipId;
    (void)dstChipId;
    (void)blocking;
    (void)eventKeys;
    (void)waiter;
    (void)lateCompletionContext;
    (void)localBufferOwner;
    if (failure != nullptr) {
        *failure = {};
    }
#ifdef USE_URMA
    return UrmaManager::Instance().UrmaWritePayload(
        urmaInfo, localSegAddress, localSegSize, localObjectAddress, readOffset, readSize, metaDataSize, srcChipId,
        dstChipId, blocking, eventKeys, waiter, failure, std::move(lateCompletionContext),
        std::move(localBufferOwner));
#else
    RETURN_STATUS(K_NOT_SUPPORTED, "URMA write is unavailable in this build");
#endif
}

Status AcquireUrmaSendLane(const UrmaRemoteAddrPb &urmaInfo, std::shared_ptr<UrmaSendLaneLease> &laneLease)
{
    (void)urmaInfo;
    laneLease.reset();
#ifdef USE_URMA
    RETURN_IF_NOT_OK(UrmaManager::Instance().AcquireSendLane(urmaInfo, laneLease));
#endif
    return Status::OK();
}

Status SealUrmaSendLaneLease(const std::shared_ptr<UrmaSendLaneLease> &laneLease)
{
    (void)laneLease;
#ifdef USE_URMA
    RETURN_IF_NOT_OK(UrmaManager::Instance().SealSendLaneLease(laneLease));
#endif
    return Status::OK();
}

Status UrmaWritePayloadWithLane(const UrmaRemoteAddrPb &urmaInfo, const uint64_t &localSegAddress,
                                const uint64_t &localSegSize, const uint64_t &localObjectAddress,
                                const uint64_t &readOffset, const uint64_t &readSize, const uint64_t &metaDataSize,
                                uint8_t srcChipId, uint8_t dstChipId, bool blocking, std::vector<uint64_t> &eventKeys,
                                const std::shared_ptr<UrmaSendLaneLease> &laneLease,
                                std::shared_ptr<EventWaiter> waiter, UrmaWriteFailure *failure,
                                std::optional<UrmaLateCompletionContext> lateCompletionContext,
                                std::shared_ptr<void> localBufferOwner)
{
    (void)urmaInfo;
    (void)localSegAddress;
    (void)localSegSize;
    (void)localObjectAddress;
    (void)readOffset;
    (void)readSize;
    (void)metaDataSize;
    (void)srcChipId;
    (void)dstChipId;
    (void)blocking;
    (void)eventKeys;
    (void)laneLease;
    (void)waiter;
    (void)lateCompletionContext;
    (void)localBufferOwner;
    if (failure != nullptr) {
        *failure = {};
    }
#ifdef USE_URMA
    RETURN_IF_NOT_OK(UrmaManager::Instance().UrmaWritePayloadWithLane(
        urmaInfo, localSegAddress, localSegSize, localObjectAddress, readOffset, readSize, metaDataSize, srcChipId,
        dstChipId, blocking, eventKeys, laneLease, waiter, failure, std::move(lateCompletionContext),
        std::move(localBufferOwner)));
#endif
    return Status::OK();
}

#ifdef USE_URMA
namespace {
urma_read::PipelineWorkers *ReadIssuers()
{
    static const auto cpus = GetStringFromEnv("DS_NATIVE_READ_PIPELINE_CPUS", "");
    static const auto submitters = GetUint32FromEnv("DS_NATIVE_READ_SUBMITTERS", 1);
    static const auto teams = urma_read::PipelineWorkers::TeamCount(std::getenv("DS_NATIVE_READ_PIPELINE_TEAMS"));
    static const auto spin = GetStringFromEnv("DS_NATIVE_READ_PIPELINE_SPIN_US", "32");
    static const auto poll = GetStringFromEnv("DS_URMA_POLL_CPUS", "");
    static urma_read::IssuerPool pool;
    return pool.Get(cpus.c_str(), submitters, spin.c_str(), poll.c_str(), teams);
}
}  // namespace
#endif

bool PrepareNativeReadIssuers()
{
#ifdef USE_URMA
    // Create issuer threads on the controller, before ReadLane narrows its private affinity.
    if (std::getenv("DS_NATIVE_READ_PIPELINE_CPUS")) {
        return GetUint32FromEnv("DS_NATIVE_READ_SQ_PIPELINE", 0) == 1 && ReadIssuers() != nullptr;
    }
#endif
    return true;
}

Status CheckNativeReadImports(const std::vector<NativeReadSpan> &spans)
{
#ifdef USE_URMA
    CHECK_FAIL_RETURN_STATUS(!spans.empty() && IsUrmaEnabled(), K_NOT_SUPPORTED, "Native READ needs a UB endpoint");
    const auto &remote = spans.front().remote.request_address();
    urma_read::Endpoint peer{ HostPort(remote.host(), remote.port()).ToString(), spans.front().instanceId, 0, 0 };
    std::vector<urma_read::Piece> segments;
    std::unordered_set<uint64_t> seen;
    for (const auto &span : spans) {
        const auto &addr = span.remote.request_address();
        CHECK_FAIL_RETURN_STATUS(addr.host() == remote.host() && addr.port() == remote.port()
                                     && peer.instanceId == span.instanceId && span.remote.seg_va(),
                                 K_INVALID, "Mixed READ instances in grant batch");
        if (seen.insert(span.remote.seg_va()).second) {
            segments.push_back({ span.remote.seg_va(), 0, 0, 0 });
        }
    }
    auto &manager = UrmaManager::Instance();
    const auto count = manager.PackedRailCount();
    CHECK_FAIL_RETURN_STATUS(count && count <= MAX_PACKED_RAILS, K_NOT_SUPPORTED, "Invalid READ rail count");
    for (size_t rail = 0; rail < count; ++rail) {
        RETURN_IF_NOT_OK(manager.PackedRail(rail).CheckNativeReadSegments(peer, segments, 0));
    }
    return Status::OK();
#else
    (void)spans;
    RETURN_STATUS(K_NOT_SUPPORTED, "Native READ requires URMA");
#endif
}

Status UrmaReadRanges(const std::vector<NativeReadSpan> &spans, uint64_t localBase, uint64_t localSize,
                      uint64_t destination, uint64_t capacity, NativeReadStats &stats,
                      const std::function<int64_t()> &remainingMs, bool c4Planes)
{
    stats = {};
#ifdef USE_URMA
    static const auto scopeEnabled = GetUint32FromEnv("DS_NATIVE_READ_SCOPE", 0);
    std::optional<urma_read::ReadScope> scope;
    if (scopeEnabled) {
        scope.emplace().begin = urma_read::TraceNowNs();
    }
    CHECK_FAIL_RETURN_STATUS(IsUrmaEnabled(), K_NOT_SUPPORTED, "Native READ requires URMA");
    if (HasClientTransportPolicy()) {
        RETURN_IF_NOT_OK(CheckClientLocalUbPortHealth());
    }
    CHECK_FAIL_RETURN_STATUS(!spans.empty() && remainingMs && localBase && localSize <= UINT64_MAX - localBase
                                 && destination >= localBase && destination - localBase < localSize
                                 && capacity <= localSize - (destination - localBase),
                             K_INVALID, "Invalid native READ window");
    auto &manager = UrmaManager::Instance();
    const auto count = manager.PackedRailCount();
    CHECK_FAIL_RETURN_STATUS(count && count <= MAX_PACKED_RAILS, K_NOT_SUPPORTED, "Invalid READ rail count");
    uint64_t limit = UINT32_MAX;
    for (size_t i = 0; i < count; ++i) {
        limit = std::min(limit, manager.PackedRail(i).MaxNativeReadBytes());
    }
    const auto &peer = spans.front().remote.request_address();
    CHECK_FAIL_RETURN_STATUS(!peer.host().empty() && peer.port() && limit, K_INVALID, "Invalid native READ peer");
    urma_read::Endpoint endpoint{ HostPort(peer.host(), peer.port()).ToString(), spans.front().instanceId,
                                    localBase, localSize };
    static const auto chainLimit = GetUint32FromEnv("DS_NATIVE_READ_CHAIN", urma_read::CHAIN);
    static const auto policy = [] {
        urma_read::QueuePolicy result;
        if (!result.Parse(std::getenv("DS_NATIVE_READ_SQ_WR_LIMIT"),
                          std::getenv("DS_NATIVE_READ_SERIAL_MAX_PIECES"))) {
            result.limit = UINT32_MAX;
        }
        return result;
    }();
    CHECK_FAIL_RETURN_STATUS(policy.limit <= urma_read::MAX_WR, K_INVALID,
                             "Invalid DS_NATIVE_READ_SQ_WR_LIMIT or DS_NATIVE_READ_SERIAL_MAX_PIECES");
    const auto chain = policy.Chain(chainLimit);
    static const auto adaptive = GetUint32FromEnv("DS_NATIVE_READ_AUTO", 0);
    static const auto depth = GetUint32FromEnv("DS_NATIVE_READ_PIPELINE", adaptive ? urma_read::DEFAULT_PIPELINE : 1);
    static const auto jetties = GetUint32FromEnv("DS_NATIVE_READ_JETTIES", 0);
    static const auto submitters = GetUint32FromEnv("DS_NATIVE_READ_SUBMITTERS", 1);
    static const auto alignRows = GetUint32FromEnv("DS_NATIVE_READ_ALIGN_ROWS", 0);
    static const auto wrBudget = GetUint32FromEnv("DS_NATIVE_READ_WR_BUDGET", 0);
    static const auto fairShare = GetUint32FromEnv("DS_NATIVE_READ_FAIR_SHARE", 0);
    CHECK_FAIL_RETURN_STATUS(fairShare <= 1, K_INVALID, "Invalid DS_NATIVE_READ_FAIR_SHARE");
    CHECK_FAIL_RETURN_STATUS(alignRows <= 1 && wrBudget <= MAX_PACKED_RAILS * urma_read::MAX_PIPELINE * urma_read::MAX_CHAIN,
                             K_INVALID, "Invalid READ row alignment or per-call WR budget");
    static const auto postBurst = GetUint32FromEnv("DS_NATIVE_READ_POST_BURST", 1);
    CHECK_FAIL_RETURN_STATUS(postBurst && postBurst <= urma_read::MAX_POST_BURST
                                 && (postBurst == 1 || submitters > 1),
                             K_INVALID, "Native post burst requires parallel submitters and 1..8 chains");
    static const auto pipeline = GetUint32FromEnv("DS_NATIVE_READ_SQ_PIPELINE", 0);
    static const auto sqRing = GetUint32FromEnv("DS_NATIVE_READ_SQ_RING", 0);
    static const auto ringPull = GetUint32FromEnv("DS_NATIVE_READ_RING_PULL", 0);
    static const auto crossRail = GetUint32FromEnv("DS_NATIVE_READ_RAIL_PARALLEL", 0);
    CHECK_FAIL_RETURN_STATUS(crossRail <= 1 && (!crossRail || (count > 1 && jetties)), K_INVALID,
                             "Parallel rails require explicit devices and Jetty configuration");
    CHECK_FAIL_RETURN_STATUS(submitters && submitters <= urma_read::MAX_READ_JETTIES
                                 && (submitters == 1 || jetties >= submitters || (crossRail && count >= submitters)
                                     || (crossRail && pipeline && count * jetties >= submitters)),
                             K_INVALID, "Native READ submitters exceed configured Jettys");
    static const auto jettyAuto = GetUint32FromEnv("DS_NATIVE_READ_JETTY_AUTO", 1);
    static const auto runTarget = GetUint32FromEnv("DS_NATIVE_READ_JETTY_RUNS", 64);
    static const auto byteTarget = GetUint32FromEnv("DS_NATIVE_READ_JETTY_BYTES", 32768);
    CHECK_FAIL_RETURN_STATUS(jetties <= urma_read::MAX_READ_JETTIES && jettyAuto <= 1
                                 && runTarget && byteTarget, K_INVALID, "Invalid native READ queue configuration");
    static const auto readyFirst = GetUint32FromEnv("DS_NATIVE_READ_READY_FIRST", 0);
    static const auto refill = GetUint32FromEnv("DS_NATIVE_READ_REFILL", 1);
    static const auto groupWait = GetUint32FromEnv("DS_NATIVE_READ_GROUP_WAIT", 1);
    static const auto lazyWake = GetUint32FromEnv("DS_NATIVE_READ_LAZY_WAKE", 0);
    static const auto wrTemplate = GetUint32FromEnv("DS_NATIVE_READ_WR_TEMPLATE", 0);
    CHECK_FAIL_RETURN_STATUS(wrTemplate <= 1, K_INVALID, "Invalid DS_NATIVE_READ_WR_TEMPLATE");
    static const auto reapBurst = GetUint32FromEnv("DS_NATIVE_READ_REAP_BURST", 1);
    static const auto issuerLimit = GetUint32FromEnv("DS_NATIVE_READ_ISSUER_LIMIT", 0);
    static const auto issuerMin = GetUint32FromEnv("DS_NATIVE_READ_ISSUER_MIN_PIECES", 1024);
    CHECK_FAIL_RETURN_STATUS(lazyWake <= groupWait && reapBurst && reapBurst <= urma_read::MAX_PIPELINE
                                 && (reapBurst == 1 || readyFirst) && issuerLimit <= urma_read::MAX_PIPELINE
                                 && issuerMin && issuerMin <= urma_read::MAX_WR,
                             K_INVALID, "Invalid native READ issuer or completion configuration");
    static const auto dstSge = GetUint32FromEnv("DS_NATIVE_READ_DST_SGE", 1);
    static const auto requireRegistered = GetUint32FromEnv("DS_NATIVE_READ_REQUIRE_REGISTERED", 0);
    CHECK_FAIL_RETURN_STATUS(depth && depth <= urma_read::MAX_PIPELINE && groupWait <= 1 && refill <= 1 && dstSge
                                 && dstSge <= urma_read::MAX_DST_SGE && requireRegistered <= 1 && adaptive <= 1
                                 && readyFirst <= 1 && (!readyFirst || (groupWait && refill)),
                             K_INVALID, "Invalid native READ configuration");
    endpoint.trace = UrmaManager::TraceNativeReads();
    static const auto minPieces = GetUint32FromEnv("DS_NATIVE_READ_SQ_MIN_PIECES", 0);
    static const auto queueStats = GetUint32FromEnv("DS_NATIVE_READ_QUEUE_STATS", 0);
    CHECK_FAIL_RETURN_STATUS(scopeEnabled <= 1 && (!scopeEnabled || queueStats), K_INVALID,
                             "READ timing requires DS_NATIVE_READ_QUEUE_STATS=1");
    endpoint.scope = scopeEnabled != 0;
    endpoint.queueStats = queueStats != 0;
    CHECK_FAIL_RETURN_STATUS(sqRing <= pipeline && (!ringPull || (sqRing && ringPull <= 64)), K_INVALID,
                             "READ SQ ring requires independent pipelines; ring pull needs 1..64 chains");
    CHECK_FAIL_RETURN_STATUS(queueStats <= 1 && (!queueStats || endpoint.trace), K_INVALID,
                             "READ queue statistics require DS_NATIVE_READ_TRACE=1");
    CHECK_FAIL_RETURN_STATUS(pipeline <= 1 && (!pipeline || (minPieces <= urma_read::MAX_WR
                                 && submitters > 1 && (!crossRail || submitters >= count)
                                 && !adaptive && !jettyAuto && !fairShare && readyFirst && refill && groupWait
                                 && postBurst == 1)),
                             K_INVALID, "READ SQ pipeline requires fixed multi-SQ posters and ready-first refill");
    static const auto callerSqs = [] {
        uint32_t width = 0;
        return urma_read::Option(std::getenv("DS_NATIVE_READ_CALLER_SQS"), urma_read::MAX_READ_JETTIES, width)
                   ? width : UINT32_MAX;
    }();
    CHECK_FAIL_RETURN_STATUS(!callerSqs || (pipeline && !sqRing && !policy.serialMax && callerSqs <= jetties
                                            && jetties % callerSqs == 0),
                             K_INVALID, "Caller SQ width must divide fixed Jetties; disable SQ ring and serial limit");
    static const auto flightEdges = GetUint32FromEnv("DS_NATIVE_READ_FLIGHT_EDGES", 0);
    CHECK_FAIL_RETURN_STATUS(flightEdges <= queueStats, K_INVALID, "Flight edges require queue statistics");
    if (endpoint.trace) {
        stats.trace = std::make_shared<urma_read::BatchTrace>();
    }
    endpoint.groupWait = groupWait != 0;
    endpoint.lazyWake = lazyWake != 0;
    endpoint.wrTemplate = wrTemplate != 0;
    endpoint.requireRegistered = requireRegistered != 0;
    CHECK_FAIL_RETURN_STATUS(!c4Planes || dstSge >= 2, K_NOT_SUPPORTED, "C4 planes require two destination SGEs");
    endpoint.dstSgeLimit = dstSge;
    static const auto threshold = GetUint64FromEnv("DS_NATIVE_READ_STRIPE_BYTES", urma_read::STRIPE_THRESHOLD);
    CHECK_FAIL_RETURN_STATUS(chainLimit && chainLimit <= urma_read::MAX_CHAIN, K_INVALID,
                             "DS_NATIVE_READ_CHAIN must be in [1,128]");
    static urma_read::RailCursor nextRail;
    urma_read::ReadPressure pressure(adaptive || (jetties > 1 && jettyAuto));
    if (scope) {
        scope->plan = urma_read::TraceNowNs();
    }
    static const auto fused = GetUint32FromEnv("DS_NATIVE_READ_FUSED_PLAN", 0);
    CHECK_FAIL_RETURN_STATUS(fused <= 2, K_INVALID, "Invalid DS_NATIVE_READ_FUSED_PLAN");
    const bool useFused = fused == 1 || (fused == 2 && !c4Planes && urma_read::PreferFusedPlan(spans));
    urma_read::Plan plan;
    urma_read::ReadVectorCache<urma_read::Piece, MAX_PACKED_RAILS> scratch(plan.rails.data());
    CHECK_FAIL_RETURN_STATUS(urma_read::Build(spans, destination, capacity, static_cast<uint32_t>(limit), count,
                                               nextRail.Next(count), plan, threshold, adaptive ? pressure.Active() : 0,
                                               c4Planes, alignRows != 0, useFused),
                             K_INVALID, "Invalid native READ ranges or mixed peer instances");
    size_t boundedDepth = plan.BoundedDepth(chain, depth, wrBudget);
    CHECK_FAIL_RETURN_STATUS(boundedDepth, K_INVALID, "WR budget must cover one chain per active rail");
    stats.issuerWrBudget = wrBudget;
    stats.issuerSubmitters = submitters;
    stats.issuerRailParallel = crossRail;
    plan.submitters = submitters;
    plan.parallelRails = crossRail;
    plan.postBurst = postBurst;
    plan.reapBurst = reapBurst;
    plan.sqRing = sqRing != 0;
    plan.ringPull = ringPull;
    if (jetties) {
        static urma_read::RailCursor nextQueue;
        plan.Schedule(jetties, chain, boundedDepth, jettyAuto ? pressure.Active() : 1, jettyAuto ? runTarget : 0,
                      jettyAuto ? byteTarget : 0, nextQueue.Next(jetties));
    }
    const bool serial = policy.Apply(plan);
    if (fairShare) {
        for (size_t rail = 0; rail < count; ++rail) {
            if (!plan.rails[rail].empty()) {
                const auto width = plan.widths[rail] ? plan.widths[rail] : chain;
                plan.railCapacity[rail] = manager.PackedRail(rail).NativeReadChains(width);
            }
        }
    }
    if (scope) {
        scope->validate = urma_read::TraceNowNs();
    }
    std::optional<urma_read::IssuerQueue::Permit> permit;
    if (issuerLimit && plan.PieceCount() >= issuerMin) {
        static urma_read::IssuerQueue issuers(issuerLimit);
        permit.emplace(issuers, remainingMs(), stats);
        CHECK_FAIL_RETURN_STATUS(permit->Admitted(), K_URMA_WAIT_TIMEOUT, "Native READ issuer admission timed out");
    }
    // A missing import must be detected before posting any other chain. Only zero-WR failures can refresh.
    static const auto batchPin = GetUint32FromEnv("DS_NATIVE_READ_BATCH_PIN", 0);
    static const auto pinMinimum = GetUint32FromEnv("DS_NATIVE_READ_BATCH_PIN_MIN", 256);
    CHECK_FAIL_RETURN_STATUS(batchPin <= 1 && pinMinimum <= urma_read::MAX_WR, K_INVALID, "Invalid READ pin policy");
    std::optional<std::array<UrmaManager::NativeReadBatch, MAX_PACKED_RAILS>> pins;
    size_t pinnedSources = 0;
    if (batchPin && plan.PieceCount() >= pinMinimum) {
        pins.emplace();
        for (size_t rail = 0; rail < count; ++rail) {
            const auto &list = plan.rails[rail];
            if (!list.empty()) {
                auto &pin = (*pins)[rail];
                RETURN_IF_NOT_OK(manager.PackedRail(rail).PinNativeRead(endpoint, list, !plan.multipleSegments, pin));
                pinnedSources += pin.PinnedSources();
            }
        }
    } else if ((plan.multipleSegments && (plan.longest > chain || jetties > 1)) || plan.fanout > 1 || submitters > 1) {
        bool first = submitters == 1;
        for (size_t rail = 0; rail < count; ++rail) {
            const auto &list = plan.rails[rail];
            if (list.empty()) {
                continue;
            }
            const size_t begin = first ? (plan.widths[rail] ? plan.widths[rail] : chain) : 0;
            first = false;
            if (begin < list.size()) {
                // A uniform segment needs one import check per rail, including the first multi-poster chain.
                const auto check = plan.fusedChecks && !plan.multipleSegments ? list.size() - 1 : begin;
                RETURN_IF_NOT_OK(manager.PackedRail(rail).CheckNativeReadSegments(endpoint, list, check));
            }
        }
    }
    if (scope) {
        scope->launch = urma_read::TraceNowNs();
    }
    auto postOne = [&](NativeReadStats &part, const std::function<int64_t()> &left, size_t rail,
                       const urma_read::Piece *pieces, size_t size, urma_read::Submitted &submitted) {
        CHECK_FAIL_RETURN_STATUS(left() > 0, K_URMA_WAIT_TIMEOUT, "Native READ deadline before post");
        const auto start = std::chrono::steady_clock::now();
        const auto cpuStart = part.trace ? urma_read::ThreadTimeNs() : 0;
        auto &issuer = manager.PackedRail(rail);
        part.eventModeMask |= issuer.NativeEventModeMask();
        auto rc = issuer.PostNativeReads(endpoint, pieces, size, submitted, part.posts, pins ? &(*pins)[rail] : nullptr);
        if (part.trace && submitted.blockedCredits && !submitted.count) {
            part.trace->creditRetryNs += std::chrono::duration_cast<std::chrono::nanoseconds>(
                std::chrono::steady_clock::now() - start).count();
            part.trace->creditRetryCpuNs += urma_read::ThreadElapsedNs(cpuStart);
        }
        if (part.trace) {
            part.trace->postCpuNs += urma_read::ThreadElapsedNs(cpuStart);
        }
        part.postNs += std::chrono::duration_cast<std::chrono::nanoseconds>(
            std::chrono::steady_clock::now() - start).count();
        return rc;
    };
    auto waitOne = [&](NativeReadStats &part, const std::function<int64_t()> &left, size_t rail,
                       const urma_read::Submitted &submitted, uint64_t &completed) {
        const auto start = std::chrono::steady_clock::now();
        const auto cpuStart = part.trace ? urma_read::ThreadTimeNs() : 0;
        auto rc = manager.PackedRail(rail).WaitNativeReads(submitted, left, completed);
        if (endpoint.lazyWake && submitted.group) {
            ++part.lazyWakeGroups;
            part.lazyWaits += submitted.group->Armed();
        }
        const auto end = std::chrono::steady_clock::now();
        if (part.trace) {
            part.trace->waitCpuNs += urma_read::ThreadElapsedNs(cpuStart);
        }
        part.waitNs += std::chrono::duration_cast<std::chrono::nanoseconds>(end - start).count();
        if (submitted.trace && rc.IsOk()) {
            if (queueStats) {
                const auto returned = std::chrono::duration_cast<std::chrono::nanoseconds>(end.time_since_epoch()).count();
                submitted.trace->scope.selected =
                    std::chrono::duration_cast<std::chrono::nanoseconds>(start.time_since_epoch()).count();
                submitted.trace->scope.notify = submitted.trace->notify;
                part.trace->queues.Record(*submitted.trace, returned, rail, submitted.jettyId, submitted.count);
            }
            part.trace->Observe(*submitted.trace,
                std::chrono::duration_cast<std::chrono::nanoseconds>(start.time_since_epoch()).count(),
                std::chrono::duration_cast<std::chrono::nanoseconds>(end.time_since_epoch()).count());
        }
        return rc;
    };
    auto post = [&](size_t rail, const urma_read::Piece *pieces, size_t size, urma_read::Submitted &submitted) {
        return postOne(stats, remainingMs, rail, pieces, size, submitted);
    };
    auto wait = [&](size_t rail, const urma_read::Submitted &submitted, uint64_t &completed) {
        return waitOne(stats, remainingMs, rail, submitted, completed);
    };
    auto ready = [](const urma_read::Submitted &work) { return work.group && work.group->Ready(); };
    auto parallel = [&](size_t, urma_read::PostTask<Status> *tasks, size_t n) {
        for (size_t i = 0; i < n; ++i) {
            stats.eventModeMask |= manager.PackedRail(tasks[i].rail).NativeEventModeMask();
        }
        urma_read::SubmitParallel(tasks, n, submitters, remainingMs(), stats, [&](auto &task) {
            return manager.PackedRail(task.rail).PostNativeReads(endpoint, task.pieces, task.count, *task.out,
                                                                task.posts, pins ? &(*pins)[task.rail] : nullptr);
        });
    };
    urma_read::ReadShares::Limits capacities{};
    if (pipeline && plan.submitters > 1) {
        for (size_t r = 0; r < count; ++r) {
            if (plan.widths[r]) {
                capacities[r] = manager.PackedRail(r).NativeReadChains(plan.widths[r]);
            }
        }
    }
    std::optional<urma_read::CallerWindow> direct;
    if (callerSqs) {
        if (urma_read::CallerWindow::Eligible(plan, callerSqs, minPieces)) {
            alignas(128) static std::atomic<uint64_t> loads{ 0 };
            direct.emplace(loads, plan, callerSqs, stats);
            plan.lanes[0] = std::min(plan.lanes[0], capacities[0]);
            stats.callerSqLanes = plan.lanes[0];
        } else {
            stats.callerSqFallbacks = 1;
        }
    }
    const auto cfg = pipeline && !direct
                         ? urma_read::PipelineConfig::Select(plan, boundedDepth, minPieces, &capacities)
                         : urma_read::PipelineConfig{};
    const bool independent = cfg.posters > 1;
    if (pipeline) {
        if (direct) {
            LOG_EVERY_N(INFO, 128) << "[URMA_NATIVE_READ_CALLER_SQ] requested=" << callerSqs
                                   << " lanes=" << plan.lanes[0] << " base=" << plan.laneBase
                                   << " shared=" << stats.callerSqShared << " pieces=" << plan.PieceCount();
        } else if (independent) {
            LOG_EVERY_N(INFO, 128) << "[URMA_NATIVE_READ_SQ_PIPELINE] active=1 posters=" << cfg.posters
                                   << " jetties=" << cfg.lanes << " depth=" << cfg.depth
                                   << " pieces=" << plan.PieceCount() << " min_pieces=" << minPieces
                                   << " rails=" << cfg.rails << " routes=" << cfg.Routes();
        } else {
            LOG_EVERY_N(INFO, 128) << "[URMA_NATIVE_READ_SQ_PIPELINE] active=0 pieces=" << plan.PieceCount()
                                   << " min_pieces=" << minPieces << " fanout=" << plan.fanout;
        }
    }
    static const bool pinned = std::getenv("DS_NATIVE_READ_PIPELINE_CPUS") != nullptr;
    static const auto teams = urma_read::PipelineWorkers::TeamCount(std::getenv("DS_NATIVE_READ_PIPELINE_TEAMS"));
    CHECK_FAIL_RETURN_STATUS(teams && (teams == 1 || pinned)
                                 && teams * submitters <= urma_read::PipelineWorkers::MAX_THREADS,
                             K_INVALID, "Invalid READ team count, thread budget or missing pipeline CPU list");
    urma_read::PipelineWorkers *team = nullptr;
    urma_read::PipelineWorkers *configured = nullptr;
    if (pinned && !direct) {
        CHECK_FAIL_RETURN_STATUS(pipeline && (count == 1 || crossRail), K_INVALID,
                                 "Pinned issuers require independent READ pipelines");
        configured = ReadIssuers();
        CHECK_FAIL_RETURN_STATUS(configured, K_INVALID, "Invalid READ issuer CPUs or pinning failed");
        bool stable = independent && cfg.posters == submitters && cfg.rails == count;
        for (size_t rank = 0; stable && rank < cfg.posters; ++rank) {
            stable = cfg.routes[rank].rail == rank % count;
        }
        if (stable) {
            team = configured;
        }
    }
    bool dedicated = false;
    auto launch = [&](size_t n, auto work) {
        dedicated = urma_read::LaunchPipelines(n, submitters, remainingMs(), work, team);
    };
    if (scope) {
        scope->run = urma_read::TraceNowNs();
    }
    const size_t runDepth = direct ? plan.lanes[0] : boundedDepth;
    auto rc = independent ? urma_read::RunPipelines<Status>(plan, cfg, stats, launch, postOne, waitOne, +ready)
                          : urma_read::Execute<Status>(plan, stats, post, wait, chain, runDepth, refill != 0,
                                                       readyFirst ? +ready : nullptr, parallel);
    if (direct) {
        direct.reset();
        stats.pipelineCap = static_cast<uint32_t>(boundedDepth);
        stats.peakPosters = stats.posts != 0;
    }
    // Release the per-key reader pins before diagnostics or a possible retry.
    pins.reset();
    if (scope) {
        scope->report = urma_read::TraceNowNs();
    }
    if (batchPin && (endpoint.trace || pinnedSources)) {
        LOG_EVERY_N(INFO, 128) << "[URMA_NATIVE_READ_BATCH_PIN] active=" << (pinnedSources != 0)
                               << " rails=" << plan.fanout << " sources=" << pinnedSources
                               << " pieces=" << plan.PieceCount() << " posts=" << stats.posts;
    }
    if (configured) {
        stats.issuerTeamBatches = 1;
        stats.issuerTeamDedicated = dedicated;
        stats.issuerTeamBusy = team && !dedicated;
    }
    if (ringPull && endpoint.trace) {
        LOG(INFO) << "[URMA_NATIVE_READ_RING_PULL] chains=" << ringPull << " pulls=" << stats.sqRingPulls
                  << " pieces=" << stats.sqRingPullPieces << " rank_min_wr=" << stats.rankMinWr
                  << " rank_max_wr=" << stats.rankMaxWr;
    }
    if (configured && (teams > 1 || scope || endpoint.trace)) {
        const auto totals = configured->Record(team != nullptr, dedicated);
        if (scope || endpoint.trace || totals.Calls() % 128 == 1) {
            LOG(INFO) << "[URMA_NATIVE_READ_TEAM_POOL] teams=" << teams << " ranks=" << submitters
                      << " calls=" << totals.Calls() << " dedicated=" << totals.dedicated
                      << " busy=" << totals.busy << " ineligible=" << totals.ineligible
                      << " team_join=" << configured->Joined();
        }
    }
    if (configured && !dedicated) {
        LOG_EVERY_N(INFO, 128) << "[URMA_NATIVE_READ_TEAM] dedicated=0 eligible=" << (team != nullptr)
                               << " posters=" << cfg.posters;
    }
    stats.chainLimit = chainLimit;
    if (rc.IsOk() && (endpoint.trace || policy.limit || policy.serialMax)) {
        static thread_local uint32_t sampled = 0;
        constexpr size_t interval = 128;
        if (endpoint.trace || sampled++ % interval == 0) {
            std::ostringstream msg;
            msg << "[URMA_NATIVE_READ_SQ_LIMIT] limit=" << policy.limit << " serial_max=" << policy.serialMax
                << " serial=" << serial << " pieces=" << plan.PieceCount() << " width=" << stats.minChain
                << " depth=" << stats.selectedDepth << " lanes=" << stats.selectedJetties
                << " peak=" << stats.peakSqWrs;
            if (endpoint.trace) {
                urma_read::RowAlignment alignment;
                alignment.Observe(plan);
                msg << " row_wrs=" << alignment.rows << " aligned64=" << alignment.aligned64
                    << " aligned1024=" << alignment.aligned1024 << " cross64k=" << alignment.cross64k;
            }
            LOG(INFO) << msg.str();
        }
    }
    if (queueStats && rc.IsOk()) {
        static std::atomic<uint64_t> nextBatch{ 0 };
        const auto batch = nextBatch.fetch_add(1, std::memory_order_relaxed);
        auto &capture = stats.trace->queues;
        LOG(INFO) << "[URMA_NATIVE_READ_ROUTES] batch=" << batch << " contexts=" << count
                  << " posters=" << (plan.callerWindow ? 1 : cfg.posters)
                  << " routes=" << (plan.callerWindow ? "0" : cfg.Routes()) << " pinned=" << (configured != nullptr)
                  << " dedicated=" << dedicated << " peak_posters=" << stats.peakPosters
                  << " wrs=" << stats.wrs << " posts=" << stats.posts << " peak_wr=" << stats.peakOutstandingWrs;
        if (capture.samples.size() == stats.posts) {
            if (flightEdges) {
                size_t sequence = 0;
                for (const auto &sample : capture.samples) {
                    std::ostringstream edge;
                    edge << "[URMA_NATIVE_READ_CHAIN_EDGE] batch=" << batch << " seq=" << sequence++
                         << " rail=" << sample.rail
                         << " jetty=" << sample.jetty << " shard=" << sample.shard << " start=" << sample.begin
                         << " finish=" << sample.end << " returned=" << sample.returned << " wrs=" << sample.wrs
                         << " groups=";
                    for (const auto &group : sample.groups) {
                        edge << group.observed << '/' << group.wrs << ',';
                    }
                    LOG(INFO) << edge.str();
                }
            }
            capture.Summarize([&](uint32_t rail, uint32_t id, const auto &q, uint64_t head, uint64_t tail) {
                LOG(INFO) << "[URMA_NATIVE_READ_QUEUE] batch=" << batch << " pipeline=" << independent
                          << " rail=" << rail << " jetty=" << id << " shard=" << q.shard
                          << " posts=" << q.posts << " wrs=" << q.wrs
                          << " window_ns=" << q.window << " held_wr_ns=" << q.held << " cqe_lo_wr_ns=" << q.low
                          << " cqe_hi_wr_ns=" << q.high << " gap_ns=" << q.gapNs << " max_gap_ns=" << q.maxGap
                          << " gaps=" << q.gaps << " head_ns=" << head << " tail_ns=" << tail;
                if (q.flight.valid) {
                    const auto &f = q.flight;
                    LOG(INFO) << "[URMA_NATIVE_READ_FLIGHT] batch=" << batch << " rail=" << rail << " jetty=" << id
                              << " ring=" << (independent && plan.sqRing) << " posts=" << q.posts << " wrs=" << q.wrs
                              << " window_ns=" << q.window << " peak_lo_wr=" << f.lo.peak
                              << " peak_hi_wr=" << f.hi.peak << " cqe_lo_wr_ns=" << f.lo.area
                              << " cqe_hi_wr_ns=" << f.hi.area << " empty_lo_ns=" << q.window - f.hi.busy
                              << " empty_hi_ns=" << q.window - f.lo.busy;
                } else {
                    LOG(WARNING) << "[URMA_NATIVE_READ_FLIGHT_INCOMPLETE] batch=" << batch << " rail=" << rail
                                 << " jetty=" << id;
                }
            });
            if (scope) {
                if (scope->Measure(capture)) {
                    LOG(INFO) << "[URMA_NATIVE_READ_SCOPE] batch=" << batch << " wrs=" << stats.wrs
                              << " posts=" << stats.posts << *scope;
                    urma_read::ReadSettle settles;
                    if (settles.Measure(capture, stats.trace->notifyToReturnNs)) {
                        LOG(INFO) << "[URMA_NATIVE_READ_SETTLE] batch=" << batch << settles;
                    } else {
                        LOG(WARNING) << "[URMA_NATIVE_READ_SETTLE_INCOMPLETE] batch=" << batch;
                    }
                } else {
                    LOG(WARNING) << "[URMA_NATIVE_READ_SCOPE_INCOMPLETE] batch=" << batch;
                }
            }
        } else {
            LOG(WARNING) << "[URMA_NATIVE_READ_QUEUE_INCOMPLETE] batch=" << batch << " posts=" << stats.posts
                         << " samples=" << capture.samples.size();
        }
        urma_read::SourceLocality locality;
        locality.Observe(plan);
        LOG(INFO) << "[URMA_NATIVE_READ_LOCALITY] batch=" << batch << " rows=" << spans.size()
                  << " checks=" << (plan.fusedChecks ? plan.fusedChecks : spans.size())
                  << " fused=" << (plan.fusedChecks != 0) << " pieces=" << plan.PieceCount()
                  << " rails=" << stats.rails << locality;
    }
    stats.pipelineCap = depth;
    RETURN_IF_NOT_OK(rc);
    CHECK_FAIL_RETURN_STATUS(stats.wrs && stats.drained, K_URMA_ERROR, "Native READ completion mismatch");
#ifdef __aarch64__
    __asm__ __volatile__("dmb oshld" ::: "memory");
#else
    std::atomic_thread_fence(std::memory_order_seq_cst);
#endif
    if (fused == 2 && !plan.fusedChecks) {
        static std::once_flag skipped;
        std::call_once(skipped, [&] {
            LOG(INFO) << "[URMA_NATIVE_READ_FUSED_SKIP] pid=" << getpid() << " rows=" << spans.size()
                      << " selected=" << useFused << " c4=" << c4Planes;
        });
    }
    if (plan.fusedChecks) {
        static std::once_flag reported;
        std::call_once(reported, [&] {
            LOG(INFO) << "[URMA_NATIVE_READ_FUSED_PLAN] pid=" << getpid() << " active=1 rows=" << spans.size()
                      << " checks=" << plan.fusedChecks << " pieces=" << plan.PieceCount() << " rails=" << plan.fanout;
        });
    }
    return Status::OK();
#else
    (void)spans;
    (void)localBase;
    (void)localSize;
    (void)destination;
    (void)capacity;
    (void)remainingMs;
    (void)c4Planes;
    RETURN_STATUS(K_NOT_SUPPORTED, "Native READ requires a URMA build");
#endif
}

Status UrmaRead(const UrmaRemoteAddrPb &urmaInfo, const uint64_t &localSegAddress, const uint64_t &localSegSize,
                const uint64_t &localObjectAddress, const uint64_t &dataSize, const uint64_t &metaSize,
                std::vector<uint64_t> &keys, std::shared_ptr<void> localBufferOwner)
{
    (void)urmaInfo;
    (void)localSegAddress;
    (void)localSegSize;
    (void)localObjectAddress;
    (void)dataSize;
    (void)metaSize;
    (void)keys;
    (void)localBufferOwner;
#ifdef USE_URMA
    RETURN_IF_NOT_OK(UrmaManager::Instance().UrmaRead(urmaInfo, localSegAddress, localSegSize, localObjectAddress,
                                                      dataSize, metaSize, keys, std::move(localBufferOwner)));
#endif
    return Status::OK();
}

Status UrmaGatherWrite(const RemoteSegInfo &remoteInfo, const std::vector<LocalSgeInfo> &objInfos, bool blocking,
                       std::vector<uint64_t> &eventKeys,
                       std::optional<UrmaLateCompletionContext> lateCompletionContext,
                       const UrmaRemoteAddrPb *urmaInfo, std::shared_ptr<void> localBufferOwner)
{
    (void)remoteInfo;
    (void)objInfos;
    (void)blocking;
    (void)eventKeys;
    (void)lateCompletionContext;
    (void)urmaInfo;
    (void)localBufferOwner;
#ifdef USE_URMA
    RETURN_IF_NOT_OK(UrmaManager::Instance().UrmaGatherWrite(remoteInfo, objInfos, blocking, eventKeys,
                                                             std::move(lateCompletionContext), urmaInfo,
                                                             std::move(localBufferOwner)));
#endif
    return Status::OK();
}

Status UrmaGatherWriteTracked(const RemoteSegInfo &remoteInfo, const std::vector<LocalSgeInfo> &objInfos, bool blocking,
                       std::vector<uint64_t> &eventKeys,
                       std::optional<UrmaLateCompletionContext> lateCompletionContext,
                       const UrmaRemoteAddrPb *urmaInfo, bool *postAttempted)
{
#ifdef USE_URMA
    return UrmaManager::Instance().UrmaGatherWriteTracked(remoteInfo, objInfos, blocking, eventKeys,
                                                          std::move(lateCompletionContext), urmaInfo, postAttempted);
#else
    (void)remoteInfo;
    (void)objInfos;
    (void)blocking;
    (void)eventKeys;
    (void)lateCompletionContext;
    (void)urmaInfo;
    if (postAttempted != nullptr) {
        *postAttempted = false;
    }
    RETURN_STATUS(K_NOT_SUPPORTED, "URMA gather write is unavailable in this build");
#endif
}

Status UrmaGatherWriteWithLane(const RemoteSegInfo &remoteInfo, const std::vector<LocalSgeInfo> &objInfos,
                               bool blocking, std::vector<uint64_t> &eventKeys,
                               const std::shared_ptr<UrmaSendLaneLease> &laneLease,
                               std::optional<UrmaLateCompletionContext> lateCompletionContext,
                               std::shared_ptr<void> localBufferOwner)
{
    (void)remoteInfo;
    (void)objInfos;
    (void)blocking;
    (void)eventKeys;
    (void)laneLease;
    (void)lateCompletionContext;
    (void)localBufferOwner;
#ifdef USE_URMA
    RETURN_IF_NOT_OK(UrmaManager::Instance().UrmaGatherWriteWithLane(remoteInfo, objInfos, blocking, eventKeys,
                                                                     laneLease, std::move(lateCompletionContext),
                                                                     std::move(localBufferOwner)));
#endif
    return Status::OK();
}

Status FillUcpInfo(uint64_t segAddress, uint64_t dataOffset, const std::string &srcIpAddr, UcpRemoteInfoPb &ucpInfo)
{
    (void)segAddress;
    (void)dataOffset;
    (void)srcIpAddr;
    (void)ucpInfo;
#ifdef USE_RDMA
    RETURN_IF_NOT_OK(UcpManager::Instance().FillUcpInfoImpl(segAddress, dataOffset, srcIpAddr, ucpInfo));
#endif
    return Status::OK();
}

Status UcpPutPayload(const UcpRemoteInfoPb &ucpInfo, const uint64_t &localObjectAddress, const uint64_t &readOffset,
                     const uint64_t &readSize, const uint64_t &metaDataSize, bool blocking,
                     std::vector<uint64_t> &eventKeys)
{
    (void)ucpInfo;
    (void)localObjectAddress;
    (void)readOffset;
    (void)readSize;
    (void)metaDataSize;
    (void)blocking;
    (void)eventKeys;
#ifdef USE_RDMA
    LOG(INFO) << FormatString("[FastTransportWrapper] Doing Ucp Put Payload (Size = %d)", readSize);
    RETURN_IF_NOT_OK(UcpManager::Instance().UcpPutPayload(ucpInfo, localObjectAddress, readOffset, readSize,
                                                          metaDataSize, blocking, eventKeys));
#endif
    return Status::OK();
}

Status ExchangeJfr(const UrmaHandshakeReqPb &req, UrmaHandshakeRspPb &rsp)
{
    (void)req;
    (void)rsp;
#ifdef USE_URMA
    if (UrmaManager::IsUrmaEnabled()) {
        LOG(INFO) << "[FastTransportWrapper] Doing URMA connect info exchange";
        RETURN_IF_NOT_OK(UrmaManager::Instance().ExchangePackedHandshakes(req, rsp));
    }
#endif
    return Status::OK();
}

Status ImportRecoveryProbeHandshake(const UrmaHandshakeReqPb &req)
{
    (void)req;
#ifdef USE_URMA
    if (UrmaManager::IsUrmaEnabled()) {
        RETURN_IF_NOT_OK(UrmaManager::Instance().ImportRecoveryProbeHandshake(req));
    }
#endif
    return Status::OK();
}

Status UcpGatherPut(const UcpRemoteInfoPb &ucpInfo, uint64_t metaDataSize, const std::vector<LocalSgeInfo> &objInfos,
                    bool blocking, std::vector<uint64_t> &eventKeys)
{
    (void)ucpInfo;
    (void)metaDataSize;
    (void)objInfos;
    (void)blocking;
    (void)eventKeys;
#ifdef USE_RDMA
    LOG(INFO) << "[FastTransportWrapper] Doing Ucp Gather Put Payload";
    RETURN_IF_NOT_OK(UcpManager::Instance().UcpGatherPut(ucpInfo, metaDataSize, objInfos, blocking, eventKeys));
#endif
    return Status::OK();
}

Status CheckTransportConnectionStable(const std::string &hostAddress, const std::string &instanceId,
                                      const std::string &fallbackAddress)
{
    (void)hostAddress;
    (void)instanceId;
    (void)fallbackAddress;
#ifdef USE_URMA
    if (UrmaManager::IsUrmaEnabled()) {
        RETURN_IF_NOT_OK(UrmaManager::Instance().CheckUrmaConnectionStable(hostAddress, instanceId, fallbackAddress));
    }
#elif defined(USE_RDMA)
    if (UcpManager::IsUcpEnabled()) {
        RETURN_IF_NOT_OK(UcpManager::Instance().CheckUcpConnectionStable(hostAddress, instanceId));
    }
#endif
    return Status::OK();
}

Status GetLocalTransportInstanceId(std::string &instanceId)
{
    (void)instanceId;
#ifdef USE_URMA
    if (UrmaManager::IsUrmaEnabled()) {
        UrmaManager::Instance().GetLocalInstanceId(instanceId);
        return Status::OK();
    }
#elif defined(USE_RDMA)
    if (UcpManager::IsUcpEnabled()) {
        UcpManager::Instance().GetLocalInstanceId(instanceId);
        return Status::OK();
    }
#endif
    RETURN_STATUS(K_URMA_ERROR, "Disabled fast transport, cannot get local instance id");
}

namespace {
Status ConstructHandshakeIdentityPb(const std::string &senderAddr, UrmaHandshakeReqPb &req,
                                    const std::string &clientEntityId)
{
#ifdef USE_URMA
    if (UrmaManager::IsUrmaEnabled()) {
        auto &mgr = UrmaManager::Instance();
        uint32_t jettyId = 0;
        RETURN_IF_NOT_OK(mgr.GetOrCreateLocalJetty(senderAddr, jettyId, JettyType::RECV));
        std::shared_ptr<UrmaJetty> localRecvJetty;
        RETURN_IF_NOT_OK(mgr.GetLocalJetty(senderAddr, localRecvJetty, JettyType::RECV));
        auto localInfo = mgr.GetLocalUrmaInfo();
        localInfo.jfrId = jettyId;

        urma_rjetty_t *rjetty = nullptr;
        uint32_t rjettyLen = 0;
        urma_status_t urmaStatus = ds_urma_get_rjetty(localRecvJetty->Raw(), &rjetty, &rjettyLen);
        if (rjetty != nullptr) {
            localInfo.rjettyBuf.assign(reinterpret_cast<const char *>(rjetty), rjettyLen);
            ds_urma_put_rjetty(rjetty);
            LOG(INFO) << "[URMA_CONNECT] Got delegated rjetty context, length=" << rjettyLen;
        } else {
            LOG(WARNING) << "[URMA_CONNECT] Failed to get delegated rjetty context, status=" << urmaStatus
                         << ", fallback to legacy handshake";
        }

        localInfo.ToProto(req);
        if (!mgr.GetClientId().empty()) {
            req.set_client_id(mgr.GetClientId());
        }
        if (!clientEntityId.empty()) {
            req.set_client_entity_id(clientEntityId);
        }
    }
#else
    (void)senderAddr;
    (void)req;
    (void)clientEntityId;
#endif
    return Status::OK();
}
}  // namespace

Status ConstructHandshakePb(const std::string &senderAddr, UrmaHandshakeReqPb &req, const std::string &clientEntityId)
{
    RETURN_IF_NOT_OK(ConstructHandshakeIdentityPb(senderAddr, req, clientEntityId));
#ifdef USE_URMA
    if (UrmaManager::IsUrmaEnabled()) {
        RETURN_IF_NOT_OK(UrmaManager::Instance().GetSegmentInfo(req));
        RETURN_IF_NOT_OK(UrmaManager::Instance().AddPackedHandshakes(senderAddr, req));
    }
#endif
    return Status::OK();
}

Status ConstructRecoveryProbeHandshakePb(const std::string &senderAddr, UrmaHandshakeReqPb &req,
                                         UrmaRemoteAddrPb &recoveryProbeAddr)
{
#ifdef USE_URMA
    if (UrmaManager::IsUrmaEnabled()) {
        auto &manager = UrmaManager::Instance();
        uint64_t segmentAddress = 0;
        uint64_t dataOffset = 0;
        RETURN_IF_NOT_OK(manager.GetRecoveryProbeSegmentInfo(segmentAddress, dataOffset));
        RETURN_IF_NOT_OK(ConstructHandshakeIdentityPb(senderAddr, req, ""));
        RETURN_IF_NOT_OK(manager.GetSegmentInfo(segmentAddress, *req.add_seg_infos()));
        recoveryProbeAddr.set_seg_va(segmentAddress);
        recoveryProbeAddr.set_seg_data_offset(dataOffset);
        recoveryProbeAddr.mutable_request_address()->CopyFrom(req.address());
        recoveryProbeAddr.set_client_id(req.client_id());
    }
#else
    (void)senderAddr;
    (void)req;
    (void)recoveryProbeAddr;
#endif
    return Status::OK();
}

Status FinalizeOutboundConnection(const UrmaHandshakeRspPb &rsp)
{
    (void)rsp;
#ifdef USE_URMA
    if (UrmaManager::IsUrmaEnabled()) {
        RETURN_IF_NOT_OK(
            UrmaManager::Instance().FinalizePackedHandshakes(rsp));
    }
#endif
    return Status::OK();
}
}  // namespace datasystem
