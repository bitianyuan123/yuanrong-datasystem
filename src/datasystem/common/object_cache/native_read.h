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

#include <algorithm>
#include <array>
#include <chrono>
#include <condition_variable>
#include <mutex>
#include <unordered_map>
#include <unordered_set>
#include "datasystem/common/object_cache/native_row_plan.h"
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
    bool detached = false;
    bool Advance(uint64_t next, Op::Operation op)
    {
        if (detached || !next || next < sequence || (next == sequence && op != last)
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
    GrantSets() = default;
    GrantSets(GrantSets &&) = default;
    GrantSets &operator=(GrantSets &&) = default;

    void Add(const std::string &id, const std::vector<std::string> &keys)
    {
        auto &members = groups_[id];
        for (const auto &key : keys) {
            auto &entry = *refs_.try_emplace(key, 0).first;
            if (members.insert(&entry).second) {
                ++entry.second;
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
            keys.reserve(it->second.size());
            for (auto *entry : it->second) {
                if (entry->second == 1) {
                    keys.push_back(entry->first);
                }
            }
        }
        return keys;
    }

    bool Contains(const std::string &id, const std::string &key) const
    {
        auto it = groups_.find(id);
        auto ref = refs_.find(key);
        return it != groups_.end() && ref != refs_.end() && it->second.count(&*ref) != 0;
    }

    void Remove(const std::string &id, const std::string &key)
    {
        auto it = groups_.find(id);
        auto ref = refs_.find(key);
        if (it == groups_.end() || ref == refs_.end() || !it->second.erase(&*ref)) {
            return;
        }
        if (--ref->second == 0) {
            refs_.erase(ref);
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
        for (auto *ref : it->second) {
            auto current = refs_.find(ref->first);
            if (--current->second == 0) {
                refs_.erase(current);
            }
        }
        groups_.erase(it);
    }

    bool Held(const std::string &key) const { return refs_.count(key) != 0; }
    size_t Keys() const { return refs_.size(); }
    size_t Count() const { return groups_.size(); }
    bool Sole(const std::string &id) const { return groups_.size() == 1 && groups_.count(id); }

private:
    // unordered_map nodes remain stable across rehash. Erase only after the final group releases its edge.
    using Refs = std::unordered_map<std::string, size_t>;
    Refs refs_;
    std::unordered_map<std::string, std::unordered_set<const Refs::value_type *>> groups_;
};

inline std::string ClientPrefix(const std::string &registration)
{
    return "client/" + std::to_string(registration.size()) + ":" + registration;
}

inline std::string RecoveryTicket(const std::string &key, const std::string &id, const std::string &registration)
{
    return key + '\0' + id + registration;
}

inline bool ParseRecovery(const std::string &ticket, std::string &key, NativeReadRequestPb &request)
{
    const auto split = ticket.find('\0');
    if (split == std::string::npos || !split || ticket.size() - split <= 1 + UUID_SIZE
        || ticket.size() - split > 1 + UUID_SIZE + 256) {
        return false;
    }
    key = ticket.substr(0, split);
    request.set_session(ticket.substr(split + 1, UUID_SIZE));
    request.set_retired_registration(ticket.substr(split + 1 + UUID_SIZE));
    return true;
}

constexpr size_t MAX_CONCURRENT_READS = 8;

inline size_t ReadConcurrency(uint64_t requested)
{
    return requested >= 1 && requested <= MAX_CONCURRENT_READS ? requested : 1;
}

inline void RecordSchedule(const NativeReadStats &stats, NativeReadReplyPb &reply)
{
    reply.set_event_mode_mask(stats.eventModeMask);
    reply.set_peak_chains(stats.peakChains);
    reply.set_peak_outstanding_wrs(stats.peakOutstandingWrs);
    reply.set_ready_reaps(stats.readyReaps);
    reply.set_jetty_limit(stats.jettyLimit);
    reply.set_selected_jetties(stats.selectedJetties);
    reply.set_peak_jetties(stats.peakJetties);
    reply.set_min_chain(stats.minChain);
    reply.set_multi_jetty_groups(stats.peakJetties > 1);
    reply.set_parallel_post_groups(stats.parallelGroups);
    reply.set_parallel_posts(stats.parallelPosts);
    reply.set_peak_posters(stats.peakPosters);
    reply.set_rpc_write_batches(stats.rpcWriteBatches);
    reply.set_rpc_write_ns(stats.rpcWriteNs);
    reply.set_rpc_write_plan_ns(stats.rpcWritePlanNs);
    reply.set_rpc_write_spans(stats.rpcWriteSpans);
    reply.set_peak_depth(stats.selectedDepth);
    reply.clear_read_rail_bytes();
    for (auto bytes : stats.railBytes) {
        reply.add_read_rail_bytes(bytes);
    }
    reply.set_pipeline_cap(stats.pipelineCap);
    reply.set_chain_limit(stats.chainLimit);
    reply.set_issuer_wr_budget(stats.issuerWrBudget);
    reply.set_issuer_submitters(stats.issuerSubmitters);
    reply.set_issuer_rail_parallel(stats.issuerRailParallel);
    reply.set_credit_stalls(stats.creditStalls);
    reply.set_early_credit_posts(stats.earlyCreditPosts);
    reply.set_issuer_batches(stats.issuerBatches);
    reply.set_issuer_waits(stats.issuerWaits);
    reply.set_issuer_wait_ns(stats.issuerWaitNs);
    reply.set_issuer_limit_sum(stats.issuerLimitSum);
    reply.set_lazy_wake_groups(stats.lazyWakeGroups);
    reply.set_lazy_waits(stats.lazyWaits);
    reply.set_sq_ring_batches(stats.sqRingBatches);
    reply.set_sq_ring_posts(stats.sqRingPosts);
    reply.set_sq_ring_refills(stats.sqRingRefills);
    reply.set_sq_ring_pulls(stats.sqRingPulls);
    reply.set_sq_ring_pull_pieces(stats.sqRingPullPieces);
    reply.set_issuer_team_batches(stats.issuerTeamBatches);
    reply.set_issuer_team_dedicated(stats.issuerTeamDedicated);
    reply.set_issuer_team_busy(stats.issuerTeamBusy);
    reply.set_caller_sq_batches(stats.callerSqBatches);
    reply.set_caller_sq_shared(stats.callerSqShared);
    reply.set_caller_sq_lanes(stats.callerSqLanes);
    reply.set_caller_sq_fallbacks(stats.callerSqFallbacks);
    reply.set_burst_batches(stats.burstBatches);
    reply.set_burst_reaps(stats.burstReaps);
    reply.set_metric_batch_calls(stats.metricBatchCalls);
    reply.set_metric_batch_samples(stats.metricBatchSamples);
    reply.set_template_posts(stats.templatePosts);
    reply.set_template_reuses(stats.templateReuses);
    reply.set_fair_batches(stats.fairBatches);
    reply.set_fair_limited_batches(stats.fairLimitedBatches);
    reply.set_fair_readers_sum(stats.fairReaders);
    reply.set_fair_depth_sum(stats.fairDepth);
    reply.set_fair_capacity_sum(stats.fairCapacity);
    if (stats.trace) {
        reply.set_trace_batches(1);
        reply.set_trace_chains(stats.trace->chains);
        reply.set_trace_windows(stats.trace->intervals.count);
        reply.set_trace_overlap_batches(stats.trace->overlapNs != 0);
        reply.set_trace_overlap_ns(stats.trace->overlapNs);
        reply.set_trace_post_call_ns(stats.trace->postCallNs);
        reply.set_trace_post_to_poll_ns(stats.trace->postToPollNs);
        reply.set_trace_poll_to_notify_ns(stats.trace->pollToNotifyNs);
        reply.set_trace_notify_to_return_ns(stats.trace->notifyToReturnNs);
        reply.set_trace_ready_backlog_ns(stats.trace->readyBacklogNs);
        reply.set_trace_wait_ready(stats.trace->waitReady);
        reply.set_trace_wait_pending(stats.trace->waitPending);
        reply.set_trace_pending_ns(stats.trace->pendingNs);
        reply.set_trace_early_cqe(stats.trace->earlyCqe);
        reply.set_trace_credit_wait_ns(stats.trace->creditWaitNs);
        reply.set_trace_credit_wait_calls(stats.trace->creditWaitCalls);
        reply.set_trace_credit_wait_cpu_ns(stats.trace->creditWaitCpuNs);
        reply.set_trace_credit_retry_ns(stats.trace->creditRetryNs);
        reply.set_trace_credit_retry_cpu_ns(stats.trace->creditRetryCpuNs);
        reply.set_trace_lane_acquire_ns(stats.trace->laneAcquireNs);
        reply.set_trace_prepare_ns(stats.trace->prepareNs);
        reply.set_trace_event_build_ns(stats.trace->eventBuildNs);
        reply.set_trace_group_wait_ns(stats.trace->groupWaitNs);
        reply.set_trace_event_reap_ns(stats.trace->eventReapNs);
        reply.set_trace_post_cpu_ns(stats.trace->postCpuNs);
        reply.set_trace_wait_cpu_ns(stats.trace->waitCpuNs);
        reply.set_trace_event_blocks(stats.trace->eventBlocks);
        reply.set_trace_event_routes(stats.trace->eventRoutes);
        reply.set_trace_event_entries(stats.trace->eventEntries);
        reply.set_trace_wr_metric_samples(stats.trace->wrMetricSamples);
        reply.set_trace_event_alloc_ns(stats.trace->eventAllocNs);
        reply.set_trace_event_index_ns(stats.trace->eventIndexNs);
    }
    if (stats.autoBatches == 0) {
        return;
    }
    reply.set_auto_batches(stats.autoBatches);
    reply.set_auto_pipelined(stats.autoPipelined);
    reply.set_auto_striped(stats.autoStriped);
    reply.set_peak_active_reads(stats.activeReads);
    reply.set_auto_depth_1(stats.selectedDepth == 1);
    reply.set_auto_depth_2(stats.selectedDepth == 2);
    reply.set_auto_depth_3(stats.selectedDepth == 3);
    reply.set_auto_depth_4(stats.selectedDepth == 4);
    reply.set_auto_depth_gt4(stats.selectedDepth > 4);
}

inline void MergeSchedule(const NativeReadReplyPb &part, NativeReadReplyPb &total)
{
    total.set_peak_chains(std::max(total.peak_chains(), part.peak_chains()));
    total.set_peak_outstanding_wrs(std::max(total.peak_outstanding_wrs(), part.peak_outstanding_wrs()));
    total.set_peak_depth(std::max(total.peak_depth(), part.peak_depth()));
    total.set_ready_reaps(total.ready_reaps() + part.ready_reaps());
    total.set_jetty_limit(std::max(total.jetty_limit(), part.jetty_limit()));
    total.set_parallel_post_groups(total.parallel_post_groups() + part.parallel_post_groups());
    total.set_parallel_posts(total.parallel_posts() + part.parallel_posts());
    total.set_peak_posters(std::max(total.peak_posters(), part.peak_posters()));
    total.set_selected_jetties(std::max(total.selected_jetties(), part.selected_jetties()));
    total.set_peak_jetties(std::max(total.peak_jetties(), part.peak_jetties()));
    total.set_multi_jetty_groups(total.multi_jetty_groups() + part.multi_jetty_groups());
    if (part.min_chain() && (!total.min_chain() || part.min_chain() < total.min_chain())) {
        total.set_min_chain(part.min_chain());
    }
    total.set_rpc_write_batches(total.rpc_write_batches() + part.rpc_write_batches());
    total.set_rpc_write_ns(total.rpc_write_ns() + part.rpc_write_ns());
    total.set_rpc_write_plan_ns(total.rpc_write_plan_ns() + part.rpc_write_plan_ns());
    total.set_rpc_write_spans(total.rpc_write_spans() + part.rpc_write_spans());
    for (int i = 0; i < part.read_rail_bytes_size() && i < static_cast<int>(MAX_PACKED_RAILS); ++i) {
        if (i == total.read_rail_bytes_size()) {
            total.add_read_rail_bytes(0);
        }
        total.set_read_rail_bytes(i, total.read_rail_bytes(i) + part.read_rail_bytes(i));
    }
    total.set_pipeline_cap(part.pipeline_cap());
    total.set_chain_limit(part.chain_limit());
    total.set_issuer_wr_budget(part.issuer_wr_budget());
    total.set_issuer_submitters(part.issuer_submitters());
    total.set_issuer_rail_parallel(part.issuer_rail_parallel());
    total.set_event_mode_mask(total.event_mode_mask() | part.event_mode_mask());
    total.set_credit_stalls(total.credit_stalls() + part.credit_stalls());
    total.set_early_credit_posts(total.early_credit_posts() + part.early_credit_posts());
    total.set_issuer_batches(total.issuer_batches() + part.issuer_batches());
    total.set_issuer_waits(total.issuer_waits() + part.issuer_waits());
    total.set_issuer_wait_ns(total.issuer_wait_ns() + part.issuer_wait_ns());
    total.set_issuer_limit_sum(total.issuer_limit_sum() + part.issuer_limit_sum());
    total.set_lazy_wake_groups(total.lazy_wake_groups() + part.lazy_wake_groups());
    total.set_lazy_waits(total.lazy_waits() + part.lazy_waits());
    total.set_sq_ring_batches(total.sq_ring_batches() + part.sq_ring_batches());
    total.set_sq_ring_posts(total.sq_ring_posts() + part.sq_ring_posts());
    total.set_sq_ring_refills(total.sq_ring_refills() + part.sq_ring_refills());
    total.set_sq_ring_pulls(total.sq_ring_pulls() + part.sq_ring_pulls());
    total.set_sq_ring_pull_pieces(total.sq_ring_pull_pieces() + part.sq_ring_pull_pieces());
    total.set_issuer_team_batches(total.issuer_team_batches() + part.issuer_team_batches());
    total.set_issuer_team_dedicated(total.issuer_team_dedicated() + part.issuer_team_dedicated());
    total.set_issuer_team_busy(total.issuer_team_busy() + part.issuer_team_busy());
    total.set_caller_sq_batches(total.caller_sq_batches() + part.caller_sq_batches());
    total.set_caller_sq_shared(total.caller_sq_shared() + part.caller_sq_shared());
    total.set_caller_sq_lanes(total.caller_sq_lanes() + part.caller_sq_lanes());
    total.set_caller_sq_fallbacks(total.caller_sq_fallbacks() + part.caller_sq_fallbacks());
    total.set_burst_batches(total.burst_batches() + part.burst_batches());
    total.set_burst_reaps(total.burst_reaps() + part.burst_reaps());
    total.set_metric_batch_calls(total.metric_batch_calls() + part.metric_batch_calls());
    total.set_metric_batch_samples(total.metric_batch_samples() + part.metric_batch_samples());
    total.set_template_posts(total.template_posts() + part.template_posts());
    total.set_template_reuses(total.template_reuses() + part.template_reuses());
    total.set_fair_batches(total.fair_batches() + part.fair_batches());
    total.set_fair_limited_batches(total.fair_limited_batches() + part.fair_limited_batches());
    total.set_fair_readers_sum(total.fair_readers_sum() + part.fair_readers_sum());
    total.set_fair_depth_sum(total.fair_depth_sum() + part.fair_depth_sum());
    total.set_fair_capacity_sum(total.fair_capacity_sum() + part.fair_capacity_sum());
    if (part.trace_batches()) {
        total.set_trace_batches(total.trace_batches() + part.trace_batches());
        total.set_trace_chains(total.trace_chains() + part.trace_chains());
        total.set_trace_windows(total.trace_windows() + part.trace_windows());
        total.set_trace_overlap_batches(total.trace_overlap_batches() + part.trace_overlap_batches());
        total.set_trace_overlap_ns(total.trace_overlap_ns() + part.trace_overlap_ns());
        total.set_trace_post_call_ns(total.trace_post_call_ns() + part.trace_post_call_ns());
        total.set_trace_post_to_poll_ns(total.trace_post_to_poll_ns() + part.trace_post_to_poll_ns());
        total.set_trace_poll_to_notify_ns(total.trace_poll_to_notify_ns() + part.trace_poll_to_notify_ns());
        total.set_trace_notify_to_return_ns(total.trace_notify_to_return_ns() + part.trace_notify_to_return_ns());
        total.set_trace_ready_backlog_ns(total.trace_ready_backlog_ns() + part.trace_ready_backlog_ns());
        total.set_trace_wait_ready(total.trace_wait_ready() + part.trace_wait_ready());
        total.set_trace_wait_pending(total.trace_wait_pending() + part.trace_wait_pending());
        total.set_trace_pending_ns(total.trace_pending_ns() + part.trace_pending_ns());
        total.set_trace_early_cqe(total.trace_early_cqe() + part.trace_early_cqe());
        total.set_trace_credit_wait_ns(total.trace_credit_wait_ns() + part.trace_credit_wait_ns());
        total.set_trace_credit_wait_calls(total.trace_credit_wait_calls() + part.trace_credit_wait_calls());
        total.set_trace_credit_wait_cpu_ns(total.trace_credit_wait_cpu_ns() + part.trace_credit_wait_cpu_ns());
        total.set_trace_credit_retry_ns(total.trace_credit_retry_ns() + part.trace_credit_retry_ns());
        total.set_trace_credit_retry_cpu_ns(total.trace_credit_retry_cpu_ns() + part.trace_credit_retry_cpu_ns());
        total.set_trace_lane_acquire_ns(total.trace_lane_acquire_ns() + part.trace_lane_acquire_ns());
        total.set_trace_prepare_ns(total.trace_prepare_ns() + part.trace_prepare_ns());
        total.set_trace_event_build_ns(total.trace_event_build_ns() + part.trace_event_build_ns());
        total.set_trace_group_wait_ns(total.trace_group_wait_ns() + part.trace_group_wait_ns());
        total.set_trace_event_reap_ns(total.trace_event_reap_ns() + part.trace_event_reap_ns());
        total.set_trace_post_cpu_ns(total.trace_post_cpu_ns() + part.trace_post_cpu_ns());
        total.set_trace_wait_cpu_ns(total.trace_wait_cpu_ns() + part.trace_wait_cpu_ns());
        total.set_trace_event_blocks(total.trace_event_blocks() + part.trace_event_blocks());
        total.set_trace_event_routes(total.trace_event_routes() + part.trace_event_routes());
        total.set_trace_event_entries(total.trace_event_entries() + part.trace_event_entries());
        total.set_trace_wr_metric_samples(total.trace_wr_metric_samples() + part.trace_wr_metric_samples());
        total.set_trace_event_alloc_ns(total.trace_event_alloc_ns() + part.trace_event_alloc_ns());
        total.set_trace_event_index_ns(total.trace_event_index_ns() + part.trace_event_index_ns());
    }
    if (part.auto_batches() == 0) {
        return;
    }
    total.set_peak_active_reads(std::max(total.peak_active_reads(), part.peak_active_reads()));
    total.set_auto_batches(total.auto_batches() + part.auto_batches());
    total.set_auto_pipelined(total.auto_pipelined() + part.auto_pipelined());
    total.set_auto_striped(total.auto_striped() + part.auto_striped());
    total.set_auto_depth_1(total.auto_depth_1() + part.auto_depth_1());
    total.set_auto_depth_2(total.auto_depth_2() + part.auto_depth_2());
    total.set_auto_depth_3(total.auto_depth_3() + part.auto_depth_3());
    total.set_auto_depth_4(total.auto_depth_4() + part.auto_depth_4());
    total.set_auto_depth_gt4(total.auto_depth_gt4() + part.auto_depth_gt4());
}

class ClientReadProfile {
public:
    enum Stage : size_t {
        BUILD,
        ADMIT,
        CAPACITY,
        PROXY_RPC,
        PROXY_MAP,
        DIRECT_LOOKUP,
        DIRECT_ALLOC,
        DIRECT_EXECUTE,
        FINISH,
        STAGES
    };
    struct Sample {
        Clock::time_point previous = Clock::now();
        std::array<uint64_t, STAGES> ns{};
        uint64_t validateNs = 0;
        uint64_t resolveNs = 0;
        uint64_t spansNs = 0;
        void Mark(Stage stage, Clock::time_point now = Clock::now())
        {
            ns[stage] = std::chrono::duration_cast<std::chrono::nanoseconds>(now - previous).count();
            previous = now;
        }
    };

    // Publish only completed calls under the client session mutex. I/O measures into a caller-local sample.
    void Record(const Sample &sample)
    {
        ++batches_;
        validateNs_ += sample.validateNs;
        resolveNs_ += sample.resolveNs;
        spansNs_ += sample.spansNs;
        for (size_t i = 0; i < STAGES; ++i) {
            ns_[i] += sample.ns[i];
        }
    }

    void Snapshot(std::unordered_map<std::string, uint64_t> &counters) const
    {
        if (!batches_) {
            return;
        }
        static constexpr const char *names[] = {
            "client_build_ns", "client_admit_ns", "client_capacity_ns", "client_proxy_rpc_ns", "client_proxy_map_ns",
            "client_direct_lookup_ns", "client_direct_alloc_ns", "client_direct_execute_ns", "client_finish_ns"
        };
        static_assert(sizeof(names) / sizeof(names[0]) == STAGES);
        uint64_t total = 0;
        for (size_t i = 0; i < STAGES; ++i) {
            counters[names[i]] = ns_[i];
            total += ns_[i];
        }
        counters["profile_batches"] = batches_;
        counters["client_total_ns"] = total;
        counters["client_plan_validate_ns"] = validateNs_;
        counters["client_physical_resolve_ns"] = resolveNs_;
        counters["client_bound_spans_ns"] = spansNs_;
    }

private:
    std::array<uint64_t, STAGES> ns_{};
    uint64_t validateNs_ = 0;
    uint64_t resolveNs_ = 0;
    uint64_t spansNs_ = 0;
    uint64_t batches_ = 0;
};

struct Session {
    std::mutex mutex;
    std::condition_variable ready;
    size_t inflight = 0;
    size_t waiters = 0;
    size_t draining = 0;
    bool publishing = false;
    size_t concurrencyLimit = 1;
    size_t peakInflight = 0;
    uint64_t hotBatches = 0;
    uint64_t queueWaits = 0;
    uint64_t queueWaitNs = 0;
    uint64_t proxyFloor = 0;
    std::unordered_map<std::string, NativeReadGrantPb> bindings;
    native_rows::BindingIndex<decltype(bindings)> physical;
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
            physical.Invalidate(key);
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
    std::unique_ptr<urma_read::TraceHistory> traceHistory;
    std::array<std::shared_ptr<void>, MAX_CONCURRENT_READS - 1> additionalHolds;
    size_t additionalCount = 0;
    void Quarantine(const std::shared_ptr<void> &destination)
    {
        if (!quarantine) {
            quarantine = destination;
        } else {
            additionalHolds.at(additionalCount++) = destination;
        }
    }

    // Only immutable reads after the latest control or cold bind can overtake each other.
    bool AdvanceProxy(uint64_t next, Op::Operation op, bool resident)
    {
        if (resident && op == Op::READ && !inbound.detached && inbound.last == Op::READ
            && next > proxyFloor && next < inbound.sequence) {
            return true;
        }
        if (!inbound.Advance(next, op)) {
            return false;
        }
        if (!resident || op != Op::READ) {
            proxyFloor = next;
        }
        return true;
    }

    std::unordered_map<std::string, uint64_t> counters;

    ~Session()
    {
        // A lost completion cannot authorize allocator reuse during client teardown.
        if (quarantine) {
            static auto *held = new std::vector<std::shared_ptr<void>>();
            static std::mutex guard;
            std::lock_guard<std::mutex> lock(guard);
            held->emplace_back(std::move(quarantine));
            for (size_t i = 0; i < additionalCount; ++i) {
                held->emplace_back(std::move(additionalHolds[i]));
            }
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

    bool CanClear(const std::string &id) const
    {
        if (!grants.Sole(id) || quarantine || !pendingDrops.empty() || grants.Keys() != residentKeys) {
            return false;
        }
        if (mode == "worker") {
            return std::all_of(proxyKeys.begin(), proxyKeys.end(), [&](const auto &key) { return grants.Held(key); });
        }
        return std::all_of(bindings.begin(), bindings.end(), [&](const auto &entry) {
            return grants.Held(entry.first);
        });
    }

    void ClearBindings()
    {
        traceHistory.reset();
        residentKeys = 0;
        counters["resident_keys"] = 0;
        proxyKeys.clear();
        pendingDrops.clear();
        pendingPeers.clear();
        physical.Clear();
        bindings.clear();
        grants = {};
        counters["pending_drops"] = 0;
        counters["held_keys"] = 0;
        counters["grant_sets"] = 0;
        closed = false;
    }

    void Reset()
    {
        ClearBindings();
        inbound = {};
        proxyFloor = 0;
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
        switch (stats.event_mode_mask()) {
            case 0:
                break;
            case 1:
                ++counters["event_mode_0_batches"];
                break;
            case 2:
                ++counters["event_mode_1_batches"];
                break;
            case 4:
                ++counters["event_mode_2_batches"];
                break;
            case 8:
                ++counters["event_mode_3_batches"];
                break;
            default:
                ++counters["event_mode_mixed_batches"];
        }
        counters["completed"] += stats.completed();
        counters["rails"] = std::max(counters["rails"], stats.rails());
        counters["bind_ns"] += stats.bind_ns();
        counters["read_ns"] += stats.read_ns();
        counters["intervals"] += stats.intervals();
        counters["completion_groups"] += stats.completion_groups();
        counters["dst_sges"] += stats.dst_sges();
        counters["post_ns"] += stats.post_ns();
        counters["wait_ns"] += stats.wait_ns();
        counters["peak_chains"] = std::max(counters["peak_chains"], stats.peak_chains());
        counters["credit_stalls"] += stats.credit_stalls();
        if (stats.issuer_batches()) {
            counters["issuer_batches"] += stats.issuer_batches();
            counters["issuer_waits"] += stats.issuer_waits();
            counters["issuer_wait_ns"] += stats.issuer_wait_ns();
            counters["issuer_limit_sum"] += stats.issuer_limit_sum();
        }
        if (stats.lazy_wake_groups()) {
            counters["lazy_wake_groups"] += stats.lazy_wake_groups();
            counters["lazy_waits"] += stats.lazy_waits();
        }
        if (stats.sq_ring_batches()) {
            counters["sq_ring_batches"] += stats.sq_ring_batches();
            counters["sq_ring_posts"] += stats.sq_ring_posts();
            counters["sq_ring_refills"] += stats.sq_ring_refills();
            counters["sq_ring_pulls"] += stats.sq_ring_pulls();
            counters["sq_ring_pull_pieces"] += stats.sq_ring_pull_pieces();
        }
        if (stats.caller_sq_batches() || stats.caller_sq_fallbacks()) {
            counters["caller_sq_batches"] += stats.caller_sq_batches();
            counters["caller_sq_shared"] += stats.caller_sq_shared();
            counters["caller_sq_lanes"] += stats.caller_sq_lanes();
            counters["caller_sq_fallbacks"] += stats.caller_sq_fallbacks();
        }
        if (stats.issuer_team_batches()) {
            counters["issuer_team_batches"] += stats.issuer_team_batches();
            counters["issuer_team_dedicated"] += stats.issuer_team_dedicated();
            counters["issuer_team_busy"] += stats.issuer_team_busy();
        }
        if (stats.burst_batches()) {
            counters["burst_batches"] += stats.burst_batches();
            counters["burst_reaps"] += stats.burst_reaps();
        }
        if (stats.template_posts()) {
            counters["template_posts"] += stats.template_posts();
            counters["template_reuses"] += stats.template_reuses();
        }
        if (stats.metric_batch_calls()) {
            counters["metric_batch_calls"] += stats.metric_batch_calls();
            counters["metric_batch_samples"] += stats.metric_batch_samples();
        }
        if (stats.early_credit_posts()) {
            counters["early_credit_posts"] += stats.early_credit_posts();
        }
        if (stats.fair_batches()) {
            counters["fair_batches"] += stats.fair_batches();
            counters["fair_limited_batches"] += stats.fair_limited_batches();
            counters["fair_readers_sum"] += stats.fair_readers_sum();
            counters["fair_depth_sum"] += stats.fair_depth_sum();
            counters["fair_capacity_sum"] += stats.fair_capacity_sum();
        }
        counters["peak_outstanding_wrs"] = std::max(counters["peak_outstanding_wrs"], stats.peak_outstanding_wrs());
        counters["peak_depth"] = std::max(counters["peak_depth"], stats.peak_depth());
        counters["ready_reaps"] += stats.ready_reaps();
        if (stats.jetty_limit()) {
            counters["jetty_limit"] = stats.jetty_limit();
            counters["peak_posters"] = std::max<uint64_t>(counters["peak_posters"], stats.peak_posters());
            counters["parallel_post_groups"] += stats.parallel_post_groups();
            counters["parallel_posts"] += stats.parallel_posts();
            counters["parallel_overlap_groups"] += stats.peak_posters() > 1;
            counters["peak_selected_jetties"] = std::max<uint64_t>(counters["peak_selected_jetties"],
                                                                    stats.selected_jetties());
            counters["peak_jetties"] = std::max<uint64_t>(counters["peak_jetties"], stats.peak_jetties());
            counters["multi_jetty_groups"] += stats.multi_jetty_groups();
            counters["selected_jetty_sum"] += stats.selected_jetties();
            counters["observed_jetty_sum"] += stats.peak_jetties();
            counters["effective_chain_sum"] += stats.min_chain();
        }
        if (stats.rpc_write_batches()) {
            counters["rpc_write_batches"] += stats.rpc_write_batches();
            counters["rpc_write_ns"] += stats.rpc_write_ns();
            counters["rpc_write_plan_ns"] += stats.rpc_write_plan_ns();
            counters["rpc_write_spans"] += stats.rpc_write_spans();
        }
        counters["auto_depth_gt4"] += stats.auto_depth_gt4();
        static constexpr const char *railNames[] = { "rail_0_bytes", "rail_1_bytes", "rail_2_bytes", "rail_3_bytes" };
        static_assert(sizeof(railNames) / sizeof(*railNames) == MAX_PACKED_RAILS);
        for (int i = 0; i < stats.read_rail_bytes_size() && i < static_cast<int>(MAX_PACKED_RAILS); ++i) {
            if (stats.read_rail_bytes(i)) {
                counters[railNames[i]] += stats.read_rail_bytes(i);
            }
        }
        counters["pipeline_cap"] = stats.pipeline_cap();
        counters["chain_limit"] = stats.chain_limit();
        counters["issuer_wr_budget"] = stats.issuer_wr_budget();
        counters["issuer_submitters"] = stats.issuer_submitters();
        counters["issuer_rail_parallel"] = stats.issuer_rail_parallel();
        if (stats.trace_batches()) {
            counters["trace_batches"] += stats.trace_batches();
            counters["trace_chains"] += stats.trace_chains();
            counters["trace_windows"] += stats.trace_windows();
            counters["trace_overlap_batches"] += stats.trace_overlap_batches();
            counters["trace_overlap_ns"] += stats.trace_overlap_ns();
            counters["trace_post_call_ns"] += stats.trace_post_call_ns();
            counters["trace_post_to_poll_ns"] += stats.trace_post_to_poll_ns();
            counters["trace_poll_to_notify_ns"] += stats.trace_poll_to_notify_ns();
            counters["trace_notify_to_return_ns"] += stats.trace_notify_to_return_ns();
            counters["trace_ready_backlog_ns"] += stats.trace_ready_backlog_ns();
            counters["trace_wait_ready"] += stats.trace_wait_ready();
            counters["trace_wait_pending"] += stats.trace_wait_pending();
            counters["trace_pending_ns"] += stats.trace_pending_ns();
            counters["trace_early_cqe"] += stats.trace_early_cqe();
            counters["trace_credit_wait_ns"] += stats.trace_credit_wait_ns();
            counters["trace_credit_wait_calls"] += stats.trace_credit_wait_calls();
            counters["trace_credit_wait_cpu_ns"] += stats.trace_credit_wait_cpu_ns();
            counters["trace_credit_retry_ns"] += stats.trace_credit_retry_ns();
            counters["trace_credit_retry_cpu_ns"] += stats.trace_credit_retry_cpu_ns();
            counters["trace_lane_acquire_ns"] += stats.trace_lane_acquire_ns();
            counters["trace_prepare_ns"] += stats.trace_prepare_ns();
            counters["trace_event_build_ns"] += stats.trace_event_build_ns();
            counters["trace_group_wait_ns"] += stats.trace_group_wait_ns();
            counters["trace_event_reap_ns"] += stats.trace_event_reap_ns();
            counters["trace_post_cpu_ns"] += stats.trace_post_cpu_ns();
            counters["trace_wait_cpu_ns"] += stats.trace_wait_cpu_ns();
            counters["trace_event_blocks"] += stats.trace_event_blocks();
            counters["trace_event_routes"] += stats.trace_event_routes();
            counters["trace_event_entries"] += stats.trace_event_entries();
            counters["trace_wr_metric_samples"] += stats.trace_wr_metric_samples();
            counters["trace_event_alloc_ns"] += stats.trace_event_alloc_ns();
            counters["trace_event_index_ns"] += stats.trace_event_index_ns();
            counters["trace_proxy_alloc_ns"] += stats.trace_proxy_alloc_ns();
            counters["trace_proxy_assemble_ns"] += stats.trace_proxy_assemble_ns();
            counters["trace_proxy_publish_ns"] += stats.trace_proxy_publish_ns();
            counters["trace_proxy_window_ns"] += stats.trace_proxy_window_ns();
        }
        if (stats.auto_batches()) {
            counters["peak_active_reads"] = std::max(counters["peak_active_reads"], stats.peak_active_reads());
            counters["auto_batches"] += stats.auto_batches();
            counters["auto_pipelined"] += stats.auto_pipelined();
            counters["auto_striped"] += stats.auto_striped();
            counters["auto_depth_1"] += stats.auto_depth_1();
            counters["auto_depth_2"] += stats.auto_depth_2();
            counters["auto_depth_3"] += stats.auto_depth_3();
            counters["auto_depth_4"] += stats.auto_depth_4();
        }
        ++counters["batches"];
    }
};

struct PhysicalLookup {
    explicit PhysicalLookup(const native_rows::ParentNames &names, ClientReadProfile::Sample *timing = nullptr)
        : parents(names), sample(timing)
    {
    }

    bool Resolve(Session &state)
    {
        if (state.id.empty() || state.mode != "client") {
            return false;
        }
        const auto start = sample ? Clock::now() : Clock::time_point{};
        bound = state.physical.Resolve(state.bindings, parents, hits, &identities);
        if (sample) {
            sample->resolveNs = Elapsed(start);
        }
        return !bound.empty();
    }

    const native_rows::ParentNames &parents;
    ClientReadProfile::Sample *sample;
    std::vector<const NativeReadGrantPb *> bound;
    size_t hits = 0;
    size_t identities = 0;
};

// An admission pins the grant table while the mutex is released for I/O. Pending control
// operations stop new admissions and wait for every borrower, including failed submissions.
class SessionAccess {
public:
    explicit SessionAccess(Session &state, const std::vector<std::string> *keys = nullptr, size_t limit = 1,
                           PhysicalLookup *physical = nullptr)
        : state_(state), lock_(state.mutex, std::defer_lock), read_(keys != nullptr || physical != nullptr)
    {
        uint64_t blockedNs = 0;
        if (!lock_.try_lock()) {
            const auto start = Clock::now();
            lock_.lock();
            blockedNs = Elapsed(start);
        }
        if (physical) {
            physical->bound.clear();
        }
        if (read_) {
            const auto cap = state_.concurrencyLimit = ReadConcurrency(limit);
            while (cap > 1 && !state_.closed && !state_.quarantine) {
                if (state_.publishing && (!physical || state_.mode != "client")) {
                    break;
                }
                if (!physical && !std::all_of(keys->begin(), keys->end(),
                                              [&](const auto &key) { return state_.Has(key); })) {
                    break;
                }
                if (state_.draining || state_.inflight >= cap) {
                    Wait(blockedNs);
                    continue;
                }
                // No grant pointer may cross a wait. Resolve only when the slot is available.
                if (!physical || physical->Resolve(state_)) {
                    concurrent_ = true;
                    ++state_.hotBatches;
                }
                break;
            }
        }
        if (!concurrent_ && (state_.inflight || state_.publishing)) {
            ++state_.draining;
            do {
                Wait(blockedNs);
            } while (state_.inflight || state_.publishing);
            --state_.draining;
        }
        if (physical && ReadConcurrency(limit) == 1 && !state_.closed && !state_.quarantine) {
            physical->Resolve(state_);
        }
        if (read_) {
            if (blockedNs) {
                ++state_.queueWaits;
                state_.queueWaitNs += blockedNs;
            }
            state_.peakInflight = std::max(state_.peakInflight, ++state_.inflight);
        }
    }

    ~SessionAccess()
    {
        if (read_) {
            --state_.inflight;
        }
        if (state_.waiters && !state_.inflight) {
            state_.ready.notify_all();
        } else if (state_.waiters && !state_.draining) {
            state_.ready.notify_one();
        }
    }

    bool Concurrent() const { return concurrent_; }

    // The control sequence stays exclusive. Only already pinned, direct physical readers can enter.
    class PublishIo {
    public:
        explicit PublishIo(SessionAccess &control) : control_(control)
        {
            control_.state_.publishing = true;
            control_.lock_.unlock();
        }

        PublishIo(const PublishIo &) = delete;
        PublishIo &operator=(const PublishIo &) = delete;

        ~PublishIo()
        {
            control_.lock_.lock();
            auto &state = control_.state_;
            ++state.draining;
            uint64_t ignored = 0;
            while (state.inflight) {
                control_.Wait(ignored);
            }
            --state.draining;
            state.publishing = false;
        }

    private:
        SessionAccess &control_;
    };

    class Io {
    public:
        explicit Io(SessionAccess *access) : access_(access && access->concurrent_ ? access : nullptr)
        {
            if (access_) {
                access_->lock_.unlock();
            }
        }
        Io(const Io &) = delete;
        Io &operator=(const Io &) = delete;
        ~Io()
        {
            if (access_) {
                access_->lock_.lock();
            }
        }

    private:
        SessionAccess *access_;
    };

private:
    void Wait(uint64_t &blockedNs)
    {
        ++state_.waiters;
        const auto start = Clock::now();
        state_.ready.wait(lock_);
        blockedNs += Elapsed(start);
        --state_.waiters;
    }

    Session &state_;
    std::unique_lock<std::mutex> lock_;
    bool read_;
    bool concurrent_ = false;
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

inline Status ConfirmPackedWrite(const NativeReadReplyPb &ack, uint64_t bytes, size_t rails, NativeReadStats &stats)
{
    CHECK_FAIL_RETURN_STATUS(ack.rpc_write_batches() == 1 && ack.bytes() == bytes && bytes && rails
                                 && rails <= MAX_PACKED_RAILS && ack.read_rail_bytes_size() == static_cast<int>(rails)
                                 && ack.posts() && ack.posts() <= ack.wrs() && ack.wrs() == ack.completed()
                                 && ack.chain_limit() && ack.chain_limit() <= RemoteSegInfo::MAX_PACKED_WR
                                 && ack.wrs() <= ack.rpc_write_spans() && ack.rpc_write_spans() <= bytes
                                 && (ack.wrs() - 1) / ack.chain_limit() < ack.posts(),
                             K_INVALID, "Missing packed WRITE completion");
    uint64_t remaining = bytes;
    for (size_t i = 0; i < rails; ++i) {
        auto n = ack.read_rail_bytes(i);
        CHECK_FAIL_RETURN_STATUS(n <= remaining, K_INVALID, "Invalid packed WRITE rail size");
        remaining -= n;
        stats.railBytes[i] = n;
        stats.rails += n != 0;
    }
    CHECK_FAIL_RETURN_STATUS(!remaining, K_INVALID, "Incomplete packed WRITE");
    stats.bytes = bytes;
    stats.wrs = stats.completed = stats.dstSges = ack.wrs();
    stats.posts = ack.posts();
    stats.postNs = ack.post_ns();
    stats.waitNs = ack.wait_ns();
    stats.chainLimit = ack.chain_limit();
    const bool legacy = !ack.pipeline_cap() && !ack.peak_depth() && !ack.peak_chains() && !ack.peak_outstanding_wrs();
    CHECK_FAIL_RETURN_STATUS(legacy || (ack.pipeline_cap() <= RemoteSegInfo::MAX_PACKED_PIPELINE
                                         && ack.peak_depth() && ack.peak_depth() <= ack.pipeline_cap()
                                         && ack.peak_depth() <= ack.peak_chains() && ack.peak_chains() <= ack.posts()
                                         && ack.peak_chains() <= ack.peak_depth() * stats.rails
                                         && ack.peak_chains() <= ack.peak_outstanding_wrs()
                                         && ack.peak_outstanding_wrs() <= ack.wrs()
                                         && ack.peak_outstanding_wrs() <= ack.peak_chains() * ack.chain_limit()),
                             K_INVALID, "Invalid packed WRITE pipeline acknowledgement");
    stats.pipelineCap = legacy ? 1 : ack.pipeline_cap();
    stats.selectedDepth = legacy ? 1 : ack.peak_depth();
    stats.peakChains = ack.peak_chains();
    stats.peakOutstandingWrs = ack.peak_outstanding_wrs();
    stats.rpcWriteBatches = 1;
    stats.rpcWriteSpans = ack.rpc_write_spans();
    stats.rpcWritePlanNs = ack.rpc_write_plan_ns();
    return Status::OK();
}

class GrantedSpans {
public:
    explicit GrantedSpans(size_t count) { spans_.reserve(count); }

    void Reset()
    {
        spans_.clear();
        total_ = 0;
    }

    Status Append(const NativeReadGrantPb &grant, uint64_t off, uint64_t len)
    {
        CHECK_FAIL_RETURN_STATUS(off < grant.size() && len && len <= grant.size() - off && len <= UINT64_MAX - total_,
                                 K_INVALID, "Invalid native read span");
        spans_.push_back({ grant.urma_info(), off, len, grant.instance_id() });
        total_ += len;
        return Status::OK();
    }

    bool PreferWrite(size_t minimumRuns) const
    {
        if (!minimumRuns || spans_.size() < minimumRuns) {
            return false;
        }
        size_t runs = 0;
        const NativeReadSpan *previous = nullptr;
        for (const auto &span : spans_) {
            if (!previous || &previous->remote != &span.remote || previous->offset + previous->length != span.offset) {
                if (++runs >= minimumRuns) {
                    return true;
                }
            }
            previous = &span;
        }
        return false;
    }

    template <typename Submit>
    Status Read(Session &state, uint64_t capacity, const std::shared_ptr<void> &destination, NativeReadReplyPb &reply,
                Submit &submit, SessionAccess *access)
    {
        CHECK_FAIL_RETURN_STATUS(!state.closed && !state.quarantine && destination && !spans_.empty(),
                                 K_INVALID, "Unavailable native read session");
        CHECK_FAIL_RETURN_STATUS(total_ == capacity, K_INVALID, "Incomplete native read window");
        auto start = Clock::now();
        NativeReadStats stats;
        Status rc;
        try {
            SessionAccess::Io io(access);
            rc = submit(spans_, stats);
        } catch (...) {
            state.Quarantine(destination);
            throw;
        }
        if (!stats.drained) {
            state.Quarantine(destination);
        }
        RETURN_IF_NOT_OK(rc);
        CHECK_FAIL_RETURN_STATUS(!state.quarantine && stats.drained && stats.bytes == total_ && stats.wrs
                                     && stats.completed == stats.wrs,
                                 K_RUNTIME_ERROR, "Missing native READ completion");
        reply.set_read_ns(Elapsed(start));
        reply.set_intervals(spans_.size());
        reply.set_completion_groups(stats.completionGroups);
        reply.set_dst_sges(stats.dstSges);
        reply.set_post_ns(stats.postNs);
        reply.set_wait_ns(stats.waitNs);
        if (stats.trace && stats.posts > 0 && stats.trace->chains == stats.posts) {
            if (!state.traceHistory) {
                state.traceHistory = std::make_unique<urma_read::TraceHistory>();
            }
            state.traceHistory->Record(*stats.trace);
        }
        RecordSchedule(stats, reply);
        reply.set_bytes(total_);
        reply.set_wrs(stats.wrs);
        reply.set_posts(stats.posts);
        reply.set_completed(stats.completed);
        reply.set_rails(stats.rails);
        return Status::OK();
    }

private:
    std::vector<NativeReadSpan> spans_;
    urma_read::ReadVectorCache<NativeReadSpan> scratch_{ &spans_ };
    uint64_t total_ = 0;
};

template <typename Ranges, typename Key, typename Offset, typename Length, typename Submit>
Status Execute(Session &state, const Ranges &ranges, Key key, Offset offset, Length length, uint64_t capacity,
               const std::shared_ptr<void> &destination, NativeReadReplyPb &reply, Submit submit,
               SessionAccess *access = nullptr)
{
    CHECK_FAIL_RETURN_STATUS(!state.closed && !state.quarantine && destination && !ranges.empty(),
                             K_INVALID, "Unavailable native read session");
    GrantedSpans spans(ranges.size());
    auto it = state.bindings.end();
    for (const auto &row : ranges) {
        const auto &name = key(row);
        if (it == state.bindings.end() || it->first != name) {
            it = state.bindings.find(name);
            CHECK_FAIL_RETURN_STATUS(it != state.bindings.end(), K_NOT_FOUND, "Missing native read grant");
        }
        RETURN_IF_NOT_OK(spans.Append(it->second, offset(row), length(row)));
    }
    return spans.Read(state, capacity, destination, reply, submit, access);
}
}  // namespace native_read
}  // namespace object_cache
}  // namespace datasystem
#endif
