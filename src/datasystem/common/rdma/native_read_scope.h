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

#ifndef DATASYSTEM_COMMON_RDMA_NATIVE_READ_SCOPE_H
#define DATASYSTEM_COMMON_RDMA_NATIVE_READ_SCOPE_H

#include <ostream>

#include "datasystem/common/rdma/native_read_trace.h"

namespace datasystem::urma_read {
// Per-chain sums can overlap on different issuers. Spin time is nested in the wait.
struct ReadSettle {
    uint64_t chains = 0, spins = 0, spinHits = 0, waitCalls = 0;
    uint64_t spinNs = 0, notifyReturn = 0, enter = 0, handoff = 0, erase = 0, after = 0;

    bool Measure(const QueueCapture &capture, uint64_t expected)
    {
        if (chains || capture.samples.empty()) {
            return false;
        }
        for (const auto &s : capture.samples) {
            const auto &c = s.scope;
            const auto ready = std::max(c.selected, c.notify);
            const auto picked = std::max(c.waitBegin, ready);
            const auto reap = c.reapBegin ? c.reapBegin : s.returned;
            const auto done = c.reapBegin ? c.reapEnd : s.returned;
            if (c.selected < s.end || c.selected > c.waitBegin || !c.notify || c.notify < s.poll ||
                picked > reap || reap > done || done > s.returned || c.spinNs > reap - c.waitBegin ||
                (!c.spun && (c.spinHit || c.spinNs))) {
                return false;
            }
            ++chains;
            spins += c.spun;
            spinHits += c.spinHit;
            waitCalls += c.waitCalled;
            spinNs += c.spinNs;
            notifyReturn += s.returned - ready;
            enter += picked - ready;
            handoff += reap - picked;
            erase += done - reap;
            after += s.returned - done;
        }
        return notifyReturn == expected;
    }
};

inline std::ostream &operator<<(std::ostream &log, const ReadSettle &s)
{
    return log << " chains=" << s.chains << " spins=" << s.spins << " spin_hits=" << s.spinHits
               << " wait_calls=" << s.waitCalls << " spin_ns=" << s.spinNs << " notify_return_ns=" << s.notifyReturn
               << " enter_ns=" << s.enter << " handoff_ns=" << s.handoff << " erase_ns=" << s.erase
               << " after_ns=" << s.after;
}

// Only used after all queues have drained. Provider time is nested in post time.
struct ReadScope {
    enum Phase : size_t { PREPARE, EVENT, POST, PROVIDER, WAIT, REAP, PHASES };
    struct Edge {
        uint64_t time;
        Phase phase;
        int delta;
    };
    uint64_t begin = 0, plan = 0, validate = 0, launch = 0, run = 0, report = 0, end = 0;
    uint64_t firstPost = UINT64_MAX, lastPost = 0, lastCqe = 0, lastReturn = 0;
    uint64_t busy = 0, overlap = 0;
    std::array<uint64_t, PHASES> elapsed{};

    bool Measure(const QueueCapture &capture)
    {
        if (!begin || begin > plan || plan > validate || validate > launch || launch > run || run > report ||
            capture.samples.empty() || lastReturn) {
            return false;
        }
        std::vector<Edge> edges;
        edges.reserve(2 * PHASES * capture.samples.size());
        auto add = [&](Phase phase, uint64_t lo, uint64_t hi) {
            if (lo < hi) {
                edges.push_back({ lo, phase, 1 });
                edges.push_back({ hi, phase, -1 });
            }
        };
        for (const auto &s : capture.samples) {
            const auto &c = s.scope;
            const auto reap = c.reapBegin ? c.reapBegin : s.returned;
            const auto reaped = c.reapBegin ? c.reapEnd : s.returned;
            if (c.prepareBegin < run || c.prepareBegin > c.eventBegin || c.eventBegin > c.eventEnd ||
                c.eventEnd > s.begin || s.begin > c.provider.begin || c.provider.begin > c.provider.end ||
                c.provider.end > s.end || s.end > c.waitBegin || c.waitBegin > reap || reap > reaped ||
                reaped > s.returned || s.returned > report || s.poll < s.begin || s.poll > s.returned) {
                return false;
            }
            firstPost = std::min(firstPost, s.begin);
            lastPost = std::max(lastPost, s.end);
            lastCqe = std::max(lastCqe, s.poll);
            lastReturn = std::max(lastReturn, s.returned);
            add(PREPARE, c.prepareBegin, c.eventBegin);
            add(EVENT, c.eventBegin, c.eventEnd);
            add(POST, s.begin, s.end);
            add(PROVIDER, c.provider.begin, c.provider.end);
            add(WAIT, c.waitBegin, reap);
            add(REAP, reap, reaped);
        }
        std::sort(edges.begin(), edges.end(), [](const Edge &a, const Edge &b) { return a.time < b.time; });
        std::array<int, PHASES> active{};
        uint64_t previous = run;
        int workers = 0;
        for (const auto &edge : edges) {
            const auto duration = edge.time - previous;
            if (duration && workers) {
                busy += duration;
                if (workers > 1) {
                    overlap += duration;
                }
                for (size_t i = 0; i < PHASES; ++i) {
                    if (active[i]) {
                        elapsed[i] += duration;
                    }
                }
            }
            previous = edge.time;
            active[edge.phase] += edge.delta;
            if (edge.phase != PROVIDER) {
                workers += edge.delta;
            }
        }
        end = TraceNowNs();
        return end >= report && lastReturn > firstPost;
    }
};

inline std::ostream &operator<<(std::ostream &log, const ReadScope &s)
{
    const auto drained = std::max(s.lastPost, s.lastCqe);
    return log << " setup_ns=" << s.plan - s.begin << " plan_ns=" << s.validate - s.plan
               << " validate_ns=" << s.launch - s.validate << " launch_ns=" << s.run - s.launch
               << " run_ns=" << s.report - s.run << " report_ns=" << s.end - s.report
               << " scope_ns=" << s.end - s.begin << " pre_post_ns=" << s.firstPost - s.run
               << " submit_span_ns=" << s.lastPost - s.firstPost << " cq_drain_ns=" << drained - s.lastPost
               << " return_ns=" << s.lastReturn - drained << " finish_ns=" << s.report - s.lastReturn
               << " queue_ns=" << s.lastReturn - s.firstPost
               << " prepare_union_ns=" << s.elapsed[ReadScope::PREPARE]
               << " event_union_ns=" << s.elapsed[ReadScope::EVENT]
               << " post_union_ns=" << s.elapsed[ReadScope::POST]
               << " provider_union_ns=" << s.elapsed[ReadScope::PROVIDER]
               << " wait_union_ns=" << s.elapsed[ReadScope::WAIT]
               << " reap_union_ns=" << s.elapsed[ReadScope::REAP]
               << " busy_union_ns=" << s.busy << " overlap_ns=" << s.overlap;
}
}  // namespace datasystem::urma_read
#endif
