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

#ifndef DATASYSTEM_COMMON_RDMA_NATIVE_READ_SUBMIT_H
#define DATASYSTEM_COMMON_RDMA_NATIVE_READ_SUBMIT_H

#include <functional>
#include "tbb/parallel_for.h"
#include "tbb/task_arena.h"
#include "datasystem/common/rdma/native_read_pipeline.h"
#include "datasystem/common/rdma/native_read_executor.h"
#include "datasystem/common/rpc/api_deadline.h"

namespace datasystem::urma_read {
template <class Work>
bool LaunchPipelines(size_t n, size_t submitters, int64_t budgetMs, Work work, PipelineWorkers *workers = nullptr)
{
    using Clock = std::chrono::steady_clock;
    const auto start = Clock::now();
    const std::function<int64_t()> remaining = [=] {
        const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(Clock::now() - start).count();
        return std::max<int64_t>(0, budgetMs - elapsed);
    };
    auto invoke = [&](size_t rank) {
        ApiDeadlineGuard guard(std::max<int64_t>(1, remaining()));
        work(rank, remaining);
    };
    if (workers && workers->TryRun(n, invoke)) {
        return true;
    }
    static tbb::task_arena arena(static_cast<int>(submitters));
    arena.execute([&] {
        tbb::task_group_context isolated(tbb::task_group_context::isolated);
        tbb::parallel_for(size_t{ 0 }, n, invoke, tbb::simple_partitioner{}, isolated);
    });
    return false;
}

template <typename Post>
void SubmitParallel(PostTask<Status> *tasks, size_t n, size_t submitters, int64_t remainingMs, NativeReadStats &stats,
                    Post post)
{
    using Clock = std::chrono::steady_clock;
    const auto start = Clock::now();
    const bool profile = static_cast<bool>(stats.trace);
    static tbb::task_arena arena(static_cast<int>(submitters));
    arena.execute([&] {
        tbb::task_group_context isolated(tbb::task_group_context::isolated);
        tbb::parallel_for(size_t{ 0 }, n, [&](size_t i) {
            for (auto *task = tasks + i; task; task = task->next) {
                const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(Clock::now() - start).count();
                if (remainingMs <= elapsed) {
                    task->result = Status(K_URMA_WAIT_TIMEOUT, "Deadline before parallel READ post");
                } else {
                    ApiDeadlineGuard guard(remainingMs - elapsed);
                    const auto cpu = profile ? ThreadTimeNs() : 0;
                    task->enter = TraceNowNs();
                    task->result = post(*task);
                    task->leave = TraceNowNs();
                    if (profile) {
                        task->cpuNs = ThreadElapsedNs(cpu);
                    }
                }
                if (task->result.IsError() || (task->out && task->out->blockedCredits)) {
                    for (auto *rest = task->next; rest; rest = rest->next) {
                        rest->skipped = true;
                    }
                    break;
                }
            }
        }, tbb::simple_partitioner{}, isolated);
    });
    stats.postNs += std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() - start).count();
    for (size_t i = 0; i < n; ++i) {
        for (auto *t = tasks + i; t && !t->skipped; t = t->next) {
            if (profile) {
                stats.trace->postCpuNs += t->cpuNs;
                if (t->out && t->out->blockedCredits && !t->out->count) {
                    stats.trace->creditRetryNs += t->leave - t->enter;
                    stats.trace->creditRetryCpuNs += t->cpuNs;
                }
            }
            if (stats.peakPosters >= n || !t->enter || t->enter >= t->leave) {
                continue;
            }
            uint32_t overlapping = 0;
            for (size_t j = 0; j < n; ++j) {
                for (auto *other = tasks + j; other && other->enter <= t->enter; other = other->next) {
                    if (t->enter < other->leave) {
                        ++overlapping;
                        break;
                    }
                }
            }
            stats.peakPosters = std::max(stats.peakPosters, overlapping);
        }
    }
}
}  // namespace datasystem::urma_read
#endif
