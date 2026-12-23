// SPDX-License-Identifier: Apache-2.0

#include <gtest/gtest.h>
#include <atomic>
#include <functional>
#include <future>
#include <thread>
#include "datasystem/client/object_cache/async_release_batch.h"

namespace datasystem {
namespace object_cache {
namespace {
using Queue = AsyncReleaseBatch<unsigned>;
using Batch = Queue::Batch;
using Counters = Queue::Counters;
using Task = std::function<void()>;

TEST(AsyncReleaseBatchTest, DefaultAndBoundedLimit)
{
    EXPECT_EQ(Queue::Parse(nullptr), 0);
    for (auto bad : { "", "0", "-1", "3 ", "65", "12999999999" }) {
        EXPECT_EQ(Queue::Parse(bad), 0);
    }
    EXPECT_EQ(Queue::Parse("1"), 1);
    EXPECT_EQ(Queue::Parse("64"), 64);
}

TEST(AsyncReleaseBatchTest, OnlyPendingSameGenerationAndTransportCoalesce)
{
    Queue queue(3);
    std::vector<Task> jobs;
    std::vector<std::vector<unsigned>> seen;
    const auto now = Queue::Clock::now();
    auto submit = [&](Task task) { jobs.emplace_back(std::move(task)); };
    auto execute = [&](const Batch &batch, Counters &sample) {
        if (batch.keys.size() == 3) {
            EXPECT_EQ(batch.deadline, now + std::chrono::microseconds(100));
        }
        Queue::Release(batch, sample, [](bool) { return true; }, [](unsigned key) { return key != 3; },
                       [&](const auto &keys) {
                           seen.emplace_back(keys);
                           return true;
                       });
    };
    for (auto key : { 1U, 3U, 1U, 4U }) {
        queue.Dispatch(key, 1, true, now, key == 3 ? 100 : 200, submit, execute);
    }
    queue.Dispatch(5, 2, true, now, 200, submit, execute);
    queue.Dispatch(6, 2, false, now, 200, submit, execute);
    ASSERT_EQ(jobs.size(), 4);
    for (auto &job : jobs) {
        job();
    }
    auto stats = queue.Drain();
    EXPECT_EQ(stats.keys, 6);
    EXPECT_EQ(stats.tasks, 4);
    EXPECT_EQ(stats.peak, 3);
    EXPECT_EQ(stats.retained, 1);
    EXPECT_EQ(stats.sent, 5);
    EXPECT_EQ(stats.calls, 4);
    EXPECT_EQ(seen, (std::vector<std::vector<unsigned>>{ { 1, 1 }, { 4 }, { 5 }, { 6 } }));
}

TEST(AsyncReleaseBatchTest, StaleVersionAndPartialFailureNeverRetry)
{
    for (int cutoff : { 0, 1, 2 }) {
        int checks = 0, decrements = 0, calls = 0;
        Counters stats;
        Queue::Release(
            Batch{ 11, true, {}, {}, { 21, 22 } }, stats, [&](bool sending) {
                EXPECT_EQ(sending, checks != 0);
                return checks++ < cutoff;
            },
            [&](unsigned) {
                ++decrements;
                return true;
            },
            [&](const auto &) {
                ++calls;
                return false;
            });
        EXPECT_EQ(decrements, cutoff ? 2 : 0);
        EXPECT_EQ(calls, cutoff == 2 ? 1 : 0);
        EXPECT_EQ(stats.stale, cutoff == 2 ? 0 : 2);
        EXPECT_EQ(stats.errors, cutoff == 2 ? 1 : 0);
    }
}

TEST(AsyncReleaseBatchTest, StartedTaskSealedAndDrainWaitsForCompletion)
{
    Queue queue(8);
    std::vector<Task> jobs;
    std::promise<void> started, permit;
    auto ready = started.get_future();
    auto block = permit.get_future();
    auto submit = [&](Task task) { jobs.emplace_back(std::move(task)); };
    auto run = [&](const Batch &batch, Counters &) {
        if (batch.keys.front() == 7) {
            started.set_value();
            block.wait();
        }
        EXPECT_EQ(batch.keys.size(), 1);
    };
    queue.Dispatch(7, 3, true, Queue::Clock::now(), 100, submit, run);
    std::thread first(jobs.at(0));
    ready.wait();
    queue.Dispatch(8, 3, true, Queue::Clock::now(), 100, submit, run);
    EXPECT_EQ(jobs.size(), 2);
    if (jobs.size() == 2) {
        jobs[1]();
    }
    auto drained = std::async(std::launch::async, [&] { return queue.Drain(); });
    EXPECT_EQ(drained.wait_for(std::chrono::milliseconds(1)), std::future_status::timeout);
    permit.set_value();
    first.join();
    EXPECT_EQ(drained.get().tasks, 2);
}

TEST(AsyncReleaseBatchTest, InstrumentOnlyAndUnsupportedTransportsStaySingle)
{
    Queue queue(1);
    queue.Legacy();
    std::vector<Task> jobs;
    for (auto key : { 1U, 2U }) {
        queue.Dispatch(key, 1, false, Queue::Clock::now(), 100, [&](Task job) { jobs.push_back(job); },
                       [](const Batch &batch, Counters &) { EXPECT_EQ(batch.keys.size(), 1); });
    }
    ASSERT_EQ(jobs.size(), 2);
    for (const auto &job : jobs) {
        job();
    }
    auto stats = queue.Drain();
    EXPECT_EQ(stats.single, 1);
    EXPECT_EQ(stats.tasks, 2);
    EXPECT_EQ(stats.peak, 1);
}

TEST(AsyncReleaseBatchTest, SubmissionOutsideMutexSupportsInlineExecution)
{
    Queue queue(4);
    unsigned released = 0;
    queue.Dispatch(1, 1, true, Queue::Clock::now(), 1, [](Task job) { job(); },
                   [&](const Batch &, Counters &) { ++released; });
    EXPECT_EQ(released, 1);
    EXPECT_EQ(queue.Drain().submitFallback, 0);
}

TEST(AsyncReleaseBatchTest, FailedSubmissionBeforeOrAfterEnqueueOnlyReleasesOnce)
{
    Queue queue(4);
    std::vector<Task> jobs;
    unsigned released = 0;
    auto run = [&](const Batch &batch, Counters &) { released += batch.keys.size(); };
    for (bool enqueue : { false, true }) {
        auto fail = [&](Task job) {
            if (enqueue) {
                jobs.push_back(job);
            }
            throw std::runtime_error("scheduler rejected");
        };
        queue.Dispatch(1, 1, true, Queue::Clock::now(), 1, fail, run);
    }
    ASSERT_EQ(jobs.size(), 1);
    jobs[0]();
    EXPECT_EQ(released, 2);
    EXPECT_EQ(queue.Drain().submitFallback, 2);
    auto throwing = [](const Batch &, Counters &) { throw std::runtime_error("failed RPC"); };
    queue.Dispatch(1, 1, true, Queue::Clock::now(), 1, [&](Task t) { jobs.push_back(t); }, throwing);
    ASSERT_EQ(jobs.size(), 2);
    EXPECT_THROW(jobs[1](), std::runtime_error);
    EXPECT_EQ(queue.Drain().errors, 1);
}
}  // namespace
}  // namespace object_cache
}  // namespace datasystem
