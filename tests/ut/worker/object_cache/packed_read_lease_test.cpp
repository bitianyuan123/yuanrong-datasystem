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

#include "datasystem/worker/object_cache/packed_read_lease.h"

#include <limits>
#include <thread>
#include <gtest/gtest.h>

namespace datasystem {
namespace test {
namespace {
using namespace object_cache::packed;

struct TestPin {
    uint64_t charge = 256;
    ReadState state = ReadState::PENDING;
};

TEST(PackedReadLease, BudgetAndStaleEraseAreExact)
{
    ReadLedger<TestPin> ledger;
    const ReadLedger<TestPin>::Key id{ "client", "tenant$key" };
    auto a = std::make_shared<TestPin>();
    auto b = std::make_shared<TestPin>();
    EXPECT_FALSE(ledger.Insert(id, a, 0, 1));
    EXPECT_FALSE(ledger.Insert(id, a, 256, 0));
    ASSERT_TRUE(ledger.Insert(id, a, 256, 1));
    EXPECT_FALSE(ledger.Insert(id, b, 512, 2));
    EXPECT_FALSE(ledger.Insert({ "client", "other" }, b, 511, 2));
    EXPECT_FALSE(ledger.Insert({ "client", "other" }, b, 512, 1));
    ledger.Erase(id, a);
    ASSERT_TRUE(ledger.Insert(id, b, 256, 1));
    ledger.Erase(id, a);
    EXPECT_EQ(ledger.Find(id), b);
    ledger.Erase(id, b);
    ledger.Erase(id, b);
    EXPECT_FALSE(ledger.Find(id));
}

TEST(PackedReadLease, SharedBackingIsChargedUntilTheLastPin)
{
    ReadLedger<TestPin> ledger;
    auto first = std::make_shared<TestPin>();
    auto second = std::make_shared<TestPin>();
    int backing = 0;
    ASSERT_TRUE(ledger.Insert({ "c", "a" }, first, 256, 3, &backing));
    ASSERT_TRUE(ledger.Insert({ "c", "b" }, second, 256, 3, &backing));
    ledger.Erase({ "c", "a" }, first);
    EXPECT_FALSE(ledger.Insert({ "c", "c" }, first, 256, 3));
    ledger.Erase({ "c", "b" }, second);
    EXPECT_TRUE(ledger.Insert({ "c", "c" }, first, 256, 3));
}

TEST(PackedReadLease, OversizedReservationsDoNotWrap)
{
    ReadLedger<TestPin> ledger;
    auto full = std::make_shared<TestPin>();
    full->charge = std::numeric_limits<uint64_t>::max();
    ASSERT_TRUE(ledger.Insert({ "c", "a" }, full, full->charge, 2));
    EXPECT_FALSE(ledger.Insert({ "c", "b" }, std::make_shared<TestPin>(), full->charge, 2));
}

TEST(PackedReadLease, ClientRetireWaitsForConcurrentKeys)
{
    ReadLedger<TestPin> ledger;
    ASSERT_TRUE(ledger.Enter("c", { "t$a", "t$b" }));
    std::thread other([&] {
        EXPECT_FALSE(ledger.Enter("c", { "t$c", "t$a" }));
        EXPECT_TRUE(ledger.Enter("c", { "t$c" }));
        EXPECT_TRUE(ledger.Enter("c", { "v$a" }));
        EXPECT_TRUE(ledger.Enter("d", { "t$a" }));
        ledger.Leave("c", { "t$c", "v$a" });
        ledger.Leave("d", { "t$a" });
    });
    other.join();
    std::vector<std::string> keys;
    EXPECT_FALSE(ledger.EnterClient("c", keys));
    EXPECT_TRUE(keys.empty());
    ASSERT_TRUE(ledger.Insert({ "c", "t$a" }, std::make_shared<TestPin>(), 512, 2));
    ASSERT_TRUE(ledger.Insert({ "d", "t$a" }, std::make_shared<TestPin>(), 512, 2));
    ledger.Leave("c", { "t$a", "t$b" });
    ASSERT_TRUE(ledger.EnterClient("c", keys));
    EXPECT_EQ(keys, std::vector<std::string>{ "t$a" });
    EXPECT_FALSE(ledger.Enter("c", { "t$a" }));
    ledger.Leave("c", keys);
}

TEST(PackedReadLease, NoReleaseOfUnconfirmedDmaOrReadAfterLostRelease)
{
    auto a = std::make_shared<TestPin>();
    auto b = std::make_shared<TestPin>();
    std::vector<std::shared_ptr<TestPin>> pair{ a, b };
    a->state = ReadState::READY;
    b->state = ReadState::QUARANTINED;
    EXPECT_FALSE(BeginRetire(pair));
    EXPECT_EQ(a->state, ReadState::READY);
    b->state = ReadState::PENDING;
    EXPECT_TRUE(BeginRetire(pair));
    EXPECT_TRUE(BeginRetire(pair));
    EXPECT_EQ(a->state, ReadState::RETIRING);
    EXPECT_EQ(b->state, ReadState::RETIRING);
}

TEST(PackedReadLease, LateAcquireCannotResurrectRetiredSerial)
{
    RetiredSerials retired;
    EXPECT_TRUE(retired.Contains(0));
    EXPECT_FALSE(retired.Contains(5));
    retired.Mark(5);
    retired.Mark(3);
    retired.Mark(5);
    EXPECT_TRUE(retired.Contains(5));
    EXPECT_TRUE(retired.Contains(3));
    EXPECT_FALSE(retired.Contains(4));
    retired.Mark(20000);
    EXPECT_TRUE(retired.Contains(4));
    EXPECT_TRUE(retired.Contains(5));
    EXPECT_FALSE(retired.Contains(19999));
    EXPECT_FALSE(retired.Contains(20001));
}

TEST(PackedReadLease, PartialSubmissionDrainsEarlierReads)
{
    std::vector<std::vector<uint64_t>> waves;
    auto post = [](int i, std::vector<uint64_t> &keys) {
        if (i == 3) {
            return false;
        }
        keys.push_back(i);
        return true;
    };
    auto drain = [&](std::vector<uint64_t> &keys) {
        waves.push_back(keys);
        return true;
    };
    EXPECT_FALSE(ReadWaves(8, 2, post, drain));
    EXPECT_EQ(waves, (std::vector<std::vector<uint64_t>>{ { 0, 1 }, { 2 } }));
}

TEST(PackedReadLease, WaveFailureStopsIssuingAndRejectsEmptyCompletion)
{
    int posted = 0;
    auto post = [&](int, std::vector<uint64_t> &keys) {
        keys.push_back(++posted);
        return true;
    };
    EXPECT_FALSE(ReadWaves(8, 3, post, [](auto &) { return false; }));
    EXPECT_EQ(posted, 3);
    EXPECT_FALSE(ReadWaves(1, 3, [](int, auto &) { return true; }, [](auto &) { return true; }));
    EXPECT_TRUE(ReadWaves(5, 3, post, [](auto &) { return true; }));
}
}  // namespace
}  // namespace test
}  // namespace datasystem
