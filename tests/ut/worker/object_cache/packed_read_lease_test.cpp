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
#include "datasystem/common/rdma/packed_read_export.h"

#include <limits>
#include <thread>
#include <gtest/gtest.h>

namespace datasystem {
namespace test {
namespace {
using namespace object_cache::packed;

class FakeReadRail final : public ReadExportEndpoint {
public:
    bool Register(uint64_t address, uint64_t length, ReadExportWire &wire, void *&handle) override
    {
        base = reinterpret_cast<const uint8_t *>(address);
        size = length;
        handle = this;
        wire.jettyId = 7;
        wire.jettyToken = 0x11223344;
        const uint8_t eid[16] = { 9, 8, 7 };
        wire.Encode(eid, 0x12345678, 0x9abcdef0, address, length, 0x41, 0x778899aa);
        return accept;
    }
    bool Unregister(void *handle) override
    {
        ++calls;
        return handle == this && drained;
    }
    const uint8_t *base = nullptr;
    uint64_t size = 0;
    bool accept = true;
    bool drained = true;
    int calls = 0;
};

std::shared_ptr<void> PartitionPages(size_t size)
{
    void *address = mmap(nullptr, size, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    return address == MAP_FAILED ? nullptr : std::shared_ptr<void>(address, [size](void *p) { munmap(p, size); });
}

TEST(PackedReadLease, TwoIndependentLeasesBorrowOnePartitionUntilLastConfirmedRevoke)
{
    const auto page = ReadExportRegion::Cost(1, 1);
    auto backing = PartitionPages(page);
    auto guardA = std::make_shared<int>(1);
    auto guardB = std::make_shared<int>(2);
    auto first = std::make_shared<FakeReadRail>();
    auto second = std::make_shared<FakeReadRail>();
    std::weak_ptr<void> storage = backing, old = guardA, current = guardB;
    ReadExportRegion a, b;
    ASSERT_TRUE(backing);
    const auto *source = static_cast<uint8_t *>(backing.get());
    ASSERT_FALSE(a.Borrow(source + 1, 19, 1, backing, guardA));
    ASSERT_FALSE(a.Borrow(source, 19, 1, {}, guardA));
    ASSERT_FALSE(a.Borrow(source, 19, 1, backing, {}));
    ASSERT_TRUE(a.Borrow(source, 19, 1, backing, guardA));
    ASSERT_TRUE(b.Borrow(source, 19, 1, backing, guardB));
    ASSERT_TRUE(a.Register(first));
    ASSERT_TRUE(b.Register(second));
    EXPECT_EQ(first->base, source);
    EXPECT_EQ(second->base, source);
    EXPECT_EQ(first->size, page);
    backing.reset();
    guardA.reset();
    guardB.reset();
    ASSERT_TRUE(a.Revoke());
    EXPECT_TRUE(old.expired());
    EXPECT_FALSE(storage.expired());
    EXPECT_NE(b.Wire(0), nullptr);
    EXPECT_EQ(second->calls, 0);
    second->drained = false;
    EXPECT_FALSE(b.Revoke());
    EXPECT_FALSE(storage.expired());
    EXPECT_FALSE(current.expired());
    EXPECT_EQ(b.Wire(0), nullptr);
    second->drained = true;
    EXPECT_TRUE(b.Revoke());
    EXPECT_TRUE(storage.expired());
    EXPECT_TRUE(current.expired());
}

TEST(PackedReadLease, PreRegistrationTransfersExactlyOnceAndChargesBothRails)
{
    const auto cost = ReadExportRegion::Cost(127, 2);
    auto backing = PartitionPages(cost / 2);
    auto guard = std::make_shared<int>(1);
    auto budget = std::make_shared<ReadReservationBudget>();
    auto first = std::make_shared<FakeReadRail>();
    auto second = std::make_shared<FakeReadRail>();
    ReadReservation prepared;
    ASSERT_TRUE(backing);
    auto *source = static_cast<uint8_t *>(backing.get());
    auto rails = [&](uint32_t i) { return i ? second : first; };
    EXPECT_FALSE(budget->Reserve(cost, cost - 1, 1));
    ASSERT_TRUE(prepared.Prepare(source, 127, 2, backing, budget->Reserve(cost, cost, 1), rails));
    EXPECT_FALSE(budget->Reserve(1, cost, 2));
    EXPECT_FALSE(budget->Reserve(cost, 2 * cost, 1));
    source[126] = 0xaf;
    EXPECT_EQ(first->base[126], 0xaf);
    EXPECT_EQ(second->base, source);
    EXPECT_FALSE(prepared.Take(source, 127, 1, backing, guard));
    EXPECT_FALSE(prepared.Take(source, 128, 2, backing, guard));
    EXPECT_FALSE(prepared.Take(source, 127, 2, guard, guard));
    EXPECT_FALSE(prepared.Take(source, 127, 2, backing, {}));
    std::array<std::unique_ptr<ReadExportRegion>, 8> claims;
    std::vector<std::thread> tasks;
    for (auto &claim : claims) {
        tasks.emplace_back([&claim, &prepared, source, backing, guard] {
            claim = prepared.Take(source, 127, 2, backing, guard);
        });
    }
    for (auto &thread : tasks) {
        thread.join();
    }
    size_t winners = 0;
    for (auto &claim : claims) {
        if (claim) {
            ++winners;
            EXPECT_NE(claim->Wire(1), nullptr);
            EXPECT_TRUE(claim->Revoke());
        }
    }
    EXPECT_EQ(winners, 1U);
    EXPECT_TRUE(budget->Reserve(cost, cost, 1));
    EXPECT_EQ(first->calls, 1);
    EXPECT_EQ(second->calls, 1);
}

TEST(PackedReadLease, UnpublishedAndPartiallyPreparedRegionsUnwind)
{
    const auto cost = ReadExportRegion::Cost(32, 2);
    auto budget = std::make_shared<ReadReservationBudget>();
    for (bool success : { false, true }) {
        auto first = std::make_shared<FakeReadRail>();
        auto second = std::make_shared<FakeReadRail>();
        second->accept = success;
        auto backing = PartitionPages(cost / 2);
        std::weak_ptr<void> storage = backing;
        {
            ReadReservation reserved;
            ASSERT_EQ(success, reserved.Prepare(backing.get(), 32, 2, backing, budget->Reserve(cost, cost, 1),
                                                [&](uint32_t i) { return i ? second : first; }));
            backing.reset();
            EXPECT_FALSE(storage.expired());
        }
        EXPECT_TRUE(storage.expired());
        EXPECT_EQ(first->calls, 1);
        EXPECT_EQ(second->calls, 1);
        EXPECT_TRUE(budget->Reserve(cost, cost, 1));
    }
}

TEST(PackedReadLease, DedicatedExportContainsOnlyOneObjectAndZeroPadding)
{
    ReadExportSnapshot snapshot;
    std::vector<uint8_t> source(12288, 0xb7);
    auto first = std::make_shared<FakeReadRail>();
    auto second = std::make_shared<FakeReadRail>();
    ASSERT_TRUE(snapshot.Copy(source.data() + 40, 127, 2));
    ASSERT_TRUE(snapshot.Register(first));
    EXPECT_EQ(snapshot.Wire(0), nullptr);
    ASSERT_TRUE(snapshot.Register(second));
    EXPECT_NE(first->base, source.data() + 40);
    EXPECT_EQ(first->base, second->base);
    EXPECT_EQ(first->size * 2, ReadExportSnapshot::Cost(127, 2));
    EXPECT_EQ(reinterpret_cast<uintptr_t>(first->base) % sysconf(_SC_PAGESIZE), 0U);
    std::fill(source.begin(), source.end(), 0);
    EXPECT_TRUE(std::all_of(first->base, first->base + 127, [](auto v) { return v == 0xb7; }));
    EXPECT_TRUE(std::all_of(first->base + 127, first->base + first->size, [](auto v) { return v == 0; }));
    ASSERT_NE(snapshot.Wire(0), nullptr);
    const auto &raw = snapshot.Wire(0)->segment;
    ASSERT_EQ(raw.size(), 48U);
    EXPECT_EQ(raw.substr(16, 8), std::string("\x12\x34\x56\x78\x9a\xbc\xde\xf0", 8));
    EXPECT_EQ(raw.substr(40), std::string("\0\0\0\x41\x77\x88\x99\xaa", 8));
    EXPECT_NE(snapshot.Wire(1), nullptr);
    EXPECT_EQ(snapshot.Wire(2), nullptr);
    EXPECT_TRUE(snapshot.Revoke());
    EXPECT_EQ(first->calls, 1);
    EXPECT_EQ(second->calls, 1);
    EXPECT_TRUE(snapshot.Revoke());
    EXPECT_EQ(snapshot.Wire(0), nullptr);
}

TEST(PackedReadLease, PartialExportRetainsMemoryUntilEveryRailRevokes)
{
    ReadExportSnapshot snapshot;
    const uint8_t source = 0x8e;
    auto first = std::make_shared<FakeReadRail>();
    auto second = std::make_shared<FakeReadRail>();
    first->drained = false;
    second->accept = false;
    ASSERT_TRUE(snapshot.Copy(&source, 1, 2));
    EXPECT_TRUE(snapshot.Register(first));
    EXPECT_FALSE(snapshot.Register(second));
    EXPECT_EQ(snapshot.Wire(0), nullptr);
    EXPECT_FALSE(snapshot.Revoke());
    EXPECT_EQ(*first->base, source);
    EXPECT_EQ(second->calls, 1);
    first->drained = true;
    EXPECT_TRUE(snapshot.Revoke());
    EXPECT_EQ(first->calls, 2);
    EXPECT_EQ(second->calls, 1);
}

TEST(PackedReadLease, SeparateSessionsCannotObserveOrRetireEachOther)
{
    DirectSessions sessions;
    const std::string s(32, 'd');
    EXPECT_TRUE(ValidDirectSession(s, 4));
    EXPECT_FALSE(ValidDirectSession(s, 5));
    EXPECT_FALSE(ValidDirectSession(s, 0));
    EXPECT_FALSE(ValidDirectSession(std::string(32, 'Z'), 1));
    ASSERT_TRUE(sessions.Enter("client", s, 2, false, "t"));
    EXPECT_FALSE(sessions.Enter("client", s, 2, true, "t"));
    sessions.Leave("client", s);
    EXPECT_FALSE(sessions.Enter("client", s, 1, true, "t"));
    EXPECT_FALSE(sessions.Enter("client", s, 2, true, "other-tenant"));
    EXPECT_FALSE(sessions.Enter("reconnected", s, 2, true, "t"));
    EXPECT_TRUE(sessions.Enter("client", s, 2, true, "t"));
    sessions.Leave("client", s);
    EXPECT_FALSE(sessions.Enter("client", s, 2, false, "t"));
    EXPECT_TRUE(sessions.Enter("client", s, 2, true, "t"));
    sessions.Leave("client", s);
    EXPECT_EQ(sessions.Disconnect("client", [](const auto &) { return true; }), 1U);
    EXPECT_FALSE(sessions.Enter("reconnected", s, 2, true, "t"));
    EXPECT_FALSE(sessions.Enter("client", s, 2, true, "t"));
}

TEST(PackedReadLease, SnapshotBudgetRoundsUpAndRejectsOverflow)
{
    const auto page = static_cast<uint64_t>(sysconf(_SC_PAGESIZE));
    EXPECT_EQ(ReadExportSnapshot::Cost(1, 0), 0U);
    EXPECT_EQ(ReadExportSnapshot::Cost(page + 1, 4), page * 8);
    EXPECT_EQ(ReadExportSnapshot::Cost(1, 5), 0U);
    EXPECT_EQ(ReadExportSnapshot::Cost(0, 1), 0U);
    EXPECT_EQ(ReadExportSnapshot::Cost(UINT64_MAX, 1), 0U);
    EXPECT_EQ(ReadExportSnapshot::Cost(UINT64_MAX / 2, 3), 0U);
}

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
