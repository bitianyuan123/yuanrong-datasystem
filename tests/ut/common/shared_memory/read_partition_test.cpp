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

#include <algorithm>
#include <vector>
#include <gtest/gtest.h>

#include "datasystem/common/shared_memory/allocator.h"
#include "datasystem/common/rdma/packed_read_export.h"
#include "datasystem/common/shared_memory/read_partition_layout.h"
#include "datasystem/common/shared_memory/shm_unit.h"

namespace datasystem {
namespace {
TEST(ReadPartition, OnlyThePaddingOfTheExportedPagesIsCleared)
{
    constexpr uint8_t old = 0xa5;
    for (uint64_t page : { 4096, 65536 }) {
        std::vector<uint8_t> pool(5 * page, old);
        const auto start = (page - reinterpret_cast<uintptr_t>(pool.data()) % page) % page;
        for (uint64_t bytes : { 1UL, 584UL, page - 1, page, page + 1 }) {
            const auto layout = ReadPartitionLayout::Plan(bytes, 64, 64, page);
            ASSERT_EQ(layout.backing, layout.extent + page);
            for (auto head : { 0UL, 64UL, page - 64 }) {
                std::fill(pool.begin(), pool.end(), old);
                auto base = pool.data() + start + head;
                uint64_t skip = 0;
                ASSERT_TRUE(layout.Place(base, layout.backing, skip));
                auto payload = base + skip + layout.metadata;
                ASSERT_EQ(reinterpret_cast<uintptr_t>(payload) % page, 0u);
                ASSERT_GE(payload - layout.metadata, base);
                ASSERT_LE(payload + layout.extent, base + layout.backing);
                EXPECT_TRUE(std::all_of(base, payload + bytes, [](uint8_t x) { return x == old; }));
                EXPECT_TRUE(std::all_of(payload + bytes, payload + layout.extent, [](uint8_t x) { return x == 0; }));
                EXPECT_TRUE(std::all_of(payload + layout.extent, base + layout.backing, [](uint8_t x) { return x == old; }));
            }
        }
    }
}

TEST(ReadPartition, RejectsInvalidAndOverflowingGeometry)
{
    EXPECT_EQ(ReadPartitionLayout::Plan(0, 64, 64).backing, 0u);
    EXPECT_EQ(ReadPartitionLayout::Plan(UINT64_MAX, 0, 64).backing, 0u);
    EXPECT_EQ(ReadPartitionLayout::Plan(1, UINT64_MAX, 64).backing, 0u);
    EXPECT_EQ(ReadPartitionLayout::Plan(4096, 0, 64, 0).backing, 0u);
    auto layout = ReadPartitionLayout::Plan(584, 64, 64);
    uint64_t skip = 0;
    uint8_t byte = 1;
    EXPECT_FALSE(layout.Place(&byte, layout.backing - 1, skip));
    EXPECT_FALSE(layout.Place(nullptr, layout.backing, skip));
    EXPECT_EQ(byte, 1u);
}

TEST(ReadPartition, LogicalReleaseCannotRecycleAnActivePhysicalLease)
{
    const auto layout = ReadPartitionLayout::Plan(37440, 64, 1);
    std::vector<uint8_t> bytes(layout.backing, 0x55);
    auto owner = std::shared_ptr<ShmOwner>(new ShmOwner(), [](ShmOwner *value) {
        value->pointer = nullptr;
        delete value;
    });
    owner->pointer = bytes.data();
    owner->size = owner->mmapSize = bytes.size();
    std::weak_ptr<ShmOwner> allocation(owner);
    ShmUnit unit;
    EXPECT_FALSE(unit.IsReadPartition(37440, 64));
    ASSERT_TRUE(owner->DistributeReadPartition("tenant$object", layout, unit).IsOk());
    EXPECT_EQ(static_cast<uint8_t *>(unit.GetPointer()), bytes.data() + unit.offset);
    EXPECT_EQ(unit.size, 37504u);
    EXPECT_TRUE(unit.MatchesReadPartition("tenant$object", 37440, 64));
    EXPECT_FALSE(unit.MatchesReadPartition("tenant$other", 37440, 64));
    EXPECT_FALSE(unit.MatchesReadPartition("other$object", 37440, 64));
    EXPECT_FALSE(unit.IsReadPartition(37439, 64));
    EXPECT_FALSE(unit.IsReadPartition(37441, 63));
    EXPECT_FALSE(unit.TakeInitialPayload());
    unit.ExpectInitialPayload();
    EXPECT_TRUE(unit.TakeInitialPayload());
    EXPECT_FALSE(unit.TakeInitialPayload());
    auto lease = unit.ReadPartitionOwner();
    ASSERT_EQ(lease.get(), owner.get());
    auto data = static_cast<uint8_t *>(unit.GetPointer()) + 64;
    ASSERT_EQ(reinterpret_cast<uintptr_t>(data) % ReadPartitionLayout::PageSize(), 0u);
    data[0] = 123;
    owner.reset();
    ASSERT_TRUE(unit.FreeMemory().IsOk());
    EXPECT_FALSE(unit.HasReadPartition());
    EXPECT_EQ(unit.GetPointer(), nullptr);
    EXPECT_FALSE(allocation.expired());
    EXPECT_EQ(data[0], 123);
    ASSERT_TRUE(unit.FreeMemory().IsOk());
    lease.reset();
    EXPECT_TRUE(allocation.expired());
}

class PartitionRail final : public ReadExportEndpoint {
public:
    bool Register(uint64_t base, uint64_t length, ReadExportWire &, void *&handle) override
    {
        address = base;
        extent = length;
        handle = this;
        return true;
    }
    bool Unregister(void *handle) override
    {
        return handle == this && drained;
    }

    uint64_t address = 0;
    uint64_t extent = 0;
    bool drained = false;
};

TEST(ReadPartition, OwnsAndReleasesArenaAllocation)
{
    auto *allocator = memory::Allocator::Instance();
    struct Reset {
        ~Reset()
        {
#ifdef WITH_TESTS
            memory::Allocator::Instance()->ResetForTest();
#else
            memory::Allocator::Instance()->Shutdown();
#endif
        }
    } reset;
    auto init = allocator->Init(64ULL << 20);
    ASSERT_TRUE(init.IsOk()) << init.ToString();
    for (uint64_t bytes : { 584, 37440, 65536 }) {
        const auto layout = ReadPartitionLayout::Plan(bytes, 64, 64);
        auto owner = std::make_shared<ShmOwner>();
        const auto before = allocator->GetMemoryUsage();
        auto rc = owner->AllocateMemory("", layout.backing, false);
        ASSERT_TRUE(rc.IsOk()) << rc.ToString();
        const auto used = allocator->GetMemoryUsage();
        ASSERT_GE(used - before, layout.backing);
        ShmUnit unit;
        ASSERT_TRUE(owner->DistributeReadPartition("object", layout, unit).IsOk());
        owner.reset();
        auto data = reinterpret_cast<uint8_t *>(unit.pointer) + 64;
        ASSERT_EQ(reinterpret_cast<uintptr_t>(data) % layout.page, 0u);
        ASSERT_EQ((unit.offset + 64) % layout.page, 0u);
        auto rail = std::make_shared<PartitionRail>();
        auto budget = std::make_shared<ReadReservationBudget>();
        auto pending = std::make_shared<ReadReservation>();
        ASSERT_TRUE(pending->Prepare(data, bytes, 1, unit.ReadPartitionOwner(),
                                     budget->Reserve(layout.extent, layout.extent, 1), [&](uint32_t) { return rail; }));
        unit.SetReadReservation(std::move(pending));
        ASSERT_EQ(rail->address, reinterpret_cast<uintptr_t>(data));
        ASSERT_EQ(rail->extent, layout.extent);
        std::memset(data, 0x3a, bytes);
        auto lease = unit.GetReadReservation()->Take(data, bytes, 1, unit.ReadPartitionOwner(), std::make_shared<int>(1));
        ASSERT_TRUE(lease && lease->Wire(0));
        ASSERT_TRUE(unit.FreeMemory().IsOk());
        ASSERT_FALSE(lease->Revoke());
        ASSERT_EQ(allocator->GetMemoryUsage(), used);
        ASSERT_EQ(data[0], 0x3a);
        ASSERT_EQ(data[bytes - 1], 0x3a);
        rail->drained = true;
        ASSERT_TRUE(lease->Revoke());
        ASSERT_EQ(allocator->GetMemoryUsage(), before);
    }
}
}  // namespace
}  // namespace datasystem
