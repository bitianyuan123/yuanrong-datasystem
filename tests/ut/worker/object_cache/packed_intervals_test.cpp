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

#include "datasystem/worker/object_cache/packed_intervals.h"
#include "datasystem/worker/object_cache/packed_gather.h"

#include <algorithm>
#include <cstdint>
#include <limits>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include <google/protobuf/repeated_field.h>
#include <gtest/gtest.h>

#include "datasystem/common/util/raii.h"

namespace datasystem {
namespace test {
namespace {
namespace packed = object_cache::packed;

struct PackedRequest {
    std::vector<std::string> keys;
    google::protobuf::RepeatedField<uint32_t> counts;
    google::protobuf::RepeatedField<uint64_t> offsets;
    google::protobuf::RepeatedField<uint64_t> sizes;
    std::vector<packed::Group> groups;

    void AddKey(uint64_t bytes, uint32_t count)
    {
        constexpr size_t hexDigits = 64;
        auto id = std::to_string(keys.size());
        keys.emplace_back("hs1." + std::string(hexDigits, 'a') + ".m.data2." + std::string(hexDigits - id.size(), '0')
                          + id + "." + std::to_string(bytes) + "." + std::string(hexDigits, 'f'));
        counts.Add(count);
    }

    void AddSpan(uint64_t offset, uint64_t bytes)
    {
        offsets.Add(offset);
        sizes.Add(bytes);
    }

    Status Validate()
    {
        groups.clear();
        return packed::Validate(static_cast<int>(keys.size()), counts, offsets, sizes,
                                [this](int i) -> const std::string & { return keys[i]; }, groups);
    }
};

TEST(PackedIntervalsTest, CoalescesOnlyAdjacentRangesOfOneObjectBeforeWrPartitioning)
{
    std::vector<LocalSgeInfo> spans;
    for (uint64_t i = 0; i < 64; ++i) {
        packed::AppendGatherSpan(spans, { 1024, 4096, 1088, i * 8, 8, 16 }, i != 0);
    }
    ASSERT_EQ(spans.size(), 1u);
    EXPECT_EQ(spans[0].writeSize, 512u);
    packed::AppendGatherSpan(spans, { 1024, 4096, 1088, 520, 8, 16 }, true);
    packed::AppendGatherSpan(spans, { 1024, 4096, 1088, 528, 8, 16 }, false);
    packed::AppendGatherSpan(spans, { 1024, 4096, 1152, 536, 8, 16 }, true);
    packed::AppendGatherSpan(spans, { 1024, 8192, 1152, 544, 8, 16 }, true);
    ASSERT_EQ(spans.size(), 5u);
    EXPECT_EQ(spans[1].readOffset, 520u);
    EXPECT_EQ(spans[1].writeSize, 8u);
}

TEST(PackedIntervalsTest, SgeAndPostLimitsAreIndependentAndCannotGrowTheStack)
{
    std::vector<LocalSgeInfo> spans(257, { 1024, 4096, 1088, 0, 1, 16 });
    auto batches = [&](uint32_t sge, uint32_t chain) {
        std::vector<size_t> sizes;
        auto submit = [&](const auto &batch) {
            sizes.push_back(batch.size());
            return Status::OK();
        };
        auto rc = packed::SubmitGatherBatches(spans, { sge, chain, 0, 4096 }, spans.size(), submit);
        EXPECT_TRUE(rc.IsOk());
        return sizes;
    };
    EXPECT_EQ(batches(13, 20), (std::vector<size_t>{ 256, 1 }));
    EXPECT_EQ(batches(13, 32), (std::vector<size_t>{ 256, 1 }));
    EXPECT_EQ(batches(4, 32), (std::vector<size_t>{ 128, 128, 1 }));
    EXPECT_EQ(batches(8, 16), (std::vector<size_t>{ 128, 128, 1 }));
    EXPECT_EQ(batches(1, 1).size(), 257u);
    RemoteSegInfo target{};
    EXPECT_EQ(target.GatherSgeLimit(), 13u);
    EXPECT_TRUE(target.ValidGatherCount(257));
    target.packedSgeLimit = 1;
    EXPECT_TRUE(target.ValidGatherCount(32));
    EXPECT_FALSE(target.ValidGatherCount(33));
    target.packedSgeLimit = 14;
    EXPECT_FALSE(target.ValidGatherCount(1));
}

TEST(PackedIntervalsTest, SplitsAtWriteByteLimitWithoutSendingGaps)
{
    std::vector<LocalSgeInfo> spans{ { 1024, 4096, 1088, 7, 20, 16 }, { 1024, 4096, 1088, 32, 7, 16 } };
    std::vector<uint64_t> offsets;
    auto submit = [&](const auto &batch) {
        uint64_t bytes = 0;
        for (const auto &span : batch) {
            bytes += span.writeSize;
            for (uint64_t i = 0; i < span.writeSize; ++i) {
                offsets.emplace_back(span.readOffset + i);
            }
        }
        EXPECT_LE(bytes, 8u);
        return Status::OK();
    };
    ASSERT_TRUE(packed::SubmitGatherBatches(spans, { 4, 16, 2, 8 }, 27, submit).IsOk());
    ASSERT_EQ(offsets.size(), 27u);
    for (uint64_t i = 0; i < offsets.size(); ++i) {
        EXPECT_EQ(offsets[i], i < 20 ? i + 7 : i + 12);
    }
}

TEST(PackedIntervalsTest, InvalidGatherConfigurationAndSubmitFailureStopNewPosts)
{
    std::vector<LocalSgeInfo> spans(8, { 1024, 4096, 1088, 0, 1, 16 });
    size_t calls = 0;
    auto submit = [&](const auto &) {
        return ++calls == 2 ? Status(K_RUNTIME_ERROR, "test failure") : Status::OK();
    };
    const packed::GatherLimits invalid[] = { { 0, 1, 0, 8 }, { 14, 1, 0, 8 }, { 1, 0, 0, 8 },
                                             { 1, 33, 0, 8 }, { 1, 1, 3, 8 }, { 1, 1, 0, 0 } };
    for (const auto &limits : invalid) {
        EXPECT_TRUE(packed::SubmitGatherBatches(spans, limits, 8, submit).IsError());
    }
    EXPECT_EQ(calls, 0u);
    EXPECT_TRUE(packed::SubmitGatherBatches(spans, { 1, 2, 1, 8 }, 8, submit).IsError());
    EXPECT_EQ(calls, 2u);
}

TEST(PackedIntervalsTest, CopyUsesOnlyItsOwnGroupAndSkipsMetadata)
{
    PackedRequest req;
    req.AddKey(8, 1);
    req.AddSpan(6, 2);
    req.AddKey(16, 3);
    req.AddSpan(0, 2);
    req.AddSpan(2, 1);
    req.AddSpan(14, 2);
    req.keys[1] = "tenant$" + req.keys[1];
    ASSERT_TRUE(req.Validate().IsOk());
    ASSERT_EQ(req.groups.size(), 2u);
    EXPECT_EQ(req.groups[0].first, 0);
    EXPECT_EQ(req.groups[0].bytes, 2u);
    const auto &group = req.groups[1];
    EXPECT_EQ(group.first, 1);
    EXPECT_EQ(group.count, 3);
    EXPECT_EQ(group.bytes, 5u);

    std::string backing = "metaabcdefghijklmnop";
    packed::Source source;
    source.meta = 4;
    source.unit = std::make_shared<ShmUnit>();
    source.unit->size = backing.size();
    Raii detach([&source] { source.unit->pointer = nullptr; });
    source.unit->pointer = backing.data();
    RpcMessage payload;
    ASSERT_TRUE(packed::Copy(source, group, req.offsets, req.sizes, payload).IsOk());
    ASSERT_EQ(payload.Size(), group.bytes);
    backing[4] = 'X';
    EXPECT_EQ(std::string(static_cast<const char *>(payload.Data()), payload.Size()), "abcop");
}

TEST(PackedIntervalsTest, MixedIndexedAndExactMemoryObjectsRequireCanonicalBounds)
{
    PackedRequest req;
    req.AddKey(16, 1);
    req.AddSpan(0, 2);
    req.AddKey(16, 2);
    req.AddSpan(1, 1);
    req.AddSpan(13, 3);
    auto &key = req.keys.back();
    const auto pos = key.find(".m.data2.");
    ASSERT_NE(pos, std::string::npos);
    key.replace(pos, sizeof(".m.data2.") - 1, ".m.data3.");
    ASSERT_TRUE(req.Validate().IsOk());
    EXPECT_EQ(req.groups.back().bytes, 4u);
    req.sizes.Set(2, 4);
    EXPECT_EQ(req.Validate().GetCode(), K_INVALID);
    req.sizes.Set(2, 3);
    for (const auto *bad : { ".p.data3.", ".m.data4.", ".m.data1." }) {
        key.replace(pos, sizeof(".m.data3.") - 1, bad);
        EXPECT_EQ(req.Validate().GetCode(), K_INVALID);
    }
}

TEST(PackedIntervalsTest, RejectsMissingTrailingOrMismatchedFields)
{
    PackedRequest req;
    EXPECT_EQ(req.Validate().GetCode(), K_INVALID);
    req.AddKey(16, 1);
    EXPECT_EQ(req.Validate().GetCode(), K_INVALID);
    req.offsets.Add(0);
    EXPECT_EQ(req.Validate().GetCode(), K_INVALID);
    req.sizes.Add(1);
    ASSERT_TRUE(req.Validate().IsOk());
    req.AddSpan(3, 1);
    EXPECT_EQ(req.Validate().GetCode(), K_INVALID);
    req.counts.Set(0, 0);
    EXPECT_EQ(req.Validate().GetCode(), K_INVALID);
    req.counts.Set(0, 3);
    EXPECT_EQ(req.Validate().GetCode(), K_INVALID);
    req.counts.Set(0, 2);
    req.counts.Add(1);
    EXPECT_EQ(req.Validate().GetCode(), K_INVALID);
}

TEST(PackedIntervalsTest, RejectsRepeatKeysLegacyKeysAndDurableKeys)
{
    PackedRequest req;
    for (int i = 0; i < 2; ++i) {
        req.AddKey(16, 1);
        req.AddSpan(0, 1);
    }
    ASSERT_TRUE(req.Validate().IsOk());
    req.keys[1] = req.keys[0];
    EXPECT_EQ(req.Validate().GetCode(), K_INVALID);
    req.keys[1].replace(req.keys[1].find(".m."), 3, ".p.");
    EXPECT_EQ(req.Validate().GetCode(), K_INVALID);
    req.keys[1] = "unindexed";
    EXPECT_EQ(req.Validate().GetCode(), K_INVALID);
}

TEST(PackedIntervalsTest, RejectsOverlapDescendingOrderTruncationAndOverflow)
{
    PackedRequest req;
    req.AddKey(16, 2);
    req.AddSpan(4, 4);
    req.AddSpan(8, 8);
    ASSERT_TRUE(req.Validate().IsOk());
    for (uint64_t offset : { 0u, 7u, 9u, 16u }) {
        req.offsets.Set(1, offset);
        EXPECT_EQ(req.Validate().GetCode(), K_INVALID) << offset;
    }
    req.offsets.Set(1, 8);
    req.sizes.Set(1, 0);
    EXPECT_EQ(req.Validate().GetCode(), K_INVALID);
    PackedRequest large;
    constexpr auto max = std::numeric_limits<uint64_t>::max();
    large.AddKey(max, 1);
    large.AddSpan(max - 1, 1);
    ASSERT_TRUE(large.Validate().IsOk());
    large.sizes.Set(0, 2);
    EXPECT_EQ(large.Validate().GetCode(), K_INVALID);
}

TEST(PackedIntervalsTest, EnforcesPerKeyAndRequestRangeLimitsIndependently)
{
    PackedRequest one;
    one.AddKey(packed::MAX_PER_KEY + 1, packed::MAX_PER_KEY);
    for (uint32_t i = 0; i < packed::MAX_PER_KEY; ++i) {
        one.AddSpan(i, 1);
    }
    ASSERT_TRUE(one.Validate().IsOk());
    one.AddSpan(packed::MAX_PER_KEY, 1);
    one.counts.Set(0, packed::MAX_PER_KEY + 1);
    EXPECT_EQ(one.Validate().GetCode(), K_INVALID);

    PackedRequest many;
    for (int remaining = packed::MAX_RANGES; remaining > 0;) {
        const int count = std::min(remaining, static_cast<int>(packed::MAX_PER_KEY));
        many.AddKey(count, count);
        for (int j = 0; j < count; ++j) {
            many.AddSpan(j, 1);
        }
        remaining -= count;
    }
    ASSERT_TRUE(many.Validate().IsOk());
    many.AddKey(1, 1);
    many.AddSpan(0, 1);
    EXPECT_EQ(many.Validate().GetCode(), K_INVALID);
}

TEST(PackedIntervalsTest, ByteBudgetIsSharedAcrossKeys)
{
    PackedRequest req;
    req.AddKey(packed::MAX_BYTES, 1);
    req.AddSpan(0, packed::MAX_BYTES - 1);
    req.AddKey(2, 1);
    req.AddSpan(0, 1);
    ASSERT_TRUE(req.Validate().IsOk());
    req.sizes.Set(1, 2);
    EXPECT_EQ(req.Validate().GetCode(), K_INVALID);
}

TEST(PackedIntervalsTest, BoundsHelpersAndExecutesTheTailOnTheCaller)
{
    std::vector<size_t> visits(17);
    size_t submitted = 0;
    auto submit = [&](auto work) {
        ++submitted;
        work();
        return true;
    };
    auto fetch = [](size_t &visit, bool helper) {
        visit += helper ? 1 : 2;
        return Status::OK();
    };
    ASSERT_TRUE(packed::FetchOwners(visits, 100, submit, fetch).IsOk());
    EXPECT_EQ(submitted, 14u);
    EXPECT_EQ(std::count(visits.begin(), visits.end(), 1), 14);
    EXPECT_EQ(std::count(visits.begin(), visits.end(), 2), 3);
}

TEST(PackedIntervalsTest, SaturatedPoolDoesNotDropOrDuplicateAnOwner)
{
    std::vector<int> routes{ 0, 1, 2, 3, 4 };
    std::vector<int> order;
    size_t attempts = 0;
    auto submit = [&](auto work) {
        if (++attempts == 1) {
            work();
            return true;
        }
        return false;
    };
    auto fetch = [&](int index, bool helper) {
        EXPECT_EQ(helper, index == 0);
        order.push_back(index);
        return Status::OK();
    };
    ASSERT_TRUE(packed::FetchOwners(routes, 4, submit, fetch).IsOk());
    EXPECT_EQ(order, routes);
}

TEST(PackedIntervalsTest, DrainsConcurrentOwnersBeforeReturningLocalFailure)
{
    std::vector<int> routes{ 0, 1, 2 };
    std::promise<void> release;
    auto ready = release.get_future();
    std::thread runner;
    bool finished = false;
    auto submit = [&](auto work) {
        runner = std::thread(std::move(work));
        return true;
    };
    auto fetch = [&](int index, bool helper) {
        if (helper) {
            ready.wait();
            finished = true;
            return Status::OK();
        }
        EXPECT_EQ(index, 1);
        release.set_value();
        return Status(K_INVALID, "caller failed");
    };
    auto result = packed::FetchOwners(routes, 2, submit, fetch);
    EXPECT_TRUE(finished);
    runner.join();
    EXPECT_EQ(result.GetCode(), K_INVALID);
}

TEST(PackedIntervalsTest, DrainsAfterExceptionAndStopsBeforeTheNextWave)
{
    std::vector<int> routes{ 0, 1, 2, 3 };
    std::vector<int> order;
    auto submit = [](auto work) {
        work();
        return true;
    };
    auto fetch = [&](int index, bool helper) {
        order.push_back(index);
        if (helper) {
            throw std::runtime_error("owner failed");
        }
        return Status::OK();
    };
    EXPECT_EQ(packed::FetchOwners(routes, 2, submit, fetch).GetCode(), K_RUNTIME_ERROR);
    EXPECT_EQ(order, std::vector<int>({ 0, 1 }));
    auto stop = [](auto) -> bool { throw std::runtime_error("shutdown"); };
    EXPECT_EQ(packed::FetchOwners(routes, 2, stop, fetch).GetCode(), K_RUNTIME_ERROR);
    EXPECT_EQ(order.size(), 2u);
}
}  // namespace
}  // namespace test
}  // namespace datasystem
