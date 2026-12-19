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

#include <algorithm>
#include <cstdint>
#include <limits>
#include <memory>
#include <string>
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
}  // namespace
}  // namespace test
}  // namespace datasystem
