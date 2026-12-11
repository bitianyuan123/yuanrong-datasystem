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

#include "harness.h"

#include "hisparse_onload/layout.h"

namespace {
using datasystem::hisparse_onload::RowLayout;

constexpr int64_t ROW_BYTES = 1152;
constexpr int64_t PAGE_BYTES = 64 * ROW_BYTES;
constexpr int64_t BLOCK_ROWS = 256;
constexpr int64_t BLOCK_BYTES = BLOCK_ROWS * ROW_BYTES;
}

TEST(Layout, LinearRowAndPageOffsets)
{
    const RowLayout layout = RowLayout::Linear(64, ROW_BYTES);
    EXPECT_TRUE(layout.Validate().IsOk());
    int64_t address = 0;
    EXPECT_TRUE(layout.LinearAddress(1000, 89, 36, 0, 1000 + 90 * PAGE_BYTES, &address).IsOk());
    EXPECT_EQ(address, 1000 + 89 * PAGE_BYTES + 36 * ROW_BYTES);
    EXPECT_EQ(layout.PageOffset(89), 89 * PAGE_BYTES);
}

TEST(Layout, HotTensorBlockPadding)
{
    RowLayout layout = RowLayout::Linear(64, ROW_BYTES);
    layout.blockStride = BLOCK_BYTES;
    EXPECT_TRUE(layout.Validate().IsOk());
    int64_t address = 0;
    EXPECT_TRUE(layout.LinearAddress(0, 2631 / 64, 2631 % 64, 0, 42 * BLOCK_BYTES, &address).IsOk());
    EXPECT_EQ(address, 41 * BLOCK_BYTES + 7 * ROW_BYTES);
    EXPECT_TRUE(layout.LinearAddress(0, 42, 0, 0, 42 * BLOCK_BYTES, &address).IsError());
}

TEST(Layout, CompressedPageKeepsScalePlaneSeparate)
{
    const RowLayout layout = RowLayout::DeepSeekV4C4();
    EXPECT_TRUE(layout.Validate().IsOk());
    int64_t address = 0;
    EXPECT_TRUE(layout.BoundAddress(0, 37440, 0, 1, &address).IsOk());
    EXPECT_EQ(address, 36864);
    EXPECT_TRUE(layout.BoundAddress(0, 37440, 63, 1, &address).IsOk());
    EXPECT_EQ(address, 36864 + 63 * 8);
    EXPECT_TRUE(layout.BoundAddress(0, 37440, 64, 1, &address).IsError());
    EXPECT_TRUE(layout.BoundAddress(0, 37376, 63, 1, &address).IsOk());
    EXPECT_TRUE(layout.BoundAddress(0, 37375, 63, 1, &address).IsError());
}

TEST(Layout, RejectsOverlappingPlanes)
{
    RowLayout layout = RowLayout::DeepSeekV4C4();
    layout.segments[1].offset = 576;
    EXPECT_TRUE(layout.Validate().IsError());
}

TEST(Layout, RejectsShortPagesAndStrides)
{
    RowLayout layout = RowLayout::DeepSeekV4C4();
    layout.pageBytes = 37375;
    EXPECT_TRUE(layout.Validate().IsError());
    layout = RowLayout::Linear(64, ROW_BYTES);
    layout.pageStride = layout.pageBytes - 1;
    EXPECT_TRUE(layout.Validate().IsError());
    layout.blockStride = layout.pageBytes - 1;
    layout.pageStride = layout.pageBytes;
    EXPECT_TRUE(layout.Validate().IsError());
}

TEST(Layout, RejectsOverflowingDimensions)
{
    RowLayout layout;
    layout.pageTokens = INT64_MAX / 2;
    layout.pageBytes = INT64_MAX;
    layout.pageStride = INT64_MAX;
    layout.blockStride = INT64_MAX;
    layout.segmentCount = 1;
    layout.segments[0] = datasystem::hisparse_onload::Segment{ 0, ROW_BYTES, ROW_BYTES };
    EXPECT_TRUE(layout.Validate().IsError());
    layout.pageTokens = 64;
    EXPECT_TRUE(layout.Validate().IsOk());
    int64_t address = 0;
    EXPECT_TRUE(layout.LinearAddress(INT64_MAX - 8, 1, 63, 0, INT64_MAX, &address).IsError());
}
