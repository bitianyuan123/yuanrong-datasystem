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

#include <vector>

#include "hisparse_onload/compact.h"

namespace {
using datasystem::hisparse_onload::CompactResult;
using datasystem::hisparse_onload::SegmentedPlan;

constexpr int64_t UNUSED = -1;
constexpr int64_t LOCAL = 1;
constexpr int64_t NOT_LOCAL = 0;
}

TEST(CompactByReach, SplitsTheSelectedRowsAndKeepsTheirPositions)
{
    const int64_t width = 3;
    const int64_t src[] = { 3, 0, UNUSED, 2, UNUSED, UNUSED };
    const int64_t dst[] = { 7, 2, UNUSED, 5, UNUSED, UNUSED };
    const int64_t counts[] = { 2, 1 };
    const uint8_t reach[] = { LOCAL, NOT_LOCAL };
    const SegmentedPlan plan{ src, dst, counts, 2, width };
    CompactResult result;
    EXPECT_TRUE(datasystem::hisparse_onload::CompactByReach(plan, reach, 2, 2, &result).IsOk());
    ASSERT_EQ(result.readySrc.size(), 1);
    EXPECT_EQ(result.readySrc[0], 0);
    EXPECT_EQ(result.readyDst[0], 2);
    EXPECT_EQ(result.readyPositions[0], 1);
    ASSERT_EQ(result.pendingSrc.size(), 2);
    EXPECT_EQ(result.pendingSrc[0], 3);
    EXPECT_EQ(result.pendingSrc[1], 2);
    EXPECT_EQ(result.pendingPositions[0], 0);
    EXPECT_EQ(result.pendingPositions[1], 3);
    EXPECT_EQ(result.readyCounts[0], 1);
    EXPECT_EQ(result.readyCounts[1], 0);
    EXPECT_EQ(result.pendingCounts[0], 1);
    EXPECT_EQ(result.pendingCounts[1], 1);
}

TEST(CompactByReach, RejectsRowsWithoutAPageVerdict)
{
    const int64_t src[] = { 3, 0 };
    const int64_t dst[] = { 7, 2 };
    const SegmentedPlan plan{ src, dst, nullptr, 1, 2 };
    CompactResult result;
    const uint8_t reach[] = { LOCAL };
    EXPECT_TRUE(datasystem::hisparse_onload::CompactByReach(plan, reach, 1, 2, &result)
                    .Is(datasystem::hisparse_onload::StatusCode::K_INVALID_ARGUMENT));
    const int64_t negative[] = { UNUSED, 0 };
    const SegmentedPlan invalid{ negative, dst, nullptr, 1, 2 };
    EXPECT_TRUE(datasystem::hisparse_onload::CompactByReach(invalid, reach, 2, 2, &result)
                    .Is(datasystem::hisparse_onload::StatusCode::K_INVALID_ARGUMENT));
    const int64_t clampedCounts[] = { 9 };
    const int64_t rows[] = { 3, 0 };
    const uint8_t bothPages[] = { LOCAL, NOT_LOCAL };
    const SegmentedPlan clamped{ rows, dst, clampedCounts, 1, 2 };
    EXPECT_TRUE(datasystem::hisparse_onload::CompactByReach(clamped, bothPages, 2, 2, &result).IsOk());
    EXPECT_EQ(result.pendingSrc.size(), 1);
    EXPECT_EQ(result.readySrc.size(), 1);
}

TEST(CompactByMask, KeepsMaskedPairsInRowMajorOrder)
{
    const uint8_t mask[] = { 0, 1, 0, 1 };
    const int64_t src[] = { UNUSED, 3, UNUSED, 0 };
    const int64_t dst[] = { UNUSED, 7, UNUSED, 2 };
    const SegmentedPlan plan{ src, dst, nullptr, 1, 4 };
    CompactResult result;
    EXPECT_TRUE(datasystem::hisparse_onload::CompactByMask(plan, mask, &result).IsOk());
    ASSERT_EQ(result.readySrc.size(), 2);
    EXPECT_EQ(result.readySrc[0], 3);
    EXPECT_EQ(result.readyDst[0], 7);
    EXPECT_EQ(result.readySrc[1], 0);
    EXPECT_EQ(result.readyDst[1], 2);
    EXPECT_EQ(result.readyPositions[0], 1);
    EXPECT_EQ(result.readyPositions[1], 3);
    EXPECT_EQ(result.readyCounts[0], 2);
    EXPECT_EQ(result.pendingCounts[0], 0);
}

TEST(CompactByMask, RejectsMaskedPairsWithoutBothEnds)
{
    const uint8_t mask[] = { 1, 0 };
    const int64_t src[] = { UNUSED, 3 };
    const int64_t dst[] = { 7, 2 };
    const SegmentedPlan plan{ src, dst, nullptr, 1, 2 };
    CompactResult result;
    EXPECT_TRUE(datasystem::hisparse_onload::CompactByMask(plan, mask, &result)
                    .Is(datasystem::hisparse_onload::StatusCode::K_INVALID_ARGUMENT));
}
