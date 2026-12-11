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

#include <cstring>
#include <vector>

#include "hisparse_onload/transfer.h"

namespace {
using datasystem::hisparse_onload::Binding;
using datasystem::hisparse_onload::BoundPage;
using datasystem::hisparse_onload::GatherEntry;
using datasystem::hisparse_onload::GatherPlan;
using datasystem::hisparse_onload::RowLayout;
using datasystem::hisparse_onload::Status;
using datasystem::hisparse_onload::StatusCode;
using datasystem::hisparse_onload::TransferReport;
using datasystem::hisparse_onload::WriteRange;

constexpr int64_t HOT_ROWS = 8;
constexpr int64_t ROW_BYTES = 2;
constexpr int64_t SENTINEL = 0xEE;
constexpr int64_t C4_ROWS = 64;
constexpr int64_t C4_VALUE_BYTES = 576;
constexpr int64_t C4_PAGE_BYTES = 37440;

struct TwoPages {
    std::vector<uint8_t> pageA{ 0x10, 0x11, 0x12, 0x13 };
    std::vector<uint8_t> pageB{ 0x20, 0x21, 0x22, 0x23 };
    BoundPage pages[2];
    Binding binding;
    RowLayout layout = RowLayout::Linear(2, ROW_BYTES);
    std::vector<uint8_t> hot = std::vector<uint8_t>(HOT_ROWS * ROW_BYTES, SENTINEL);

    TwoPages()
    {
        pages[0] = BoundPage{ pageA.data(), 4, 2 };
        pages[1] = BoundPage{ pageB.data(), 4, 2 };
        binding = Binding{ pages, 2, 3, datasystem::hisparse_onload::ACCESS_READ };
    }

    Status Gather(const GatherEntry *entries, int64_t count)
    {
        const GatherPlan plan{ entries, count, 11 };
        TransferReport report;
        const Status status = datasystem::hisparse_onload::GatherRows(binding, layout, layout, plan, HOT_ROWS,
                                                                      hot.data(), hot.size(), &report);
        return status;
    }
};

std::vector<uint8_t> CompressedPage()
{
    std::vector<uint8_t> page(C4_PAGE_BYTES, SENTINEL);
    for (int64_t row = 0; row < C4_ROWS; ++row) {
        std::memset(page.data() + row * C4_VALUE_BYTES, static_cast<int>(row + 1), C4_VALUE_BYTES);
        std::memset(page.data() + 36864 + row * 8, static_cast<int>(0x80 + row), 8);
    }
    return page;
}
}  // namespace

TEST(GatherRows, FillsOnlyTheSelectedSlots)
{
    TwoPages fixture;
    const GatherEntry entries[] = { { 1, 1, 7 }, { 0, 0, 2 } };
    EXPECT_TRUE(fixture.Gather(entries, 2).IsOk());
    EXPECT_EQ(fixture.hot[7 * ROW_BYTES], 0x22);
    EXPECT_EQ(fixture.hot[7 * ROW_BYTES + 1], 0x23);
    EXPECT_EQ(fixture.hot[2 * ROW_BYTES], 0x10);
    EXPECT_EQ(fixture.hot[2 * ROW_BYTES + 1], 0x11);
    EXPECT_EQ(fixture.hot[0], SENTINEL);
    EXPECT_EQ(fixture.hot[6 * ROW_BYTES], SENTINEL);
    EXPECT_EQ(fixture.hot.back(), 0x23);
}

TEST(GatherRows, InvalidEntryLeavesEveryByteUntouched)
{
    TwoPages fixture;
    const GatherEntry unknownPage[] = { { 1, 1, 7 }, { 2, 0, 2 } };
    EXPECT_TRUE(fixture.Gather(unknownPage, 2).Is(StatusCode::K_INVALID_ARGUMENT));
    const GatherEntry beyondHot[] = { { 0, 0, HOT_ROWS } };
    EXPECT_TRUE(fixture.Gather(beyondHot, 1).Is(StatusCode::K_INVALID_ARGUMENT));
    fixture.pages[0].validRows = 1;
    const GatherEntry beyondValid[] = { { 0, 1, 0 } };
    EXPECT_TRUE(fixture.Gather(beyondValid, 1).Is(StatusCode::K_INVALID_ARGUMENT));
    fixture.pages[0].validRows = 2;
    fixture.pages[0].length = 3;
    const GatherEntry beyondPage[] = { { 0, 1, 0 } };
    EXPECT_TRUE(fixture.Gather(beyondPage, 1).Is(StatusCode::K_INVALID_ARGUMENT));
    for (const uint8_t byte : fixture.hot) {
        EXPECT_EQ(byte, SENTINEL);
    }
}

TEST(GatherRows, DestinationConflictAndAccess)
{
    TwoPages fixture;
    const GatherEntry conflicting[] = { { 0, 0, 3 }, { 1, 0, 3 } };
    EXPECT_TRUE(fixture.Gather(conflicting, 2).Is(StatusCode::K_CONFLICT));
    const GatherEntry duplicated[] = { { 0, 0, 3 }, { 0, 0, 3 } };
    EXPECT_TRUE(fixture.Gather(duplicated, 2).IsOk());
    EXPECT_EQ(fixture.hot[3 * ROW_BYTES], 0x10);
    fixture.binding.access = datasystem::hisparse_onload::ACCESS_WRITE;
    EXPECT_TRUE(fixture.Gather(duplicated, 1).Is(StatusCode::K_INVALID_ARGUMENT));
    fixture.binding.access = datasystem::hisparse_onload::ACCESS_READ;
    const RowLayout wider = RowLayout::Linear(2, 4);
    const GatherPlan plan{ duplicated, 1, 11 };
    TransferReport report;
    EXPECT_TRUE(datasystem::hisparse_onload::GatherRows(fixture.binding, fixture.layout, wider, plan, HOT_ROWS,
                                                        fixture.hot.data(), fixture.hot.size(), &report)
                    .Is(StatusCode::K_NOT_SUPPORTED));
}

TEST(WriteBlocks, CompressedPageKeepsBothPlanes)
{
    const RowLayout c4 = RowLayout::DeepSeekV4C4();
    const std::vector<uint8_t> source = CompressedPage();
    std::vector<uint8_t> target(C4_PAGE_BYTES, SENTINEL);
    BoundPage page{ target.data(), C4_PAGE_BYTES, C4_ROWS };
    const Binding binding{ &page, 1, 1, datasystem::hisparse_onload::ACCESS_WRITE };
    const WriteRange range{ 0, 0, 0, C4_ROWS };
    TransferReport report;
    EXPECT_TRUE(datasystem::hisparse_onload::WriteBlocks(source.data(), source.size(), c4, C4_ROWS, binding, c4,
                                                          &range, 1, &report)
                    .IsOk());
    EXPECT_EQ(report.rows, C4_ROWS);
    EXPECT_EQ(report.bytes, C4_ROWS * (C4_VALUE_BYTES + 8));
    EXPECT_TRUE(target == source);
    EXPECT_EQ(target[C4_VALUE_BYTES], 2);
    EXPECT_EQ(target[36864 + 8], 0x81);
}

TEST(WriteBlocks, PaddedAndTightSourcesWriteTheSameBytes)
{
    const RowLayout tight = RowLayout::Linear(4, 8);
    RowLayout padded = tight;
    padded.blockStride = 40;
    constexpr int64_t ROWS = 12;
    constexpr int64_t PAGE_BYTES = 32;
    std::vector<uint8_t> tightSource(ROWS * 8);
    std::vector<uint8_t> paddedSource(3 * 40, SENTINEL);
    for (int64_t row = 0; row < ROWS; ++row) {
        for (int64_t byte = 0; byte < 8; ++byte) {
            const uint8_t value = static_cast<uint8_t>(row * 8 + byte);
            tightSource[row * 8 + byte] = value;
            paddedSource[(row / 4) * 40 + (row % 4) * 8 + byte] = value;
        }
    }
    const WriteRange ranges[] = { { 1, 0, 1, 2 }, { 5, 1, 1, 3 }, { 8, 2, 0, 3 } };
    std::vector<uint8_t> tightTarget(3 * PAGE_BYTES, SENTINEL);
    std::vector<uint8_t> paddedTarget(3 * PAGE_BYTES, SENTINEL);
    BoundPage tightPages[3];
    BoundPage paddedPages[3];
    for (int64_t page = 0; page < 3; ++page) {
        tightPages[page] = BoundPage{ tightTarget.data() + page * PAGE_BYTES, PAGE_BYTES, 4 };
        paddedPages[page] = BoundPage{ paddedTarget.data() + page * PAGE_BYTES, PAGE_BYTES, 4 };
    }
    const Binding tightBinding{ tightPages, 3, 1, datasystem::hisparse_onload::ACCESS_WRITE };
    const Binding paddedBinding{ paddedPages, 3, 1, datasystem::hisparse_onload::ACCESS_WRITE };
    TransferReport report;
    EXPECT_TRUE(datasystem::hisparse_onload::WriteBlocks(tightSource.data(), tightSource.size(), tight, ROWS,
                                                          tightBinding, tight, ranges, 3, &report)
                    .IsOk());
    EXPECT_EQ(report.rows, 8);
    EXPECT_EQ(report.bytes, 8 * 8);
    EXPECT_TRUE(datasystem::hisparse_onload::WriteBlocks(paddedSource.data(), paddedSource.size(), padded, ROWS,
                                                          paddedBinding, tight, ranges, 3, &report)
                    .IsOk());
    EXPECT_TRUE(tightTarget == paddedTarget);
    for (int64_t row = 0; row < ROWS; ++row) {
        const int64_t expected = row == 0 || row == 3 || row == 4 || row == 11 ? SENTINEL : row * 8;
        EXPECT_EQ(tightTarget[row * 8], expected);
    }
}

TEST(WriteBlocks, RejectsRangesOutsideThePage)
{
    const RowLayout layout = RowLayout::Linear(2, ROW_BYTES);
    std::vector<uint8_t> source(8, 0x55);
    std::vector<uint8_t> target(4, SENTINEL);
    BoundPage page{ target.data(), 4, 1 };
    const Binding binding{ &page, 1, 1, datasystem::hisparse_onload::ACCESS_WRITE };
    const WriteRange tooManyRows[] = { { 0, 0, 0, 2 } };
    const WriteRange pastSource[] = { { 4, 0, 0, 1 } };
    TransferReport report;
    EXPECT_TRUE(datasystem::hisparse_onload::WriteBlocks(source.data(), source.size(), layout, 4, binding, layout,
                                                          tooManyRows, 1, &report)
                    .Is(StatusCode::K_INVALID_ARGUMENT));
    EXPECT_TRUE(datasystem::hisparse_onload::WriteBlocks(source.data(), source.size(), layout, 4, binding, layout,
                                                          pastSource, 1, &report)
                    .Is(StatusCode::K_INVALID_ARGUMENT));
    page.validRows = 2;
    EXPECT_TRUE(datasystem::hisparse_onload::WriteBlocks(source.data(), source.size(), layout, 4, binding, layout,
                                                          tooManyRows, 1, &report)
                    .IsOk());
}
