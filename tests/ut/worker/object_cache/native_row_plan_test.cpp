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

#include <gtest/gtest.h>
#include "datasystem/common/rdma/native_read_plan.h"
#include "datasystem/common/object_cache/native_row_index.h"

namespace datasystem::native_rows {
namespace {
const Layout c4{ 64, 37440, { { 0, 576, 576 }, { 36864, 8, 8 } } };
const Layout linear{ 1, 584, { { 0, 576, 576 }, { 576, 8, 8 } } };

const Layout interleaved{ 64, 37376, { { 0, 584, 576 }, { 576, 584, 8 } } };

TEST(NativeRows, FullWidthSlotAndDestinationCollisionsRetainInputOrder)
{
    std::vector<Row> rows;
    constexpr int64_t stride = int64_t{ 1 } << 32;
    for (size_t i = 0; i < MAX_SPANS; ++i) {
        const auto n = static_cast<int64_t>(i);
        rows.push_back({ n * stride, n * stride + 63, INT64_MAX - 1 - n * stride });
    }
    auto all = Select(rows, 64, INT64_MAX);
    ASSERT_EQ(all->pages.size(), MAX_SPANS);
    ASSERT_EQ(all->items.size(), MAX_SPANS);
    for (size_t i = 0; i < MAX_SPANS; ++i) {
        ASSERT_EQ(all->items[i].page, i);
        ASSERT_EQ(all->items[i].target, static_cast<uint64_t>(rows[i][2]));
        ASSERT_EQ(std::get<2>(all->pages[i]), uint64_t{ 1 } << 63);
    }
    rows.back() = rows.front();
    EXPECT_EQ(Select(rows, 64, INT64_MAX)->items.size(), MAX_SPANS - 1);
    ++rows.back()[0];
    EXPECT_THROW(Select(rows, 64, INT64_MAX), std::invalid_argument);
}

TEST(NativeRows, PackedSortPreservesOrdinalsAndFallsBackForWideParents)
{
    const PackedPiece edge{ MAX_SPANS - 1, PackedPiece::LIMIT - 1, MAX_SPANS - 1 };
    EXPECT_EQ(edge.Unpack().key, MAX_SPANS - 1);
    EXPECT_EQ(edge.Unpack().source, PackedPiece::LIMIT - 1);
    EXPECT_EQ(edge.Unpack().index, MAX_SPANS - 1);
    const Layout single{ 1, 1, { { 0, 1, 1 } } };
    auto selection = Select({ { 0, 0, 0 }, { 0, 1, 1 }, { 0, 0, 2 } }, 1, 3);
    for (uint64_t size : { PackedPiece::LIMIT, PackedPiece::LIMIT + 1, uint64_t{ UINT64_MAX } }) {
        auto plan = Build(*selection, { size }, { { 0, size - 1 }, { 0, 0 } }, single, single, { 3 });
        ASSERT_TRUE(plan);
        ASSERT_EQ(plan->ranges.size(), 2U);
        EXPECT_EQ(plan->ranges.back().offset, size - 1);
        EXPECT_EQ(plan->spans[0][0], 1);
        EXPECT_EQ(plan->spans[1][0], 0);
        EXPECT_EQ(plan->spans[2][0], 1);
    }
}

TEST(NativeRows, ContiguousRowPairRequiresBothSegmentsInBounds)
{
    auto sel = Select({ { 1, 12, 1 } }, 64, 2);
    for (const auto &src : { c4, interleaved }) {
        EXPECT_THROW(Build(*sel, { src.bytes }, { { 0, 0 } }, src, linear, { 1167 }), std::invalid_argument);
        auto plan = Build(*sel, { src.bytes }, { { 0, 0 } }, src, linear, { 1168 });
        ASSERT_TRUE(plan);
        ASSERT_EQ(plan->spans.size(), 2U);
        EXPECT_EQ(plan->spans[0], (Row{ 0, 584, 576 }));
        EXPECT_EQ(plan->spans[1], (Row{ 576, 1160, 8 }));
    }
}

TEST(NativeRows, ValidatedLayoutStillChecksEveryDestinationAndSource)
{
    auto selection = Select({ { 0, 63, 64 } }, 64, 65);
    auto build = [&](uint64_t bound) {
        return Build(*selection, { 37376 }, { { 0, 0 } }, interleaved, c4, { bound });
    };
    EXPECT_THROW(build(37440 + 36864 + 7), std::invalid_argument);
    EXPECT_TRUE(build(37440 + 36864 + 8));
    selection->items[0].target = UINT64_MAX;
    EXPECT_THROW(build(INT64_MAX), std::invalid_argument);
    selection->items[0].target = 0;
    selection->items[0].row = 64;
    EXPECT_THROW(build(37440), std::invalid_argument);
    selection->items[0].row = 0;
    selection->items[0].page = SIZE_MAX;
    EXPECT_THROW(build(37440), std::invalid_argument);
}

TEST(NativeRows, InterleavedBudgetCountsRemoteRunsNotLocalPlanes)
{
    for (int64_t n : { 8192, 8193, 10000 }) {
        std::vector<Row> rows;
        for (int64_t i = 0; i < n; ++i) {
            rows.push_back({ 0, i, i });
        }
        auto selected = Select(rows, 64, n);
        std::vector<Slice> pages;
        for (size_t i = 0; i < selected->pages.size(); ++i) {
            pages.push_back({ 0, i * 37376 });
        }
        const uint64_t capacity = n * 584;
        auto plan = Build(*selected, { pages.size() * 37376 }, pages, interleaved, linear, { capacity });
        ASSERT_TRUE(plan);
        ASSERT_EQ(plan->ranges.size(), 1U);
        ASSERT_EQ(plan->spans.size(), n * 2);
        EXPECT_EQ(plan->spans.back(), (Row{ n * 584 - 8, n * 584 - 8, 8 }));
        EXPECT_EQ(plan->size, capacity);
        EXPECT_FALSE(Build(*selected, { pages.size() * 37440 }, pages, c4, linear, { capacity }));
        EXPECT_THROW(Build(*selected, { pages.size() * 37376 }, pages, interleaved, linear, { capacity - 1 }),
                     std::invalid_argument);
    }
}

TEST(NativeRows, InterleavedKeepsTwoTargetSpansAndMergesOnlyAdjacentRows)
{
    auto selection = Select({ { 0, 11, 4 }, { 0, 10, 5 }, { 0, 11, 8 } }, 64, 64);
    auto plan = Build(*selection, { 37376 }, { { 0, 0 } }, interleaved, c4, { 37440 });
    ASSERT_TRUE(plan);
    ASSERT_EQ(plan->ranges.size(), 1U);
    EXPECT_EQ(plan->ranges[0].offset, 10 * 584U);
    EXPECT_EQ(plan->size, 1168U);
    EXPECT_EQ(plan->copied, 1752U);
    EXPECT_FALSE(plan->c4Planes);
    ASSERT_EQ(plan->spans.size(), 6U);
    EXPECT_EQ(plan->spans[0], (Row{ 584, 4 * 576, 576 }));
    EXPECT_EQ(plan->spans[1], (Row{ 1160, 36864 + 4 * 8, 8 }));
    EXPECT_EQ(plan->spans[4][0], 584);
    EXPECT_FALSE(IsInterleavedC4(c4));
    EXPECT_FALSE(IsInterleavedC4(linear));
}

TEST(NativeRows, SparsePlanesKeepParentBoundariesAndDuplicateSelections)
{
    Plan plan;
    plan.keys = { "a", "b" };
    plan.sizes = { 1168, 584 };
    plan.size = 1752;
    plan.ranges = { { 0, 0, 584 }, { 0, 1168, 584 }, { 1, 0, 584 } };
    for (int offset : { 584, 0, 584, 1168 }) {
        plan.spans.push_back({ offset, 0, 576 });
        plan.spans.push_back({ offset + 576, 0, 8 });
    }
    ScatterC4({ { 0, 0, 2 }, { 0, 1168, 0 }, { 0, 1168, 4 }, { 1, 0, 6 } }, plan);
    EXPECT_TRUE(plan.c4Planes);
    EXPECT_TRUE(ValidReadPlan(plan));
    std::vector<int64_t> offsets;
    for (const auto &span : plan.spans) {
        offsets.push_back(span[0]);
    }
    EXPECT_EQ(offsets, (std::vector<int64_t>{ 576, 1160, 0, 1152, 576, 1160, 1168, 1744 }));
    plan.ranges.front().offset = 1;
    EXPECT_FALSE(ValidReadPlan(plan));
}

struct Remote {
    uint64_t base;
    uint64_t seg_va() const { return base; }
    uint64_t seg_data_offset() const { return 0; }
    std::string client_id() const { return {}; }
    const Remote &request_address() const { return *this; }
    std::string host() const { return "worker"; }
    int port() const { return 7; }
};
struct Source {
    const Remote &remote;
    uint64_t offset;
    uint64_t length;
    std::string instanceId = "b";
};

TEST(NativeRows, PlaneSgeStaysWithinGrantAndWholeRowOnEachRail)
{
    const Remote a{ 2048 }, b{ 2048 };
    std::vector<Source> rows{ { a, 0, 584 }, { a, 1168, 584 }, { b, 2336, 584 } };
    urma_read::Plan plan;
    ASSERT_TRUE(urma_read::Build(rows, 8192, 1752, 584, 2, 0, plan, 1, 1, true));
    ASSERT_EQ(plan.rails[0].size(), 2U);
    ASSERT_EQ(plan.rails[1].size(), 1U);
    const auto &second = plan.rails[0][1];
    EXPECT_EQ(second.source, 3216U);
    EXPECT_EQ(second.destination, 8192 + 576U);
    EXPECT_EQ(second.destination + second.scaleDelta, 8192 + 1160U);
    EXPECT_EQ(plan.rails[0][0].scaleDelta, 1152U);
    EXPECT_EQ(plan.rails[1][0].destination, 8192 + 1168U);
    EXPECT_EQ(plan.rails[1][0].scaleDelta, 576U);
    for (const auto &bad : std::vector<Source>{ { a, 1, 584 }, { b, 0, 583 } }) {
        urma_read::Plan invalid;
        EXPECT_FALSE(urma_read::Build(std::vector<Source>{ bad }, 8192, bad.length, 584, 1, 0, invalid, 1, 1, true));
    }
    urma_read::Plan invalid;
    EXPECT_FALSE(urma_read::Build(rows, 8192, 1752, 583, 1, 0, invalid, 1, 1, true));
    EXPECT_FALSE(urma_read::Build(rows, 8192, 1751, 584, 1, 0, invalid, 1, 1, true));
}

TEST(NativeRows, FourTimesSixtyFourHasNoReadAmplification)
{
    std::vector<Row> selected;
    std::vector<Slice> slices;
    for (int i = 0; i < 256; ++i) {
        selected.push_back({ i / 64, (i % 64) * 64, i });
        slices.push_back({ static_cast<size_t>(i / 64), (i % 64) * 37376U });
    }
    auto selection = Select(selected, 64, 256);
    auto plan = Build(*selection, std::vector<uint64_t>(4, 64 * 37376), slices, interleaved, c4, { 4 * 37440 });
    ASSERT_TRUE(plan);
    EXPECT_EQ(plan->ranges.size(), 256U);
    EXPECT_EQ(plan->spans.size(), 512U);
    EXPECT_EQ(plan->size, 149504U);
    for (auto &slice : slices) {
        slice[1] = slice[1] / 37376 * 37440;
    }
    plan = Build(*selection, std::vector<uint64_t>(4, 64 * 37440), slices, c4, c4, { 4 * 37440 });
    ASSERT_TRUE(plan);
    EXPECT_EQ(plan->ranges.size(), 512U);
    EXPECT_EQ(plan->size, 149504U);
}

TEST(NativeRows, DenseAndSparseDestinationsEnforceTheSameConflicts)
{
    for (uint64_t capacity : { uint64_t{ 3 }, UINT64_MAX }) {
        auto sel = Select({ { 4, 67, 2 }, { 4, 67, 2 }, { 1, 67, 0 } }, 64, capacity);
        EXPECT_EQ(sel->items.size(), 2U);
        EXPECT_EQ(sel->pages.size(), 2U);
        EXPECT_THROW(Select({ { 4, 67, 2 }, { 1, 67, 2 } }, 64, capacity), std::invalid_argument);
    }
}

TEST(NativeRows, CompactReadPreservesWireGroupsAndChecksBounds)
{
    struct Wire {
        std::vector<std::string> names;
        std::vector<uint64_t> offsets, sizes;
        std::vector<uint32_t> counts;
        void add_object_keys(const std::string &key) { names.push_back(key); }
        void add_read_offset_list(uint64_t n) { offsets.push_back(n); }
        void add_read_size_list(uint64_t n) { sizes.push_back(n); }
        void add_read_interval_counts(uint32_t n) { counts.push_back(n); }
    } wire;
    Plan p;
    p.keys = { "a", "b" };
    p.ranges = { { 0, 5, 2 }, { 0, 12, 4 }, { 1, 0, 2 } };
    p.sizes = { 6, 2 };
    p.size = 8;
    ASSERT_TRUE(ValidReadPlan(p));
    AppendIntervals(p, wire);
    EXPECT_EQ(wire.names, p.keys);
    EXPECT_EQ(wire.offsets, (std::vector<uint64_t>{ 5, 12, 0 }));
    EXPECT_EQ(wire.sizes, (std::vector<uint64_t>{ 2, 4, 2 }));
    EXPECT_EQ(wire.counts, (std::vector<uint32_t>{ 2, 1 }));
    p.ranges[1].offset = 6;
    EXPECT_FALSE(ValidReadPlan(p));
    p.ranges[1].offset = UINT64_MAX;
    EXPECT_FALSE(ValidReadPlan(p));
    p.ranges[1].offset = 12;
    p.ranges[2].key = 2;
    EXPECT_FALSE(ValidReadPlan(p));
    p.ranges[2].key = 1;
    p.keys[1] = "a";
    EXPECT_FALSE(ValidReadPlan(p));
    p.keys[1] = "b";
    p.sizes[0] = 3;
    EXPECT_FALSE(ValidReadPlan(p));
    p.keys = { "a" };
    p.ranges.clear();
    for (size_t i = 0; i <= 256; ++i) {
        p.ranges.push_back({ 0, i * 2, 1 });
    }
    p.sizes = { 257 };
    p.size = 257;
    EXPECT_FALSE(ValidReadPlan(p));
}

TEST(NativeRows, ExactC4DedupAndScatter)
{
    auto sel = Select({ { 1, 127, 0 }, { 1, 126, 1 }, { 1, 127, 0 }, { 2, 63, 2 } }, 64, 3);
    ASSERT_EQ(sel->pages.size(), 2U);
    EXPECT_EQ(sel->pages[0], Selection::Page(1, 1, 3ULL << 62, 63));
    auto plan = Build(*sel, { 74880 }, { { 0, 37440 }, { 0, 37440 } }, c4, linear, { 3 * 584 });
    ASSERT_NE(plan, nullptr);
    ASSERT_EQ(plan->ranges.size(), 2U);
    EXPECT_EQ(plan->size, 1168U);
    EXPECT_EQ(plan->copied, 1752U);
    EXPECT_EQ(plan->ranges[0].offset, 37440 + 62 * 576);
    EXPECT_EQ(plan->spans[0], (Row{ 576, 0, 576 }));
    EXPECT_EQ(plan->spans[1], (Row{ 1160, 576, 8 }));
    EXPECT_EQ(plan->spans[4], (Row{ 576, 1168, 576 }));
}

TEST(NativeRows, MultiLayerSortedByParentAndSource)
{
    auto sel = Select({ { 0, 2, 0 }, { 0, 0, 1 } }, 64, 2);
    auto plan = Build(*sel, { 37440, 37440 }, { { 1, 0 }, { 0, 0 } }, c4, linear, { 1168, 1168 });
    ASSERT_NE(plan, nullptr);
    ASSERT_EQ(plan->ranges.size(), 8U);
    ASSERT_EQ(plan->spans.size(), 8U);
    EXPECT_EQ(plan->sizes, (std::vector<uint64_t>{ 1168, 1168 }));
    EXPECT_EQ(plan->spans[0], (Row{ 1168 + 576, 0, 576 }));
    EXPECT_EQ(plan->spans[6], (Row{ 0, 584, 576 }));
}

TEST(NativeRows, SplitPrivateTailKeepsGlobalDestinations)
{
    auto sel = Select({ { 0, 66, 0 }, { 0, 0, 1 }, { 0, 65, 2 } }, 64, 3);
    const auto [cold, local] = Split(*sel, { 0 });
    ASSERT_EQ(local.size(), 1U);
    EXPECT_EQ(local[0], (LocalRows::value_type{ { 2, 0 }, { 1, 2 } }));
    ASSERT_EQ(cold->items.size(), 1U);
    EXPECT_EQ(cold->items[0].page, 0U);
    EXPECT_EQ(cold->items[0].target, 1U);
    EXPECT_THROW(Split(*sel, { 0, 0 }), std::invalid_argument);
    EXPECT_THROW(Split(*sel, { 2 }), std::invalid_argument);
}

TEST(NativeRows, InvalidPlanDoesNotSubmit)
{
    EXPECT_THROW(Select({ { 0, -1, 0 } }, 64, 1), std::invalid_argument);
    EXPECT_THROW(Select({ { 0, 1, 1 } }, 64, 1), std::invalid_argument);
    EXPECT_THROW(Select({ { 0, 1, 0 }, { 1, 1, 0 } }, 64, 1), std::invalid_argument);
    auto sel = Select({ { 0, 0, 0 } }, 64, 1);
    EXPECT_THROW(Build(*sel, { 37440 }, { { 0, 0 } }, c4, linear, { 583 }), std::invalid_argument);
    EXPECT_THROW(Build(*sel, { UINT64_MAX }, { { 0, UINT64_MAX - 1 } }, c4, linear, { 584 }), std::invalid_argument);
    EXPECT_THROW(Build(*sel, { 37440 }, { { 1, 0 } }, c4, linear, { 584 }), std::invalid_argument);
    EXPECT_THROW(Build(*sel, { 37440 }, {}, c4, linear, { 584 }), std::invalid_argument);
}

TEST(NativeRows, RefuseFragmentedObjectBeforeIO)
{
    std::vector<Row> rows;
    for (int i = 0; i < 257; ++i) {
        rows.push_back({ 0, i * 2, i });
    }
    Layout layout{ 1024, 1024, { { 0, 1, 1 } } };
    auto sel = Select(rows, 1024, 257);
    EXPECT_EQ(Build(*sel, { 1024 }, { { 0, 0 } }, layout, layout, { 1024 }), nullptr);
}

TEST(NativeRowIndex, GrantIsHeldUntilLastBatchDrains)
{
    auto pool = std::make_shared<Domain>();
    auto owner = std::make_shared<Scope>(pool);
    auto grant = std::make_shared<Grant>(owner, "extent", 2 * c4.bytes, c4.bytes);
    auto table = std::make_shared<Table>(pool, 64);
    table->Set(0, grant, 0, UINT64_MAX);
    table->Set(1, grant, c4.bytes, UINT64_MAX);
    auto rows = Select({ { 5, 1, 0 }, { 5, 65, 1 } }, 64, 2);
    Tables layers{ { { 5, table } } };
    auto read = [&] { return Lookup(pool, *rows, layers, c4, linear, { 1168 }); };
    auto a = read();
    auto b = read();
    ASSERT_TRUE(a && b);
    EXPECT_EQ(a->grants.size(), 1U);
    EXPECT_EQ(a->plan->size, 1168U);
    EXPECT_FALSE(grant->Retire());
    EXPECT_FALSE(owner->Close());
    grant->Revoke(0);
    EXPECT_FALSE(read());
    EXPECT_EQ(a->plan->ranges.front().offset, 576U);
    EXPECT_TRUE(Lookup(pool, *Select({ { 5, 65, 0 } }, 64, 1), layers, c4, linear, { 584 }));
    a->Release();
    a->Release();
    EXPECT_FALSE(grant->Retire());
    b.reset();
    EXPECT_TRUE(grant->Retire());
    EXPECT_TRUE(owner->Close());
    EXPECT_THROW(table->Set(0, grant, 0, 1), std::invalid_argument);
}

TEST(NativeRowIndex, LinearChunksExpandOnlyOnScatter)
{
    auto pool = std::make_shared<Domain>();
    auto owner = std::make_shared<Scope>(pool);
    auto grant = std::make_shared<Grant>(owner, "extent", 64 * c4.bytes, c4.bytes);
    auto table = std::make_shared<Table>(pool, 64);
    for (int page = 63; page >= 0; --page) {
        table->Set(page, grant, page * c4.bytes, UINT64_MAX);
    }
    const auto bytes = table->StorageBytes();
    EXPECT_LT(bytes, 128U);
    auto rows = Select({ { 0, 1, 0 }, { 0, 63 * 64 + 1, 1 } }, 64, 2);
    auto read = [&] { return Lookup(pool, *rows, { { { 0, table } } }, c4, linear, { 1168 }); };
    auto prev = read();
    ASSERT_TRUE(prev);
    EXPECT_EQ(prev->plan->size, 1168U);
    table->Set(0, grant, 63 * c4.bytes, 3);
    EXPECT_GT(table->StorageBytes(), bytes);
    auto next = read();
    ASSERT_TRUE(next);
    EXPECT_EQ(next->plan->size, 584U);
    EXPECT_EQ(next->plan->copied, 1168U);
    EXPECT_EQ(prev->plan->ranges.front().offset, 576U);
    table->Set(0, grant, 0, 1);
    EXPECT_FALSE(read());
    table->Erase(0);
    EXPECT_FALSE(read());
    table->Clear();
    EXPECT_EQ(table->StorageBytes(), 0U);
    EXPECT_FALSE(owner->Close());
    prev.reset();
    next.reset();
    EXPECT_TRUE(owner->Close());
}

TEST(NativeRowIndex, MixedTailsAndFailureRelease)
{
    auto pool = std::make_shared<Domain>();
    auto owner = std::make_shared<Scope>(pool);
    auto grant = std::make_shared<Grant>(owner, "page", c4.bytes, c4.bytes);
    auto table = std::make_shared<Table>(pool, 64);
    table->Set(0, grant, 0, 7);
    table->Set(1, nullptr, 0, 1);
    const auto rows = Select({ { 2, 64, 0 }, { 2, 2, 1 } }, 64, 2);
    Tables layers{ { { 2, table } }, { { 2, table } } };
    EXPECT_FALSE(Lookup(std::make_shared<Domain>(), *rows, layers, c4, linear, { 1168, 1168 }));
    EXPECT_THROW(Lookup(pool, *rows, layers, c4, linear, { 1168, 584 }), std::invalid_argument);
    EXPECT_EQ(owner->active, 0U);
    auto both = Lookup(pool, *rows, layers, c4, linear, { 1168, 1168 });
    ASSERT_TRUE(both);
    EXPECT_EQ(both->count, 1U);
    EXPECT_EQ(both->pages, 2U);
    EXPECT_EQ(both->scopes, 1U);
    ASSERT_EQ(both->tails.size(), 1U);
    EXPECT_EQ(std::get<1>(both->tails.front()), 1U);
    EXPECT_EQ(both->plan->size, 584U);
    EXPECT_EQ(both->plan->copied, 1168U);
    auto other = std::make_shared<Table>(pool, 64);
    other->Set(0, grant, 0, 7);
    other->Set(1, grant, 0, 1);
    layers.back()[2] = other;
    EXPECT_FALSE(Lookup(pool, *rows, layers, c4, linear, { 1168, 1168 }));
    both.reset();
    EXPECT_TRUE(owner->Close());
    EXPECT_FALSE(Lookup(pool, *rows, { layers.back() }, c4, linear, { 1168 }));
}

TEST(NativeRowIndex, DistinctReadScopesDeduplicateBytesOnly)
{
    auto pool = std::make_shared<Domain>();
    auto a = std::make_shared<Scope>(pool);
    auto b = std::make_shared<Scope>(pool);
    auto first = std::make_shared<Table>(pool, 64);
    auto second = std::make_shared<Table>(pool, 64);
    first->Set(0, std::make_shared<Grant>(a, "page", 37440, 37440), 0, 1);
    second->Set(0, std::make_shared<Grant>(b, "page", 37440, 37440), 0, 1);
    auto rows = Select({ { 2, 0, 0 }, { 5, 0, 1 } }, 64, 2);
    auto both = Lookup(pool, *rows, { { { 2, first }, { 5, second } } }, c4, linear, { 1168 });
    ASSERT_TRUE(both);
    EXPECT_EQ(both->scopes, 2U);
    EXPECT_EQ(both->plan->keys.size(), 1U);
    EXPECT_EQ(both->plan->size, 584U);
    EXPECT_FALSE(a->Close());
    EXPECT_FALSE(b->Close());
    both->Release();
    EXPECT_TRUE(a->Close());
    EXPECT_TRUE(b->Close());
}
}  // namespace
}  // namespace datasystem::native_rows
