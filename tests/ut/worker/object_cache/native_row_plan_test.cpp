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
#include <random>
#include <thread>
#include "datasystem/common/rdma/native_read_plan.h"
#include "datasystem/common/object_cache/native_row_index.h"
#include "datasystem/common/object_cache/native_seal_batch.h"

namespace datasystem::native_rows {
namespace {
const Layout c4{ 64, 37440, { { 0, 576, 576 }, { 36864, 8, 8 } } };
const Layout linear{ 1, 584, { { 0, 576, 576 }, { 576, 8, 8 } } };

const Layout interleaved{ 64, 37376, { { 0, 584, 576 }, { 576, 584, 8 } } };

TEST(NativeRows, InstallSlicesChecksAllEntriesBeforeChangingTheDerivedTable)
{
    auto d = std::make_shared<Domain>(true, nullptr, true, true, true, true, true);
    auto scope = std::make_shared<Scope>(d);
    auto g = std::make_shared<Grant>(scope, "immutable", 4 * 256, 256);
    Table table(d, 4);
    const auto before = table.Revision();
    uint64_t offset = 0;
    for (auto bad : { 257U, 1024U }) {
        EXPECT_THROW(table.InstallSlices(g, { 64, 65 }, { 0, bad }, { 1, 1 }), std::invalid_argument);
    }
    EXPECT_THROW(table.InstallSlices(g, { 64, 64 }, { 0, 256 }, { 1, 1 }), std::invalid_argument);
    EXPECT_THROW(table.InstallSlices(g, { 64, 63 }, { 0, 256 }, { 1, 16 }), std::invalid_argument);
    EXPECT_THROW(table.InstallSlices(g, { 64 }, {}, { 1 }), std::invalid_argument);
    EXPECT_EQ(table.Revision(), before);
    EXPECT_FALSE(g->live.any());
    table.InstallSlices(g, { 64, 63, 67 }, { 0, 512, 768 }, { 1, 3, 7 });
    EXPECT_EQ(table.Revision(), before + 1);
    ASSERT_TRUE(table.FindLocked(63, offset));
    EXPECT_EQ(offset, 512U);
    EXPECT_EQ(table.FindLocked(67, offset)->mask, 7U);
    EXPECT_FALSE(g->live.test(1));
    EXPECT_THROW(table.InstallSlices(g, { 70, 64 }, { 256, 0 }, { 1, 1 }), std::invalid_argument);
    EXPECT_FALSE(table.FindLocked(70, offset));
    EXPECT_FALSE(g->live.test(1));
    ASSERT_TRUE(scope->Close());
    EXPECT_THROW(table.InstallSlices(g, { 70 }, { 256 }, { 1 }), std::invalid_argument);
}

TEST(NativeRows, BindingOverflowRejectsRetiredKeysEvenAfterPrimaryInvalidation)
{
    using Bindings = std::unordered_map<std::string, unsigned>;
    Bindings bindings;
    BindingIndex<Bindings> index;
    ParentNames names;
    for (size_t n = 0; names.size() < 4 && n < 8192; ++n) {
        auto name = std::make_shared<ParentName>(std::to_string(n));
        if (name->keyHash % 64 == 0) {
            bindings.emplace(name->key, names.size());
            names.push_back(name);
        }
    }
    ASSERT_EQ(names.size(), 4U);
    size_t hits;
    for (int repeat = 0; repeat < 2; ++repeat) {
        auto bound = index.Resolve(bindings, names, hits);
        ASSERT_EQ(bound.size(), names.size());
        for (size_t i = 0; i < bound.size(); ++i) {
            EXPECT_EQ(*bound[i], i);
        }
    }
    index.Invalidate(names[0]->key);
    bindings.erase(names[0]->key);
    const auto last = names.back();
    index.Invalidate(last->key);
    bindings.erase(last->key);
    EXPECT_TRUE(index.Resolve(bindings, { last }, hits).empty());
    bindings.emplace(last->key, 177);
    ASSERT_EQ(*index.Resolve(bindings, { last }, hits).at(0), 177U);
    index.Clear();
    bindings.clear();
    EXPECT_TRUE(index.Resolve(bindings, names, hits).empty());
}

TEST(NativeRows, ExactLinearRowsMatchWidePlanIncludingLastBlockPadding)
{
    auto rows = std::vector<Row>{};
    for (int64_t n = 0; n < 192; ++n) {
        rows.push_back({ 0, (n * 7) % 159, 191 - n });
    }
    auto selected = Select(rows, 64, rows.size());
    for (uint64_t width : { 584, 656 }) {
        const Layout source{ 64, width * 64, { { 0, width, width } } };
        const Layout target{ 32, width * 32 + 4096, { { 0, width, width } } };
        const uint64_t end = 6 * target.bytes - 4096;
        auto next = Select({ { 0, 1, 32 } }, 64, 33);
        EXPECT_THROW(Build(*next, { source.bytes }, { { 0, 0 } }, source, target, { target.bytes - 1 }),
                     std::invalid_argument);
        std::vector<Slice> slices;
        for (const auto &page : selected->pages) {
            slices.push_back({ 0, std::get<1>(page) * source.bytes });
        }
        for (auto pages : { 64U, 65U }) {
            const std::vector<uint64_t> lengths{ pages * source.bytes };
            auto plan = Build(*selected, lengths, slices, source, target, { end });
            auto ref = BuildSorted<Piece>(*selected, lengths, slices, source, target, { end });
            ASSERT_TRUE(plan && ref);
            EXPECT_EQ(plan->linearPlan, DensePlanEnabled() && FastRowsEnabled() && LinearPlanEnabled());
            EXPECT_EQ(plan->maskedJoined, plan->linearPlan && pages == 64 && (RowMaskEnabled() || SparseMaskEnabled()));
            EXPECT_EQ(plan->spans, ref->spans);
            EXPECT_EQ(plan->sizes, ref->sizes);
            EXPECT_EQ(plan->copied, rows.size() * width);
            EXPECT_EQ(plan->size, 159 * width);
            ASSERT_EQ(plan->ranges.size(), 1U);
            EXPECT_EQ(plan->ranges[0].offset, 0U);
            EXPECT_EQ(plan->ranges[0].length, plan->size);
            EXPECT_THROW(Build(*selected, lengths, slices, source, target, { end - 1 }), std::invalid_argument);
        }
        slices.back()[1]++;
        EXPECT_THROW(Build(*selected, { source.bytes * 64 }, slices, source, target, { end }), std::invalid_argument);
    }
}

TEST(NativeRows, IdentitySlotRetainsNeitherGrantNorAuthority)
{
    using Bindings = std::unordered_map<std::string, unsigned>;
    Bindings bindings{ { "x", 1 } };
    BindingIndex<Bindings> index;
    auto scope = std::make_shared<Scope>(std::make_shared<Domain>(true));
    auto grant = std::make_shared<Grant>(scope, "x", 64, 64);
    std::weak_ptr<Grant> weak(grant);
    size_t hits = 0;
    EXPECT_EQ(index.Resolve(bindings, ParentNames{ grant }, hits).size(), 1u);
    grant.reset();
    EXPECT_TRUE(weak.expired());
    EXPECT_EQ(scope.use_count(), 1);
    index.Invalidate("x");
    bindings.erase("x");
    EXPECT_TRUE(index.Resolve(bindings, ParentNames{ std::make_shared<ParentName>("x") }, hits).empty());
}

TEST(NativeRows, SessionIndexChecksCollisionsAndDropsBeforeRebind)
{
    using Bindings = std::unordered_map<std::string, unsigned>;
    std::string a("authority-a"), b("authority-b");
    auto bucket = [](std::string_view text) { return std::hash<std::string_view>{}(text) % 64; };
    for (int i = 0; bucket(a) != bucket(b) && i < 4096; ++i) {
        b = std::to_string(i);
    }
    ASSERT_EQ(bucket(a), bucket(b));
    Bindings bindings{ { a, 71 }, { b, 73 } };
    BindingIndex<Bindings> index;
    ParentNames names{ std::make_shared<ParentName>(a), std::make_shared<ParentName>(b) };
    size_t hits = 0;
    auto first = index.Resolve(bindings, names, hits);
    ASSERT_EQ(first.size(), 2U);
    EXPECT_EQ(*first[0], 71U);
    EXPECT_EQ(*first[1], 73U);
    EXPECT_EQ(hits, 0U);
    bindings.rehash(1000);
    size_t identities = 0;
    auto collision = index.Resolve(bindings, names, hits, &identities);
    EXPECT_EQ(identities, ParentSlotsEnabled() ? 2U : 0U);
    ParentNames other{ std::make_shared<ParentName>(b) };
    EXPECT_EQ(index.Resolve(bindings, other, hits, &identities).at(0), first[1]);
    EXPECT_EQ(identities, 0U);
    EXPECT_EQ(hits, 1U);
    EXPECT_EQ(index.Resolve(bindings, names, hits), first);
    ASSERT_EQ(collision, first);
    EXPECT_EQ(hits, 2U);
    const ParentNames single{ names.back() };
    auto same = index.Resolve(bindings, single, hits);
    ASSERT_EQ(same.size(), 1U);
    EXPECT_EQ(hits, 1U);
    index.Invalidate(b);
    bindings.erase(b);
    auto survivor = index.Resolve(bindings, ParentNames{ names.front() }, hits);
    ASSERT_EQ(survivor.size(), 1U);
    EXPECT_EQ(*survivor.front(), 71U);
    EXPECT_EQ(hits, 0U);
    EXPECT_TRUE(index.Resolve(bindings, single, hits).empty());
    bindings.emplace(b, 79);
    auto next = index.Resolve(bindings, single, hits);
    ASSERT_EQ(next.size(), 1U);
    EXPECT_EQ(*next.front(), 79U);
    EXPECT_EQ(hits, 0U);
    index.Clear();
    bindings.clear();
    EXPECT_TRUE(index.Resolve(bindings, names, hits).empty());
}

TEST(NativeRowIndex, ParallelSnapshotPinsEachGrantAndRejectsRevocation)
{
    auto jobs = [](size_t count, const std::function<void(size_t)> &run) {
        std::vector<std::thread> workers;
        for (size_t i = 1; i < count; ++i) {
            workers.emplace_back(run, i);
        }
        run(0);
        for (auto &worker : workers) {
            worker.join();
        }
        return true;
    };
    const Layout src{ 64, 64 * 656, { { 0, 656, 656 } } };
    const Layout dst{ 1, 656, { { 0, 656, 656 } } };
    auto pool = std::make_shared<Domain>(true, jobs);
    auto scope = std::make_shared<Scope>(pool);
    auto table = std::make_shared<Table>(pool, 64);
    std::shared_ptr<Grant> grant;
    std::vector<Row> rows;
    for (int64_t p = 0; p < 4096; ++p) {
        if (p % 64 == 0) {
            grant = std::make_shared<Grant>(scope, std::to_string(p / 128), 64 * src.bytes, src.bytes);
        }
        table->Set(p, grant, p % 64 * src.bytes, UINT64_MAX);
        rows.push_back({ 0, p * 64, p });
    }
    auto sel = Select(rows, 64, rows.size());
    auto invoke = [&] {
        return Lookup(pool, *sel, { { { 0, table } } }, src, dst, { rows.size() * dst.bytes });
    };
    auto lease = invoke();
    ASSERT_TRUE(lease);
    const auto plan = lease->plan;
    EXPECT_TRUE(ValidReadPlan(*plan));
    EXPECT_EQ(plan->parallelShards, pool->Jobs(sel->pages.size()) > 1 ? pool->Jobs(sel->pages.size()) : 0U);
    EXPECT_EQ(plan->parents.empty(), !(FastRowsEnabled() && CompactPlanEnabled()));
    EXPECT_EQ(lease->grants.size(), 64U);
    ASSERT_EQ(plan->KeyCount(), 32U);
    EXPECT_EQ(plan->Key(31), "31");
    EXPECT_FALSE(ValidReadPlan(*plan, 1));
    EXPECT_TRUE(ValidReadPlan(*plan, 2));
    EXPECT_EQ(plan->size, 2048 * 656U);
    EXPECT_EQ(plan->spans.front()[0], plan->spans[64][0]);
    EXPECT_FALSE(grant->Retire());
    grant->Revoke(63 * src.bytes);
    EXPECT_FALSE(invoke());
    EXPECT_FALSE(scope->Close());
    lease->Release();
    EXPECT_TRUE(grant->Retire());
    EXPECT_TRUE(scope->Close());
    EXPECT_FALSE(invoke());
    if (!plan->parents.empty()) {
        plan->parents[1] = plan->parents[0];
        EXPECT_FALSE(ValidReadPlan(*plan));
        plan->parents[0].reset();
        EXPECT_FALSE(ValidReadPlan(*plan));
    }
}

TEST(NativeRowIndex, AppendLocalPublishesAllMasksOnceOrLeavesTableUnchanged)
{
    auto domain = std::make_shared<Domain>(true, nullptr, true, true, true, true, true);
    Table table(domain, 8);
    for (auto page : { 1U, 2U, 71U }) {
        table.Set(page, nullptr, 0, 1);
    }
    auto initial = table.Revision();
    EXPECT_THROW(table.AppendLocal({}, {}), std::invalid_argument);
    EXPECT_THROW(table.AppendLocal({ 1 }, { 3, 3 }), std::invalid_argument);
    EXPECT_FALSE(table.AppendLocal({ 71, 2 }, { 3, 3 }));     // Missing a shared slot.
    EXPECT_FALSE(table.AppendLocal({ 1, 2 }, { 3, 5 }));      // Would split a compact run.
    EXPECT_FALSE(table.AppendLocal({ 1, 2, 1 }, { 3, 3, 3 }));
    for (auto invalid : { 0U, 1U, 2U, 7U, 257U }) {
        EXPECT_FALSE(table.AppendLocal({ 1, 2, 71 }, { 3, 3, invalid }));
    }
    EXPECT_FALSE(table.AppendLocal({ 1, 2, 72 }, { 3, 3, 3 }));
    EXPECT_EQ(table.Revision(), initial);
    auto check = [&](uint64_t first, uint64_t last) {
        Domain::Update lock(*domain);
        uint64_t offset;
        EXPECT_EQ(table.FindLocked(1, offset)->mask, first);
        EXPECT_EQ(table.FindLocked(2, offset)->mask, first);
        EXPECT_EQ(table.FindLocked(71, offset)->mask, last);
    };
    check(1, 1);
    EXPECT_TRUE(table.AppendLocal({ 71, 2, 1 }, { 5, 3, 3 }));
    EXPECT_EQ(table.Revision(), initial + 1);
    check(3, 5);
    table.Erase(2);
    EXPECT_TRUE(table.AppendLocal({ 1, 71 }, { 7, 7 }));
    table.Clear();
    EXPECT_FALSE(table.AppendLocal({ 1, 71 }, { 15, 15 }));
}

TEST(NativeRowIndex, AppendLocalKeepsRemoteAndRetiredEntriesOutOfBatches)
{
    for (const bool compact : { false, true }) {
        auto domain = std::make_shared<Domain>(true, nullptr, compact, true, true, true, true);
        auto scope = std::make_shared<Scope>(domain);
        auto first = std::make_shared<Grant>(scope, "head", 128, 64);
        auto second = std::make_shared<Grant>(scope, "next", 128, 64);
        Table table(domain, 64);
        table.Set(0, first, 0, 1);
        table.Set(1, second, 0, 1);
        table.Set(2, nullptr, 0, 1);
        table.Set(3, nullptr, 0, 1);
        auto before = table.StorageStats();
        EXPECT_EQ(before.at(compact ? "tail_chunks" : "dense_chunks"), 1U);
        EXPECT_FALSE(table.AppendLocal({ 2, 0 }, { 3, 3 }));
        first->Revoke(0);
        EXPECT_TRUE(first->Retire());
        EXPECT_FALSE(table.AppendLocal({ 2, 0 }, { 3, 3 }));
        EXPECT_TRUE(table.AppendLocal({ 2, 3 }, { 3, (uint64_t{ 1 } << 63) | 1 }));
        EXPECT_EQ(table.StorageStats(), before);
        EXPECT_FALSE(first->live.test(0));
        EXPECT_TRUE(second->live.test(0));
        Domain::Update lock(*domain);
        uint64_t offset;
        EXPECT_EQ(table.FindLocked(0, offset)->grant, first);
        EXPECT_EQ(table.FindLocked(1, offset)->grant, second);
        EXPECT_EQ(table.FindLocked(2, offset)->mask, 3U);
        EXPECT_EQ(table.FindLocked(3, offset)->mask, (uint64_t{ 1 } << 63) | 1);
    }
}

TEST(NativeRowIndex, SparseSealsPreservePinnedHistoryAndRevokeIndependently)
{
    const auto domain = std::make_shared<Domain>(true, nullptr, true, true, true, true, true);
    const auto scope = std::make_shared<Scope>(domain);
    auto table = std::make_shared<Table>(domain, 64);
    const auto bytes = interleaved.bytes;
    auto parent = [&](const char *key) { return std::make_shared<Grant>(scope, key, 64 * bytes, bytes); };
    auto a = parent("a"), b = parent("b"), first = parent("first"), second = parent("second");
    for (size_t slot = 0; slot < 64; ++slot) {
        table->Set(slot, slot < 16 ? a : b, slot * bytes, UINT64_MAX);
    }
    auto read = [&] {
        auto sel = Select({ { 0, 64 * 62 + 1, 0 }, { 0, 64 * 19, 1 } }, 64, 2);
        return Lookup(domain, *sel, { { { 0, table } } }, interleaved, linear, { 2 * linear.bytes });
    };
    const auto compact = table->StorageBytes();
    auto old = read();
    ASSERT_TRUE(old);
    table->Set(62, first, 0, 3);
    table->Set(19, second, bytes, 1);
    auto stats = table->StorageStats();
    EXPECT_EQ(stats.at("tail_chunks"), 1U);
    EXPECT_EQ(stats.at("tail_entries"), 2U);
    EXPECT_EQ(stats.at("dense_chunks"), 0U);
    EXPECT_EQ(table->StorageBytes(), compact + 2 * sizeof(Entry));
    auto fresh = read();
    ASSERT_TRUE(fresh);
    EXPECT_EQ(old->plan->Key(0), "b");
    EXPECT_EQ(fresh->plan->Key(0), "first");
    EXPECT_EQ(fresh->plan->Key(1), "second");
    table->Set(19, nullptr, 0, 1);
    ASSERT_TRUE(read());
    table->Set(19, second, bytes, 1);
    table->Set(62, first, 0, 1);
    EXPECT_FALSE(read());
    table->Set(62, first, 0, 3);
    table->Set(48, nullptr, 0, 1);
    EXPECT_EQ(table->StorageStats().at("dense_chunks"), 1U);
    table->Erase(48);
    EXPECT_EQ(table->StorageStats().at("tail_entries"), 2U);
    first->Revoke(0);
    EXPECT_FALSE(read());
    EXPECT_FALSE(first->Retire());
    table->Set(19, b, 19 * bytes, UINT64_MAX);
    table->Set(62, b, 62 * bytes, UINT64_MAX);
    ASSERT_TRUE(read());
    EXPECT_EQ(table->StorageBytes(), compact);
    table->Clear();
    EXPECT_EQ(table->StorageBytes(), 0U);
    EXPECT_FALSE(scope->Close());
    std::thread release([&] {
        old->Release();
        fresh->Release();
    });
    release.join();
    EXPECT_TRUE(first->Retire());
    EXPECT_TRUE(scope->Close());
}

TEST(NativeRowIndex, SparseTailPromotionDoesNotKeepEvictedGrantsAlive)
{
    const auto domain = std::make_shared<Domain>(true, nullptr, true, true, true, true, true);
    const auto scope = std::make_shared<Scope>(domain);
    Table table(domain, 64);
    auto grant = [&](const char *key) { return std::make_shared<Grant>(scope, key, 64, 64); };
    auto first = grant("a"), second = grant("b"), low = grant("low"), high = grant("high");
    table.Set(12, first, 0, 1);
    table.Set(24, second, 0, 1);
    table.Set(63, high, 0, 3);
    table.Set(0, low, 0, 7);
    ASSERT_EQ(table.StorageStats().at("tail_entries"), 2U);
    table.Erase(12);
    table.Erase(24);
    EXPECT_EQ(first.use_count(), 1);
    EXPECT_EQ(second.use_count(), 1);
    EXPECT_EQ(table.StorageStats().at("tail_entries"), 0U);
    EXPECT_EQ(table.StorageStats().at("two_run_chunks"), 1U);
    uint64_t offset = 1;
    ASSERT_EQ(table.FindLocked(63, offset)->grant, high);
    EXPECT_EQ(offset, 0U);
    ASSERT_EQ(table.FindLocked(0, offset)->grant, low);
    EXPECT_EQ(offset, 0U);
    table.Clear();
    EXPECT_EQ(low.use_count(), 1);
    EXPECT_EQ(high.use_count(), 1);
}

TEST(NativeRowIndex, SparseTailUpdatesMatchDenseOracle)
{
    const auto domain = std::make_shared<Domain>(true, nullptr, true, true, true, true, true);
    auto scope = std::make_shared<Scope>(domain);
    std::vector<std::shared_ptr<Grant>> parents{ nullptr };
    for (int i = 0; i < 4; ++i) {
        parents.push_back(std::make_shared<Grant>(scope, std::to_string(i), 4096, 64));
    }
    Table table(domain, 64);
    std::array<Entry, 64> expected{};
    std::mt19937 rng(1989);
    for (size_t i = 0; i < 2048; ++i) {
        const auto slot = rng() % 64;
        if (i % 11 == 0) {
            table.Clear();
            expected = {};
        } else if (rng() % 3 == 0) {
            table.Erase(slot);
            expected[slot] = {};
        } else {
            auto g = parents[rng() % parents.size()];
            uint64_t offset = g ? (rng() % 64) * 64 : 0;
            uint64_t mask = rng() | 1;
            table.Set(slot, g, offset, mask);
            expected[slot] = { g, offset, mask };
        }
        for (size_t j = 0; j < 64; ++j) {
            uint64_t offset = 0;
            auto *entry = table.FindLocked(j, offset);
            ASSERT_EQ(entry != nullptr, expected[j].mask != 0);
            if (entry) {
                ASSERT_EQ(entry->grant, expected[j].grant);
                ASSERT_EQ(offset, expected[j].offset);
                ASSERT_EQ(entry->mask, expected[j].mask);
            }
        }
    }
}

TEST(NativeRowIndex, CompactAfterPrivateTailReplacementOrEviction)
{
    auto domain = std::make_shared<Domain>(true, nullptr, true, true, true, true, false);
    auto scope = std::make_shared<Scope>(domain);
    auto a = std::make_shared<Grant>(scope, "head", 64 * 512, 512);
    auto b = std::make_shared<Grant>(scope, "next", 64 * 512, 512);
    Table table(domain, 64);
    table.Set(0, a, 63 * 512, UINT64_MAX);
    for (uint64_t i = 1; i < 64; ++i) {
        table.Set(i, b, (i - 1) * 512, UINT64_MAX);
    }
    table.Set(45, nullptr, 0, 7);
    ASSERT_EQ(table.StorageStats().at("dense_chunks"), 1U);
    table.Set(45, b, 44 * 512, UINT64_MAX);
    ASSERT_EQ(table.StorageStats().at("two_run_chunks"), 1U);
    EXPECT_EQ(table.StorageStats().at("dense_chunks"), 0U);
    table.Set(2, b, 512, 1);
    ASSERT_EQ(table.StorageStats().at("dense_chunks"), 1U);
    table.Erase(2);
    EXPECT_EQ(table.StorageStats().at("dense_chunks"), 0U);
    uint64_t offset = 0;
    EXPECT_EQ(table.FindLocked(2, offset), nullptr);
    ASSERT_EQ(table.FindLocked(45, offset)->grant, b);
    EXPECT_EQ(offset, 44U * 512);
    ASSERT_EQ(table.FindLocked(0, offset)->grant, a);
    EXPECT_EQ(offset, 63U * 512);
}

TEST(NativeRowIndex, SplitChunksPreserveMisalignedExtentsMasksAndPrivateTails)
{
    const auto domain = std::make_shared<Domain>(true, nullptr, true, true, false, true, false);
    const auto scope = std::make_shared<Scope>(domain);
    const auto page = interleaved.bytes;
    const auto a = std::make_shared<Grant>(scope, "a", 64 * page, page);
    const auto b = std::make_shared<Grant>(scope, "b", 64 * page, page);
    auto table = std::make_shared<Table>(domain, 64);
    for (size_t p = 128; p > 0; --p) {
        table->Set(p, p <= 64 ? a : b, (p - 1) % 64 * page, UINT64_MAX);
    }
    auto stats = table->StorageStats();
    EXPECT_EQ(stats.at("chunks"), 3U);
    EXPECT_EQ(stats.at("two_run_chunks"), 1U);
    EXPECT_EQ(stats.at("dense_chunks"), 0U);
    const Tables layers{ { { 0, table } } };
    const auto rows = Select({ { 0, 64 * 64, 0 }, { 0, 65 * 64, 1 }, { 0, 66 * 64 + 7, 2 } }, 64, 3);
    auto read = [&] { return Lookup(domain, *rows, layers, interleaved, linear, { 3 * linear.bytes }); };
    auto old = read();
    ASSERT_TRUE(old);
    EXPECT_EQ(old->plan->ranges.front().offset, 63 * page);
    EXPECT_EQ(old->plan->ranges.back().offset, page + 7 * linear.bytes);
    table->Set(64, nullptr, 0, 1);
    auto tail = read();
    ASSERT_TRUE(tail);
    EXPECT_EQ(tail->tails.size(), 1U);
    EXPECT_EQ(table->StorageStats().at("dense_chunks"), 0U);
    table->Set(66, a, 0, 1);
    EXPECT_EQ(table->StorageStats().at("dense_chunks"), 1U);
    EXPECT_FALSE(read());
    table->Set(66, a, 0, 255);
    auto fresh = read();
    ASSERT_TRUE(fresh);
    EXPECT_EQ(fresh->plan->Key(0), "b");
    EXPECT_EQ(fresh->plan->Key(1), "a");
    EXPECT_EQ(old->plan->Key(0), "a");
    table->Erase(65);
    EXPECT_FALSE(read());
    for (size_t i = 64; i < 127; ++i) {
        table->Erase(i);
    }
    EXPECT_EQ(table->StorageStats().at("dense_chunks"), 0U);
    uint64_t offset = 0;
    const auto *last = table->FindLocked(127, offset);
    ASSERT_TRUE(last);
    EXPECT_EQ(last->grant, b);
    EXPECT_EQ(offset, 62 * page);
    b->Revoke(page);
    EXPECT_FALSE(b->Retire());
    table->Clear();
    EXPECT_FALSE(scope->Close());
    old.reset();
    tail.reset();
    fresh.reset();
    EXPECT_TRUE(b->Retire());
    EXPECT_TRUE(scope->Close());
}

TEST(NativeRowIndex, CompactDirectoryCoversWideBatchesAndBoundsSparseIds)
{
    const auto domain = std::make_shared<Domain>(true, nullptr, true, false, false, true);
    const auto scope = std::make_shared<Scope>(domain);
    const auto grant = std::make_shared<Grant>(scope, "g", 64, 64);
    Table table(domain, 64);
    constexpr size_t count = 8200;
    for (size_t i = 0; i < count; ++i) {
        table.Set(i * 64, grant, 0, 1);
    }
    table.Set(UINT64_MAX, grant, 0, 2);
    const auto stats = table.StorageStats();
    EXPECT_EQ(stats.at("direct_chunks"), count);
    EXPECT_EQ(stats.at("direct_slots"), count);
    EXPECT_EQ(stats.at("chunks"), count + 1);
    EXPECT_EQ(stats.at("dense_chunks"), 0U);
    table.Erase(8192 * 64);
    EXPECT_EQ(table.StorageStats().at("direct_chunks"), count - 1);
    uint64_t offset = 0;
    EXPECT_EQ(table.FindLocked(8192 * 64, offset), nullptr);
    const auto *far = table.FindLocked(UINT64_MAX, offset);
    ASSERT_NE(far, nullptr);
    EXPECT_EQ(far->mask, 2U);
    EXPECT_EQ(offset, 0U);
    table.Clear();
    EXPECT_EQ(table.StorageBytes(), 0U);
}

TEST(NativeRowIndex, RevisionDetectsChangesBetweenSubmissionAndPinnedLookupIncludingABA)
{
    auto domain = std::make_shared<Domain>(true);
    auto scope = std::make_shared<Scope>(domain);
    auto grant = std::make_shared<Grant>(scope, "page", 2 * c4.bytes, c4.bytes);
    auto table = std::make_shared<Table>(domain, 64);
    const auto initial = table->Revision();
    table->Set(0, grant, 0, 1);
    auto submitted = table->Revision();
    EXPECT_GT(submitted, initial);
    table->Erase(42);
    EXPECT_EQ(table->Revision(), submitted);
    const auto rows = Select({ { 0, 0, 0 } }, 64, 1);
    auto read = [&] { return Lookup(domain, *rows, { { { 0, table } } }, c4, linear, { linear.bytes }); };
    auto old = read();
    ASSERT_TRUE(old);
    std::thread writer([&] {
        table->Set(0, grant, c4.bytes, 1);
        table->Set(0, grant, 0, 1);
    });
    writer.join();
    ASSERT_TRUE(read());
    EXPECT_GT(table->Revision(), submitted);
    submitted = table->Revision();
    table->Erase(0);
    EXPECT_GT(table->Revision(), submitted);
    EXPECT_FALSE(read());
    table->Set(0, grant, 0, 1);
    submitted = table->Revision();
    table->Clear();
    EXPECT_GT(table->Revision(), submitted);
    EXPECT_FALSE(grant->Retire());
    old->Release();
    EXPECT_TRUE(grant->Retire());
}

TEST(NativeRowIndex, SharedSnapshotPinsDistinctScopesAndReleasesOnceAcrossThreads)
{
    const auto domain = std::make_shared<Domain>(true, nullptr, true, true, true);
    const auto first = std::make_shared<Scope>(domain);
    const auto second = std::make_shared<Scope>(domain);
    const auto page = interleaved.bytes;
    const auto a = std::make_shared<Grant>(first, "a", page, page);
    const auto b = std::make_shared<Grant>(second, "b", page, page);
    const auto c = std::make_shared<Grant>(first, "c", page, page);
    auto table = std::make_shared<Table>(domain, 64);
    table->Set(0, a, 0, 1);
    table->Set(1, b, 0, 1);
    table->Set(2, c, 0, 1);
    const Tables layers{ { { 0, table } } };
    const auto rows = Select({ { 0, 0, 0 }, { 0, 64, 1 }, { 0, 128, 2 } }, 64, 3);
    auto read = [&] { return Lookup(domain, *rows, layers, interleaved, linear, { 3 * linear.bytes }); };
    auto old = read();
    auto other = read();
    ASSERT_TRUE(old && other);
    EXPECT_EQ(old->scopes, 2U);
    EXPECT_EQ(first->active, 2U);
    EXPECT_EQ(second->active, 2U);
    EXPECT_EQ(a->active, 2U);
    std::atomic<size_t> invalid{ 0 };
    auto reader = [&] {
        for (int i = 0; i < 100; ++i) {
            auto lease = read();
            if (!lease || lease->scopes != 2 || lease->grants.size() < 2 || !ValidReadPlan(*lease->plan)) {
                ++invalid;
            }
        }
    };
    std::thread one(reader);
    std::thread two(reader);
    for (int i = 0; i < 100; ++i) {
        table->Set(2, i % 2 ? c : a, 0, 1);
    }
    one.join();
    two.join();
    EXPECT_EQ(invalid.load(), 0U);
    c->Revoke(0);
    EXPECT_FALSE(read());
    EXPECT_FALSE(c->Retire());
    EXPECT_FALSE(first->Close());
    std::thread release([&] { old->Release(); });
    old->Release();
    release.join();
    EXPECT_EQ(first->active, 1U);
    EXPECT_EQ(second->active, 1U);
    EXPECT_EQ(c->active, 1U);
    std::thread finalizer([&] { other.reset(); });
    finalizer.join();
    EXPECT_TRUE(c->Retire());
    EXPECT_TRUE(first->Close());
    EXPECT_TRUE(second->Close());
}

TEST(NativeRowIndex, DenseChunkAndOrdinalHintsSurviveReorderEraseAndSparseReuse)
{
    auto domain = std::make_shared<Domain>(true);
    auto scope = std::make_shared<Scope>(domain);
    auto table = std::make_shared<Table>(domain, 64);
    constexpr int64_t distant = int64_t{ 1 } << 32;
    auto page = [&](uint64_t id, std::string key) {
        auto grant = std::make_shared<Grant>(scope, key, interleaved.bytes, interleaved.bytes);
        table->Set(id, grant, 0, UINT64_MAX);
    };
    page(0, "first");
    page(distant, "far");
    page(64, "next");
    EXPECT_LT(table->StorageBytes(), 512U);
    const Tables layers{ { { 0, table } } };
    auto read = [&](int64_t a, int64_t b) {
        auto rows = Select({ { 0, a * 64, 0 }, { 0, b * 64, 1 }, { 0, a * 64 + 1, 2 } }, 64, 3);
        return Lookup(domain, *rows, layers, interleaved, linear, { 3 * linear.bytes });
    };
    auto old = read(0, 64);
    auto flipped = read(64, 0);
    ASSERT_TRUE(old && flipped);
    EXPECT_EQ(flipped->plan->Key(1), "first");
    table->Erase(0);
    EXPECT_FALSE(read(0, 64));
    page(0, "new");
    auto fresh = read(0, distant);
    ASSERT_TRUE(fresh);
    EXPECT_EQ(fresh->plan->Key(0), "new");
    EXPECT_EQ(fresh->plan->Key(1), "far");
    EXPECT_EQ(old->plan->Key(0), "first");
    table->Clear();
    EXPECT_EQ(table->StorageBytes(), 0U);
    EXPECT_FALSE(read(0, 64));
}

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

TEST(NativeRows, RadixMatchesFullPackedOrderAndResizesAcrossCalls)
{
    std::mt19937_64 random(3351);
    for (size_t n : { 0U, 1U, 511U, 1023U, 1024U, 1025U, 8192U, 4096U, 10000U, 10001U }) {
        for (size_t shape : { 0U, 1U, 2U, 3U, 4U, 5U }) {
            std::vector<PackedPiece> input;
            for (size_t i = 0; i < n; ++i) {
                auto source = random() % PackedPiece::LIMIT;
                auto key = random() % MAX_SPANS;
                auto index = i;
                if (shape == 1 || shape == 2) {
                    // Common high one-bits and duplicated sources with sorted or shuffled ordinals.
                    key = MAX_SPANS - 1;
                    source = PackedPiece::LIMIT - 1 - (random() % 4);
                    index = shape == 1 ? i : random() % (1U << PackedPiece::BITS);
                } else if (shape >= 3) {
                    key = 0;
                    source = shape == 3 ? i : shape == 4 ? n - i : 0;
                }
                input.emplace_back(key, source, index);
            }
            auto expected = input;
            std::sort(expected.begin(), expected.end());
            SortPacked(input);
            ASSERT_TRUE(std::equal(input.begin(), input.end(), expected.begin(),
                                   [](auto &a, auto &b) { return a.word == b.word; }))
                << "count=" << n << " shape=" << shape;
        }
    }
}

template <uint64_t Stride>
void CheckJoinedSort()
{
    std::mt19937_64 random(815);
    for (size_t keys : { 1, 32, 2048, 4096 }) {
        std::vector<PackedPiece> pieces;
        for (size_t i = 0; i < 8192; ++i) {
            auto source = random() % 4096 * Stride;
            auto key = random() % keys;
            if (i % 32 == 0 || i % 32 == 1) {
                source = 4095 * Stride;
                key = keys - 1;
            }
            pieces.emplace_back(key, source, 2 * i);
        }
        auto expected = pieces;
        std::sort(expected.begin(), expected.end());
        ASSERT_TRUE(SortJoinedRows<Stride>(pieces, keys));
        ASSERT_TRUE(std::equal(pieces.begin(), pieces.end(), expected.begin(),
                               [](auto &a, auto &b) { return a.word == b.word; }));
    }
    for (const auto &bad : { PackedPiece{ 0, 4096 * Stride, 2046 }, PackedPiece{ 0, 1, 2046 },
                             PackedPiece{ 0, 0, 2 }, PackedPiece{ 1, 0, 2046 } }) {
        std::vector<PackedPiece> pieces;
        for (size_t i = 0; i < 1023; ++i) {
            pieces.emplace_back(0, (i * 67 % 128) * Stride, 2 * i);
        }
        pieces.push_back(bad);
        auto expected = pieces;
        ASSERT_FALSE(SortJoinedRows<Stride>(pieces, 1));
        ASSERT_TRUE(std::equal(pieces.begin(), pieces.end(), expected.begin(),
                               [](auto &a, auto &b) { return a.word == b.word; }));
        std::sort(expected.begin(), expected.end());
        EXPECT_FALSE(SortPacked(pieces, Stride, 1));
        ASSERT_TRUE(std::equal(pieces.begin(), pieces.end(), expected.begin(),
                               [](auto &a, auto &b) { return a.word == b.word; }));
    }
}

TEST(NativeRows, JoinedSortPreservesFullOrderAndRejectsUnsupportedShapes)
{
    CheckJoinedSort<584>();
    CheckJoinedSort<640>();
    CheckJoinedSort<1024>();
}

TEST(NativeRows, LinearBucketOrderPreservesSparseParentsRepeatedRowsAndPadding)
{
    constexpr size_t keys = 5000;
    constexpr size_t count = keys + 2048;
    std::vector<Row> rows;
    for (int64_t n = 0; n < static_cast<int64_t>(count); ++n) {
        const int64_t key = n % keys;
        const int64_t row = n >= static_cast<int64_t>(keys) && n % 2 ? 13 : 56;
        rows.push_back({ 0, key * 64 + row, n });
    }
    auto selection = Select(rows, 64, count);
    for (const uint64_t width : { 584U, 656U, 704U }) {
        const Layout src{ 64, width * 64, { { 0, width, width } } };
        const Layout dst{ 16, width * 16 + 128, { { 0, width, width } } };
        const std::vector<uint64_t> bounds{ count / 16 * dst.bytes + count % 16 * width };
        std::vector<uint64_t> lengths(keys, src.bytes * 64);
        std::vector<Slice> slices;
        for (const auto &page : selection->pages) {
            slices.push_back({ std::get<1>(page), 63 * src.bytes });
        }
        for (bool tooLarge : { false, true }) {
            if (tooLarge) {
                lengths.back() += src.bytes;
                slices.back()[1] += src.bytes;
            }
            const auto plan = Build(*selection, lengths, slices, src, dst, bounds);
            const auto wide = BuildSorted<Piece>(*selection, lengths, slices, src, dst, bounds);
            ASSERT_TRUE(plan && wide);
            const bool fast = plan->linearPlan && !plan->maskedJoined && RowSortEnabled()
                              && RadixSortEnabled() && !tooLarge && width != 704;
            EXPECT_EQ(plan->rowSortStride, fast ? width : 0);
            EXPECT_EQ(plan->spans, wide->spans);
            EXPECT_EQ(plan->sizes, wide->sizes);
            EXPECT_EQ(plan->size, (keys + 1024) * width);
            EXPECT_EQ(plan->copied, count * width);
            ASSERT_EQ(plan->ranges.size(), wide->ranges.size());
            for (size_t i = 0; i < plan->ranges.size(); ++i) {
                const auto &a = plan->ranges[i];
                const auto &b = wide->ranges[i];
                ASSERT_EQ(std::tie(a.key, a.offset, a.length), std::tie(b.key, b.offset, b.length));
            }
        }
    }
}

TEST(NativeRows, LargePackedScatterMatchesWidePlanWithDuplicateSources)
{
    constexpr size_t count = 8192;
    std::vector<Row> rows;
    for (int64_t i = 0; i < static_cast<int64_t>(count); ++i) {
        const auto j = i % 64 == 63 ? i - 1 : i;
        const auto page = j * 67 % 2048;
        const auto row = (j * 13 + j / 2048 * 31) % 64;
        rows.push_back({ 0, page * 64 + row, i });
    }
    auto selection = Select(rows, 64, count);
    std::vector<Slice> slices;
    for (const auto &entry : selection->pages) {
        const auto page = std::get<1>(entry);
        slices.push_back({ page / 64, page % 64 * interleaved.bytes });
    }
    const std::vector<uint64_t> lengths(32, 64 * interleaved.bytes);
    const std::vector<uint64_t> bounds{ count * linear.bytes };
    auto packed = Build(*selection, lengths, slices, interleaved, linear, bounds);
    auto wide = BuildSorted<Piece>(*selection, lengths, slices, interleaved, linear, bounds);
    ASSERT_TRUE(packed && wide);
    const bool masked = (RowMaskEnabled() || SparseMaskEnabled()) && DensePlanEnabled()
                        && FastRowsEnabled() && !C4PlanesEnabled();
    EXPECT_EQ(packed->maskedJoined, masked);
    EXPECT_EQ(packed->rowSortStride, !masked && RadixSortEnabled() && RowSortEnabled() ? 584 : 0);
    EXPECT_EQ(wide->rowSortStride, 0);
    EXPECT_EQ(packed->size, wide->size);
    EXPECT_EQ(packed->copied, count * linear.bytes);
    EXPECT_EQ(packed->sizes, wide->sizes);
    EXPECT_EQ(packed->spans, wide->spans);
    EXPECT_EQ(packed->c4Planes, wide->c4Planes);
    ASSERT_EQ(packed->ranges.size(), wide->ranges.size());
    for (size_t i = 0; i < packed->ranges.size(); ++i) {
        const auto &a = packed->ranges[i];
        const auto &b = wide->ranges[i];
        ASSERT_EQ(std::tie(a.key, a.offset, a.length), std::tie(b.key, b.offset, b.length));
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

TEST(NativeRows, StridedC4SkipsPaddingAndKeepsDuplicateDestinations)
{
    for (uint64_t stride : { 640U, 1024U }) {
        const uint64_t page = 64 * stride;
        const Layout src{ 64, page, { { 0, stride, 576 }, { 576, stride, 8 } } };
        ASSERT_TRUE(IsInterleavedC4(src));
        auto selected = Select({ { 0, 63, 2 }, { 0, 62, 0 }, { 0, 63, 1 }, { 0, 64, 3 } }, 64, 64);
        const std::vector<Slice> slices{ { 0, page }, { 0, 2 * page } };
        for (const auto &dst : { linear, c4 }) {
            auto plan = Build(*selected, { page * 3 }, slices, src, dst, { dst.bytes * 4 }, RowPolicy{ 1168, 50, {} });
            ASSERT_TRUE(plan);
            EXPECT_FALSE(plan->c4Planes);
            EXPECT_EQ(plan->copied, 4 * 584U);
            EXPECT_EQ(plan->size, 3 * 584U);
            EXPECT_EQ(plan->extraBytes, 0U);
            ASSERT_EQ(plan->ranges.size(), 3U);
            for (size_t i = 0; i < 3; ++i) {
                EXPECT_EQ(plan->ranges[i].offset, page + stride * (62 + i));
                EXPECT_EQ(plan->ranges[i].length, 584U);
            }
            EXPECT_EQ(plan->spans[0][0], 584);
            EXPECT_EQ(plan->spans[1][0], 1160);
            EXPECT_EQ(plan->spans[4][0], 584);
            plan->keys = { "extent" };
            EXPECT_TRUE(ValidReadPlan(*plan));
        }
        EXPECT_THROW(Build(*selected, { page * 3 - 1 }, slices, src, linear, { 4 * 584 }), std::invalid_argument);
        EXPECT_THROW(Build(*selected, { page * 4 }, { { 0, 1 }, { 0, page } }, src, linear, { 4 * 584 }),
                     std::invalid_argument);
        auto bad = src;
        bad.segments[1][1] = 584;
        EXPECT_FALSE(IsInterleavedC4(bad));
    }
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

TEST(NativeRows, ClientOnlySparseExtentCanExceedPackedWireLimit)
{
    const Layout uniform{ 64, 64 * 656, { { 0, 656, 656 } } };
    for (auto n : { 256U, 257U, 1024U, 2048U }) {
        std::vector<Row> rows;
        for (uint32_t i = 0; i < n; ++i) {
            rows.push_back({ 0, i * 2, i });
        }
        auto sel = Select(rows, 64, n);
        for (const auto &layout : { uniform, interleaved }) {
            std::vector<Slice> slices;
            for (size_t i = 0; i < sel->pages.size(); ++i) {
                slices.push_back({ 0, i * layout.bytes });
            }
            const auto &dst = layout.bytes == uniform.bytes ? uniform : c4;
            auto build = [&](bool physical) {
                RowPolicy policy;
                policy.directRanges = physical;
                return Build(*sel, { 64 * layout.bytes }, slices, layout, dst, { 64 * dst.bytes }, policy);
            };
            EXPECT_EQ(build(false) != nullptr, n == 256);
            auto p = build(true);
            ASSERT_TRUE(p);
            EXPECT_EQ(p->size, n * (layout.bytes / 64));
            EXPECT_EQ(p->ranges.size(), n);
            p->keys = { "extent" };
            EXPECT_EQ(ValidReadPlan(*p), n == 256);
            if (FastRowsEnabled()) {
                p->keys.clear();
                p->parents.push_back(std::make_shared<ParentName>("extent"));
                EXPECT_TRUE(ValidReadPlan(*p));
                p->ranges.back().offset = 0;
                EXPECT_FALSE(ValidReadPlan(*p));
            }
        }
    }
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

TEST(NativeRows, DenseGridAgreesWithHashForWorkerAndOutlierAddresses)
{
    std::vector<Row> rows;
    auto compare = [&](uint64_t capacity) {
        auto fast = Select(rows, 64, capacity, true);
        auto ref = Select(rows, 64, capacity, false);
        EXPECT_EQ(fast->pages, ref->pages);
        ASSERT_EQ(fast->items.size(), ref->items.size());
        for (size_t i = 0; i < fast->items.size(); ++i) {
            EXPECT_EQ(fast->items[i].target, ref->items[i].target);
            EXPECT_EQ(fast->items[i].page, ref->items[i].page);
            EXPECT_EQ(fast->items[i].row, ref->items[i].row);
        }
    };
    for (int i = 0; i < 4096; ++i) {
        rows.push_back({ INT64_MAX - i % 4, (i * 117 + 173) % 8192, i });
    }
    compare(4096);
    rows.push_back(rows[200]);
    compare(4096);
    rows.back()[1] ^= 1;
    EXPECT_THROW(Select(rows, 64, 4096, true), std::invalid_argument);
    rows.pop_back();
    std::reverse(rows.begin(), rows.end());
    compare(UINT64_MAX);
    rows.back() = { 0, INT64_MAX, INT64_MAX };
    compare(UINT64_MAX);
    rows.back()[1] = -1;
    EXPECT_THROW(Select(rows, 64, UINT64_MAX, true), std::invalid_argument);
    rows.back() = { 0, 0, 4096 };
    EXPECT_THROW(Select(rows, 64, 4096, true), std::invalid_argument);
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

TEST(NativeRowIndex, GapRequiresCompleteRemotePagesAndNeverCrossesSlice)
{
    auto pool = std::make_shared<Domain>();
    auto owner = std::make_shared<Scope>(pool);
    auto grant = std::make_shared<Grant>(owner, "extent", 2 * interleaved.bytes, interleaved.bytes);
    auto table = std::make_shared<Table>(pool, 64);
    auto sel = Select({ { 2, 62, 0 }, { 2, 64, 1 }, { 2, 66, 2 }, { 2, 66, 3 } }, 64, 4);
    table->Set(0, grant, 0, UINT64_MAX);
    table->Set(1, grant, interleaved.bytes, UINT64_MAX);
    Tables layers{ { { 2, table } } };
    auto get = [&](uint32_t pct) {
        return Lookup(pool, *sel, layers, interleaved, linear, { 4 * 584 }, { 1168, pct, {} });
    };
    auto batch = get(50);
    ASSERT_NE(batch, nullptr);
    auto &plan = *batch->plan;
    EXPECT_TRUE(ValidReadPlan(plan));
    ASSERT_EQ(plan.ranges.size(), 2U);
    EXPECT_EQ(plan.ranges[0].length, 584U);
    EXPECT_EQ(plan.ranges[1].offset, interleaved.bytes);
    EXPECT_EQ(plan.ranges[1].length, 3U * 584);
    EXPECT_EQ(plan.savedIntervals, 1U);
    EXPECT_EQ(plan.extraBytes, 584U);
    ASSERT_EQ(plan.spans.size(), 8U);
    EXPECT_EQ(plan.spans[4][0], 3 * 584);
    EXPECT_EQ(plan.spans[5][0], 3 * 584 + 576);
    EXPECT_EQ(plan.spans[6][0], plan.spans[4][0]);
    EXPECT_EQ(get(33)->plan->extraBytes, 0U);
    table->Set(1, grant, interleaved.bytes, 5);
    EXPECT_EQ(get(50)->plan->size, 3U * 584);
    table->Set(1, grant, interleaved.bytes, 1);
    EXPECT_EQ(get(50), nullptr);
    table->Set(0, nullptr, 0, UINT64_MAX);
    table->Set(1, grant, interleaved.bytes, UINT64_MAX);
    auto mixed = get(50);
    ASSERT_TRUE(mixed && mixed->tails.size() == 1);
    EXPECT_EQ(mixed->plan->extraBytes, 0U);
    grant->Revoke(interleaved.bytes);
    EXPECT_FALSE(get(50));
    EXPECT_FALSE(grant->Retire());
    mixed.reset();
    batch.reset();
    EXPECT_TRUE(grant->Retire());
    EXPECT_TRUE(owner->Close());
}

TEST(NativeRowIndex, CheapestHolesFirstAndDuplicatesDoNotInflateBudget)
{
    auto pool = std::make_shared<Domain>();
    auto owner = std::make_shared<Scope>(pool);
    auto grant = std::make_shared<Grant>(owner, "extent", interleaved.bytes, interleaved.bytes);
    auto table = std::make_shared<Table>(pool, 64);
    table->Set(0, grant, 0, UINT64_MAX);
    Tables layers{ { { 0, table } } };
    const std::vector<Row> rows{ { 0, 0, 0 }, { 0, 3, 1 }, { 0, 5, 2 }, { 0, 9, 3 },
                                 { 0, 14, 4 }, { 0, 20, 5 }, { 0, 20, 6 }, { 0, 20, 7 } };
    auto sel = Select(rows, 64, rows.size());
    for (uint32_t gap : { 584u, 1168u }) {
        for (uint32_t pct : { 0u, 16u, 17u, 34u, 49u, 50u }) {
            auto read = Lookup(pool, *sel, layers, interleaved, linear, { 8 * 584 }, { gap, pct, { true } });
            ASSERT_TRUE(read);
            auto &plan = *read->plan;
            const size_t holes = gap == 1168 && pct == 50 ? 3 : (pct >= 17 ? 1 : 0);
            ASSERT_EQ(plan.size, 584U * (6 + holes));
            EXPECT_EQ(plan.copied, 584U * 8);
            EXPECT_EQ(plan.savedIntervals, (holes + 1) / 2);
            EXPECT_EQ(plan.extraBytes, holes * 584);
            EXPECT_LE(plan.times.lockWait, plan.times.snapshot);
            EXPECT_LE(plan.times.sort + plan.times.merge, plan.times.build);
            EXPECT_TRUE(ValidReadPlan(plan));
            const bool planes = C4PlanesEnabled() && !holes;
            EXPECT_EQ(plan.c4Planes, planes);
            size_t i = 0;
            for (const auto &range : plan.ranges) {
                for (auto offset = range.offset; offset < range.offset + range.length; offset += 584, ++i) {
                    for (const auto &row : rows) {
                        if (row[1] * 584 == static_cast<int64_t>(offset)) {
                            EXPECT_EQ(plan.spans[row[2] * 2][0], planes ? i * 576 : i * 584);
                            EXPECT_EQ(plan.spans[row[2] * 2 + 1][0], planes ? 6 * 576 + i * 8 : i * 584 + 576);
                        }
                    }
                }
            }
        }
    }
}

TEST(NativeRowIndex, ReproduceStrideAliasingAndAvoidFalseBandwidthGains)
{
    auto pool = std::make_shared<Domain>();
    auto owner = std::make_shared<Scope>(pool);
    auto table = std::make_shared<Table>(pool, 64);
    for (int parent = 0; parent < 32; ++parent) {
        auto grant = std::make_shared<Grant>(owner, std::to_string(parent), 64 * interleaved.bytes,
                                             interleaved.bytes);
        for (int p = 0; p < 64; ++p) {
            table->Set(parent * 64 + p, grant, p * interleaved.bytes, UINT64_MAX);
        }
    }
    std::vector<Row> rows;
    for (int i = 0; i < 8192; ++i) {
        const int page = i * 67 % 2048;
        rows.push_back({ 0, page * 64 + (i * 13 + i / 2048 * 31) % 64, i });
    }
    auto sel = Select(rows, 64, rows.size());
    for (uint32_t gap : { 0u, 584u, 1168u }) {
        const auto extra = gap ? 3968u : 0u;
        auto read = Lookup(pool, *sel, { { { 0, table } } }, interleaved, linear, { rows.size() * 584 },
                           { gap, 50u, {} });
        ASSERT_TRUE(read);
        auto &plan = *read->plan;
        EXPECT_EQ(plan.ranges.size(), 8192u - extra);
        EXPECT_EQ(plan.size, (8192u + extra) * 584);
        EXPECT_EQ(plan.extraBytes, extra * 584);
        EXPECT_TRUE(ValidReadPlan(plan));
    }
}

TEST(NativeRows, PresortedRowsRequireMonotonePhysicalSlicesAndRows)
{
    const std::vector<uint64_t> lengths{ 2 * interleaved.bytes };
    const std::vector<uint64_t> bounds{ 4 * linear.bytes };
    for (const auto &slices : { std::vector<Slice>{ { 0, 0 }, { 0, interleaved.bytes } },
                                 std::vector<Slice>{ { 0, interleaved.bytes }, { 0, 0 } },
                                 std::vector<Slice>{ { 0, 0 }, { 0, 0 } } }) {
        auto sel = Select({ { 0, 63, 1 }, { 0, 63, 0 }, { 0, 64, 2 }, { 0, 65, 3 } }, 64, 4);
        for (int pass = 0; pass < 2; ++pass) {
            auto packed = Build(*sel, lengths, slices, interleaved, linear, bounds);
            auto wide = BuildSorted<Piece>(*sel, lengths, slices, interleaved, linear, bounds);
            ASSERT_TRUE(packed && wide);
            EXPECT_EQ(packed->directJoined, FastRowsEnabled() && DensePlanEnabled() && !C4PlanesEnabled()
                                               && pass == 0 && slices[0] < slices[1]);
            EXPECT_EQ(packed->spans, wide->spans);
            EXPECT_EQ(packed->sizes, wide->sizes);
            ASSERT_EQ(packed->ranges.size(), wide->ranges.size());
            for (size_t i = 0; i < packed->ranges.size(); ++i) {
                const auto &a = packed->ranges[i];
                const auto &b = wide->ranges[i];
                EXPECT_EQ(std::tie(a.key, a.offset, a.length), std::tie(b.key, b.offset, b.length));
            }
            std::swap(sel->items[2], sel->items[3]);
        }
        sel->items.back().target = 4;
        EXPECT_THROW(Build(*sel, lengths, slices, interleaved, linear, bounds), std::invalid_argument);
    }
}

TEST(NativeRows, JoinedMergePreservesDuplicatesAndRangeLimit)
{
    for (uint64_t stride : { 584, 640, 1024 }) {
        Layout src{ 64, stride * 64, { { 0, stride, 576 }, { 576, stride, 8 } } };
        std::vector<Row> rows;
        std::vector<Slice> slices;
        for (int i = 0; i < 256; ++i) {
            rows.push_back({ 0, (i * 67 % 256) * 2, i });
        }
        rows.push_back({ 0, 0, 256 });
        rows.push_back({ 0, 1, 257 });
        rows.push_back({ 0, 4096, 258 });
        const auto sel = Select(rows, 64, rows.size());
        for (const auto &[slot, page, mask, highest] : sel->pages) {
            slices.push_back({ page / 64, page % 64 * src.bytes });
        }
        const std::vector<uint64_t> lengths(2, 64 * src.bytes);
        const std::vector<uint64_t> bounds{ rows.size() * linear.bytes };
        auto packed = Build(*sel, lengths, slices, src, linear, bounds);
        auto wide = BuildSorted<Piece>(*sel, lengths, slices, src, linear, bounds);
        if (stride != 584) {
            EXPECT_FALSE(packed);
            EXPECT_FALSE(wide);
            continue;
        }
        ASSERT_TRUE(packed && wide);
        EXPECT_EQ(packed->fastJoined, FastRowsEnabled());
        EXPECT_EQ(packed->spans, wide->spans);
        EXPECT_EQ(packed->sizes, wide->sizes);
        ASSERT_EQ(packed->ranges.size(), 256U);
        for (size_t i = 0; i < packed->ranges.size(); ++i) {
            const auto &a = packed->ranges[i];
            const auto &b = wide->ranges[i];
            EXPECT_EQ(std::tie(a.key, a.offset, a.length), std::tie(b.key, b.offset, b.length));
        }
        rows[257][1] = 515;
        auto overflow = Select(rows, 64, rows.size());
        slices.insert(slices.end() - 1, Slice{ 0, 8 * src.bytes });
        EXPECT_FALSE(Build(*overflow, lengths, slices, src, linear, bounds));
    }
}

TEST(NativeRows, BorrowBindingsInPlanOrderOrDropAllBeforeColdBind)
{
    const std::string prefix(120, 'a');
    const std::vector<std::string> keys{ prefix + "2", prefix + "1", prefix + "3", prefix + "4" };
    std::unordered_map<std::string, uint64_t> bindings{ { keys[1], 10 }, { keys[0], 20 } };
    std::vector<std::string> cold;
    EXPECT_TRUE(ResolvePlanBindings(keys, bindings, cold).empty());
    EXPECT_EQ(cold, (std::vector<std::string>{ keys[2], keys[3] }));
    bindings.emplace(keys[3], 40);
    bindings.emplace(keys[2], 30);
    cold.clear();
    {
        auto found = ResolvePlanBindings(keys, bindings, cold);
        ASSERT_TRUE(cold.empty());
        ASSERT_EQ(found.size(), keys.size());
        for (size_t i = 0; i < keys.size(); ++i) {
            EXPECT_EQ(found[i], &bindings.at(keys[i]));
        }
    }
    bindings.erase(keys[0]);
    EXPECT_TRUE(ResolvePlanBindings(keys, bindings, cold).empty());
    EXPECT_EQ(cold, (std::vector<std::string>{ keys[0] }));
}

TEST(NativeRows, MaskedRowsRequireBoundedTightExtentsAndExactReads)
{
    std::vector<Row> rows;
    for (int64_t i = 0; i < 256; ++i) {
        rows.push_back({ 0, (255 - i) * 2, i });
    }
    auto selection = Select(rows, 64, rows.size());
    const std::vector<uint64_t> bounds{ rows.size() * linear.bytes };
    for (size_t width : { 8, 64, 65 }) {
        for (uint64_t stride : { 584, 640, 1024 }) {
            const Layout src{ 64, stride * 64, { { 0, stride, 576 }, { 576, stride, 8 } } };
            std::vector<Slice> slices;
            for (const auto &page : selection->pages) {
                slices.push_back({ 0, (width - 8 + std::get<1>(page)) * src.bytes });
            }
            for (uint32_t gap : { 0u, 584u }) {
                const RowPolicy policy{ gap, 10, {} };
                auto plan = Build(*selection, { width * src.bytes }, slices, src, linear, bounds, policy);
                auto wide = BuildSorted<Piece>(*selection, { width * src.bytes }, slices, src, linear, bounds, policy);
                ASSERT_TRUE(plan && wide);
                EXPECT_EQ(plan->maskedJoined, (RowMaskEnabled() || SparseMaskEnabled()) && FastRowsEnabled()
                                               && DensePlanEnabled() && !C4PlanesEnabled() && width <= 64
                                               && stride == 584 && !gap);
                EXPECT_EQ(plan->spans, wide->spans);
                EXPECT_EQ(plan->size, wide->size);
                EXPECT_EQ(plan->ranges.size(), wide->ranges.size());
            }
        }
    }
}

TEST(NativeRows, SparseMaskPreservesPhysicalOrderDuplicatesAndPartialLastBlock)
{
    for (const uint64_t keys : { 32, 64, 65 }) {
        std::vector<Row> rows;
        for (int64_t i = 0; i < 512; ++i) {
            const auto k = (511 - i) % static_cast<int64_t>(keys);
            const auto pos = (i / keys) % 3 == 0 ? 4095 : i * 137 % 4096;
            rows.push_back({ k, static_cast<int64_t>(pos), i });
        }
        auto selected = Select(rows, 64, rows.size());
        for (uint64_t width : { 584, 656 }) {
            const Layout src{ 64, width * 64, { { 0, width, width } } };
            const Layout dst{ 32, width * 32 + 128, { { 0, width, width } } };
            const std::vector<uint64_t> bounds{ 16 * dst.bytes - 128 };
            const std::vector<uint64_t> lengths(keys, 64 * src.bytes);
            std::vector<Slice> slices;
            for (const auto &page : selected->pages) {
                slices.push_back({ std::get<0>(page), std::get<1>(page) * src.bytes });
            }
            auto plan = Build(*selected, lengths, slices, src, dst, bounds);
            auto ref = BuildSorted<Piece>(*selected, lengths, slices, src, dst, bounds);
            ASSERT_TRUE(plan && ref);
            EXPECT_EQ(plan->maskedJoined, plan->linearPlan && keys <= 64 && SparseMaskEnabled());
            EXPECT_EQ(plan->spans, ref->spans);
            EXPECT_EQ(plan->size, ref->size);
            EXPECT_EQ(plan->sizes, ref->sizes);
            ASSERT_EQ(plan->ranges.size(), ref->ranges.size());
            for (size_t i = 0; i < ref->ranges.size(); ++i) {
                EXPECT_EQ(plan->ranges[i].key, ref->ranges[i].key);
                EXPECT_EQ(plan->ranges[i].offset, ref->ranges[i].offset);
                EXPECT_EQ(plan->ranges[i].length, ref->ranges[i].length);
            }
        }
    }
}

TEST(NativeRows, MaskedRowsFallBackForWideBatches)
{
    std::vector<Row> rows;
    std::vector<Slice> slices;
    for (size_t k = 0; k < 65; ++k) {
        slices.push_back({ k, 0 });
        for (int64_t i = 31; i >= 0; --i) {
            rows.push_back({ static_cast<int64_t>(k), i, static_cast<int64_t>(rows.size()) });
        }
    }
    auto selection = Select(rows, 64, rows.size());
    auto plan = Build(*selection, std::vector<uint64_t>(65, interleaved.bytes), slices, interleaved, linear,
                      { rows.size() * linear.bytes });
    ASSERT_TRUE(plan);
    EXPECT_FALSE(plan->maskedJoined);
    EXPECT_EQ(plan->ranges.size(), 65U);
}

TEST(NativeRowIndex, SharedMasksReadEachPhysicalRowOnceButPinBothScopes)
{
    auto pool = std::make_shared<Domain>();
    auto first = std::make_shared<Scope>(pool);
    auto second = std::make_shared<Scope>(pool);
    auto a = std::make_shared<Table>(pool, 64);
    auto b = std::make_shared<Table>(pool, 64);
    auto ga = std::make_shared<Grant>(first, "shared", 2 * interleaved.bytes, interleaved.bytes);
    auto gb = std::make_shared<Grant>(second, "shared", 2 * interleaved.bytes, interleaved.bytes);
    for (size_t page = 0; page < 2; ++page) {
        a->Set(page, ga, page * interleaved.bytes, UINT64_MAX);
        b->Set(page, gb, page * interleaved.bytes, UINT64_MAX);
    }
    std::vector<Row> rows;
    for (int64_t i = 127; i >= 0; --i) {
        rows.push_back({ 0, i, 2 * i });
        rows.push_back({ 1, i, 2 * i + 1 });
    }
    const auto sel = Select(rows, 64, rows.size());
    auto lookup = [&] {
        return Lookup(pool, *sel, { { { 0, a }, { 1, b } } }, interleaved, linear, { rows.size() * linear.bytes });
    };
    auto lease = lookup();
    ASSERT_TRUE(lease);
    const auto &plan = *lease->plan;
    EXPECT_EQ(plan.maskedJoined, (RowMaskEnabled() || SparseMaskEnabled()) && FastRowsEnabled()
                                      && DensePlanEnabled() && !C4PlanesEnabled());
    ASSERT_TRUE(ValidReadPlan(plan));
    ASSERT_EQ(plan.ranges.size(), 1U);
    EXPECT_EQ(plan.ranges[0].length, 2 * interleaved.bytes);
    EXPECT_EQ(plan.copied, 2 * plan.size);
    ASSERT_EQ(plan.spans.size(), 2 * rows.size());
    for (size_t i = 0; i < rows.size(); ++i) {
        EXPECT_EQ(plan.spans[2 * i], (Row{ rows[i][1] * 584, rows[i][2] * 584, 576 }));
        EXPECT_EQ(plan.spans[2 * i + 1], (Row{ rows[i][1] * 584 + 576, rows[i][2] * 584 + 576, 8 }));
    }
    EXPECT_FALSE(first->Close());
    EXPECT_FALSE(second->Close());
    lease.reset();
    b->Set(0, gb, 0, UINT64_MAX - 1);
    EXPECT_FALSE(lookup());
    EXPECT_TRUE(first->Close());
    EXPECT_TRUE(second->Close());
}

TEST(NativeRowIndex, SharedParentKeepsIndependentGrantsAndNewestOrdinal)
{
    auto pool = std::make_shared<Domain>();
    auto first = std::make_shared<Scope>(pool);
    auto second = std::make_shared<Scope>(pool);
    auto table = std::make_shared<Table>(pool, 64);
    const std::vector<std::string> names{ "a", "b", "a", "c", "b" };
    std::vector<Row> rows;
    for (int i = 0; i < 5; ++i) {
        auto grant = std::make_shared<Grant>(i < 2 ? first : second, names[i], interleaved.bytes, interleaved.bytes);
        table->Set(i, grant, 0, UINT64_MAX);
        rows.push_back({ 0, i * 64, i });
    }
    const auto sel = Select(rows, 64, rows.size());
    auto lookup = [&] {
        return Lookup(pool, *sel, { { { 0, table } } }, interleaved, linear, { rows.size() * linear.bytes });
    };
    auto read = lookup();
    ASSERT_TRUE(read);
    EXPECT_EQ(read->scopes, 2U);
    EXPECT_EQ(read->grants.size(), 5U);
    const auto &plan = *read->plan;
    EXPECT_EQ(plan.fastIndexed, FastRowsEnabled());
    EXPECT_EQ(plan.keys, (std::vector<std::string>{ "a", "b", "c" }));
    EXPECT_EQ(plan.sizes, (std::vector<uint64_t>{ 584, 584, 584 }));
    ASSERT_EQ(plan.spans.size(), 10U);
    EXPECT_EQ(plan.spans[0][0], plan.spans[4][0]);
    EXPECT_EQ(plan.spans[2][0], plan.spans[8][0]);
    EXPECT_TRUE(ValidReadPlan(plan));
    EXPECT_FALSE(first->Close());
    EXPECT_FALSE(second->Close());
    read.reset();
    auto bad = std::make_shared<Grant>(second, names[4], 2 * interleaved.bytes, interleaved.bytes);
    table->Set(4, bad, 0, UINT64_MAX);
    EXPECT_THROW(lookup(), std::invalid_argument);
    EXPECT_TRUE(bad->Retire());
    EXPECT_TRUE(first->Close());
    EXPECT_TRUE(second->Close());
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

namespace datasystem::native_rows {
TEST(SealWritersTest, ConcurrentBatchesPreserveEachInputOnce)
{
    SealWriters pool({ -1, -1, -1 }, 3);
    auto write = [&pool] {
        std::array<std::atomic<unsigned>, 253> visits{};
        pool.Run(visits.size(), [&](size_t i) { ++visits.at(i); });
        for (auto &count : visits) {
            EXPECT_EQ(count.load(), 1U);
        }
    };
    auto first = std::async(std::launch::async, write);
    write();
    first.get();
    auto stats = pool.Stats();
    EXPECT_EQ(stats.at("seal_native_active"), 0U);
    EXPECT_EQ(stats.at("seal_native_keys"), 506U);
    EXPECT_EQ(stats.at("seal_native_batches"), 2U);
}

TEST(SealWritersTest, FailureDrainsOutstandingBorrowersAndAllowsRetry)
{
    SealWriters pool({ -1, -1 }, 1);
    std::promise<void> entered;
    auto ready = entered.get_future();
    std::atomic<bool> finished{ false };
    auto write = [&](size_t key) {
        if (key == 0) {
            if (ready.wait_for(std::chrono::seconds(3)) != std::future_status::ready) {
                throw std::logic_error("no parallel writer");
            }
            throw std::runtime_error("injected");
        }
        entered.set_value();
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
        finished = true;
    };
    EXPECT_THROW(pool.Run(2, write), std::runtime_error);
    EXPECT_TRUE(finished);
    EXPECT_EQ(pool.Stats().at("seal_native_active"), 0U);
    EXPECT_EQ(pool.Stats().at("seal_native_peak"), 2U);
    EXPECT_NO_THROW(pool.Run(1, [](size_t) {}));
    EXPECT_THROW(SealWriters({}, 1), std::invalid_argument);
    EXPECT_THROW(SealWriters({ -1 }, 0), std::invalid_argument);
}
}  // namespace datasystem::native_rows
