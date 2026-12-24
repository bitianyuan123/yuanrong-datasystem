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

#include "datasystem/worker/object_cache/interval_owner_hints.h"

#include <array>
#include <chrono>
#include <cstdint>
#include <future>
#include <limits>
#include <string>
#include <thread>
#include <vector>

#include <gtest/gtest.h>

namespace datasystem {
namespace test {
namespace {
using object_cache::IsIndexedMemoryObject;

constexpr uint64_t PAGE_BYTES = 37440;
constexpr uint32_t HINT_TTL_MS = 100;
constexpr size_t MAX_KEY_BYTES = 512;
constexpr size_t MAX_INFO_BYTES = 1024;
constexpr size_t DIGEST_CHARS = 64;

std::string IndexedKey(const std::string &bytes = std::to_string(PAGE_BYTES))
{
    return "hs1." + std::string(DIGEST_CHARS, 'a') + ".m.data2." + std::string(DIGEST_CHARS, '0') + "." + bytes + "."
           + std::string(DIGEST_CHARS, 'f');
}

struct OwnerInfo {
    std::string key = IndexedKey();
    std::string owner = "worker-a";
    std::string primary = owner;
    uint64_t bytes = PAGE_BYTES;
    uint64_t revision = 1;
    uint32_t ttl = 0;
    bool recovered = false;
    int payloads = 0;
    size_t encodedBytes = MAX_INFO_BYTES;

    const OwnerInfo &meta() const
    {
        return *this;
    }
    const std::string &object_key() const
    {
        return key;
    }
    const std::string &primary_address() const
    {
        return primary;
    }
    const std::string &address() const
    {
        return owner;
    }
    uint64_t data_size() const
    {
        return bytes;
    }
    uint64_t version() const
    {
        return revision;
    }
    uint32_t ttl_second() const
    {
        return ttl;
    }
    bool is_recovered() const
    {
        return recovered;
    }
    int payload_indexs_size() const
    {
        return payloads;
    }
    size_t ByteSizeLong() const
    {
        return encodedBytes;
    }
};

using Hints = object_cache::IntervalOwnerHints<OwnerInfo>;
constexpr Hints::Time START{};

std::vector<OwnerInfo> ConflictingOwners(size_t count, size_t modulo, size_t bucket)
{
    std::vector<OwnerInfo> rows;
    for (size_t n = 0; rows.size() < count && n < 10000; ++n) {
        OwnerInfo info;
        info.key = std::to_string(n) + "$" + info.key;
        if (std::hash<std::string>{}(info.key) % modulo == bucket) {
            rows.push_back(std::move(info));
        }
    }
    return rows;
}

TEST(IntervalOwnerHintsTest, RepeatedDecodeConsultsDirectoryOnceForFourConflictingOwners)
{
    constexpr size_t slots = 64;
    constexpr size_t steps = 128;
    const auto rows = ConflictingOwners(4, slots, 0);
    ASSERT_EQ(rows.size(), 4u);
    for (size_t ways : { 1u, 4u }) {
        Hints hints(slots, 10000, ways);
        size_t batches = 0;
        size_t misses = 0;
        for (size_t step = 0; step < steps; ++step) {
            const auto now = START + std::chrono::milliseconds(step);
            std::vector<const OwnerInfo *> missing;
            for (const auto &info : rows) {
                auto hit = hints.Find(info.key, step, 584, now);
                if (hit) {
                    ASSERT_EQ(hit->key, info.key);
                } else {
                    missing.push_back(&info);
                }
            }
            batches += !missing.empty();
            misses += missing.size();
            for (auto *info : missing) {
                hints.Remember(*info, now);
            }
        }
        EXPECT_EQ(batches, ways == 1 ? steps : 1);
        EXPECT_EQ(misses, ways == 1 ? 4 + (steps - 1) * 3 : 4);
    }
}

TEST(IntervalOwnerHintsTest, AssociativeExpiryAndLateRejectionCannotChangeOtherOwners)
{
    Hints hints(4, HINT_TTL_MS);
    EXPECT_EQ(hints.Ways(), 4u);
    auto rows = ConflictingOwners(5, 1, 0);
    ASSERT_EQ(rows.size(), 5u);
    for (size_t i = 0; i < 4; ++i) {
        hints.Remember(rows[i], START + std::chrono::milliseconds(i));
    }
    auto previous = hints.Find(rows[1].key, 0, 1, START + std::chrono::milliseconds(4));
    ASSERT_TRUE(previous);
    const auto expires = START + std::chrono::milliseconds(HINT_TTL_MS);
    hints.Remember(rows[4], expires);
    EXPECT_FALSE(hints.Find(rows[0].key, 0, 1, expires));
    ++rows[1].revision;
    hints.Remember(rows[1], expires);
    hints.Invalidate(rows[1].key, previous);
    auto updated = hints.Find(rows[1].key, 0, 1, expires + std::chrono::milliseconds(1));
    ASSERT_TRUE(updated);
    EXPECT_EQ(updated->version(), 2u);
    for (size_t i = 2; i < rows.size(); ++i) {
        EXPECT_TRUE(hints.Find(rows[i].key, 0, 1, expires));
    }
    hints.Invalidate(rows[2].key);
    EXPECT_FALSE(hints.Find(rows[2].key, 0, 1, expires));
    EXPECT_TRUE(hints.Find(rows[3].key, 0, 1, expires));
}

TEST(IntervalOwnerHintsTest, AssociativityNeverRoundsUpTheSlotBudget)
{
    Hints hints(5, HINT_TTL_MS, 100);
    EXPECT_EQ(hints.Ways(), 4u);
    EXPECT_EQ(Hints(5, HINT_TTL_MS, 0).Ways(), 1u);
    EXPECT_EQ(Hints(0, HINT_TTL_MS, 4).Ways(), 0u);
    const auto first = ConflictingOwners(4, 2, 0);
    const auto last = ConflictingOwners(2, 2, 1);
    ASSERT_EQ(first.size(), 4u);
    ASSERT_EQ(last.size(), 2u);
    for (auto *group : { &first, &last }) {
        for (const auto &row : *group) {
            hints.Remember(row, START);
        }
    }
    for (const auto &row : first) {
        EXPECT_TRUE(hints.Find(row.key, 0, 1, START));
    }
    EXPECT_FALSE(hints.Find(last.front().key, 0, 1, START));
    EXPECT_TRUE(hints.Find(last.back().key, 0, 1, START));
}

TEST(IntervalOwnerHintsTest, OnlyVerifiedData3CanAcknowledgeCommitAndBind)
{
    using object_cache::MatchesData3Digest;
    std::array<unsigned char, DIGEST_CHARS / 2> digest{};
    digest.fill(0xff);
    auto key = IndexedKey();
    EXPECT_FALSE(MatchesData3Digest(".m.data3.$" + key, PAGE_BYTES, digest.data(), digest.size()));
    key.replace(key.find("data2"), 5, "data3");
    EXPECT_TRUE(MatchesData3Digest("tenant$" + key, PAGE_BYTES, digest.data(), digest.size()));
    EXPECT_FALSE(MatchesData3Digest(key, PAGE_BYTES - 1, digest.data(), digest.size()));
    EXPECT_FALSE(MatchesData3Digest(key, PAGE_BYTES, digest.data(), digest.size() - 1));
    digest.back() = 0xa1;
    EXPECT_FALSE(MatchesData3Digest(key, PAGE_BYTES, digest.data(), digest.size()));
    key.replace(key.size() - 2, 2, "a1");
    EXPECT_TRUE(MatchesData3Digest(key, PAGE_BYTES, digest.data(), digest.size()));
    EXPECT_FALSE(MatchesData3Digest(key, PAGE_BYTES, nullptr, digest.size()));
}

TEST(IntervalOwnerHintsTest, DecodeNonceIsNeverAContentDigest)
{
    auto key = IndexedKey();
    key.replace(key.find("data2"), 5, "data4");
    EXPECT_TRUE(object_cache::IsIndexedData4("tenant$" + key, PAGE_BYTES));
    EXPECT_FALSE(object_cache::IsIndexedData4(key, PAGE_BYTES + 1));
    EXPECT_FALSE(object_cache::IsIndexedData4(key + "0", PAGE_BYTES));
    EXPECT_FALSE(object_cache::IsIndexedData3(key, PAGE_BYTES));
}

TEST(IntervalOwnerHintsTest, AcceptsOnlyIndexedMemoryKeysWithExactCanonicalSize)
{
    const auto key = IndexedKey();
    EXPECT_TRUE(IsIndexedMemoryObject(key, PAGE_BYTES));
    EXPECT_TRUE(IsIndexedMemoryObject("tenant$" + key, PAGE_BYTES));
    const auto maxKey = std::string(MAX_KEY_BYTES - key.size() - 1, 'x') + "$" + key;
    EXPECT_TRUE(IsIndexedMemoryObject(maxKey, PAGE_BYTES));
    EXPECT_FALSE(IsIndexedMemoryObject("x" + maxKey, PAGE_BYTES));
    EXPECT_FALSE(IsIndexedMemoryObject(key, PAGE_BYTES - 1));
    EXPECT_FALSE(IsIndexedMemoryObject(IndexedKey("0"), 0));
    for (const auto *size : { "", "037440", "+37440", "37440x", "18446744073709551616" }) {
        EXPECT_FALSE(IsIndexedMemoryObject(IndexedKey(size), PAGE_BYTES)) << size;
    }
    const auto max = std::numeric_limits<uint64_t>::max();
    EXPECT_TRUE(IsIndexedMemoryObject(IndexedKey(std::to_string(max)), max));
}

TEST(IntervalOwnerHintsTest, ExactRangesKeepTenantExpiryAndGenerationBoundaries)
{
    OwnerInfo info;
    info.key = "tenant$" + info.key;
    info.key.replace(info.key.find("data2"), sizeof("data2") - 1, "data3");
    Hints hints(1, HINT_TTL_MS);
    EXPECT_TRUE(IsIndexedMemoryObject(info.key, PAGE_BYTES));
    EXPECT_FALSE(IsIndexedMemoryObject(info.key, PAGE_BYTES - 1));
    hints.Remember(info, START);
    EXPECT_TRUE(hints.Find(info.key, PAGE_BYTES - 1, 1, START));
    EXPECT_FALSE(hints.Find(info.key, PAGE_BYTES - 1, 2, START));
    EXPECT_FALSE(hints.Find(info.key, 0, 1, START + std::chrono::milliseconds(HINT_TTL_MS)));
    info.revision = 0;
    hints.Remember(info, START);
    EXPECT_FALSE(hints.Find(info.key, 0, 1, START));
}

TEST(IntervalOwnerHintsTest, RejectsMalformedNamespaceObjectTypeAndDigests)
{
    const auto key = IndexedKey();
    EXPECT_FALSE(IsIndexedMemoryObject("other." + key, PAGE_BYTES));
    EXPECT_FALSE(IsIndexedMemoryObject(key + ".suffix", PAGE_BYTES));
    EXPECT_FALSE(IsIndexedMemoryObject(key.substr(0, key.size() - 1), PAGE_BYTES));
    for (const auto *marker : { "hs1", ".m.", "data2", "aaaa", "0000", "ffff" }) {
        auto changed = key;
        const auto pos = key.find(marker);
        ASSERT_NE(pos, std::string::npos);
        changed[pos] = 'G';
        EXPECT_FALSE(IsIndexedMemoryObject(changed, PAGE_BYTES)) << marker;
    }
}

TEST(IntervalOwnerHintsTest, DisabledCapacityOrLifetimeCannotServeHints)
{
    const OwnerInfo info;
    Hints disabled(0, HINT_TTL_MS);
    disabled.Remember(info, START);
    EXPECT_FALSE(disabled.Find(info.key, 0, 1, START));
    disabled.Invalidate(info.key);
    Hints immediate(1, 0);
    immediate.Remember(info, START);
    EXPECT_FALSE(immediate.Find(info.key, 0, 1, START));
}

TEST(IntervalOwnerHintsTest, HitsNeverExtendExpiryAndLifetimeIsCapped)
{
    const OwnerInfo info;
    Hints hints(1, HINT_TTL_MS);
    const auto expires = START + std::chrono::milliseconds(HINT_TTL_MS);
    const auto tick = Hints::Clock::duration(1);
    hints.Remember(info, START);
    EXPECT_TRUE(hints.Find(info.key, 0, 1, expires - tick));
    EXPECT_FALSE(hints.Find(info.key, 0, 1, expires));
    hints.Remember(info, expires);
    EXPECT_TRUE(hints.Find(info.key, 0, 1, expires));
    Hints capped(1, std::numeric_limits<uint32_t>::max());
    capped.Remember(info, START);
    const auto limit = START + std::chrono::minutes(1);
    EXPECT_TRUE(capped.Find(info.key, 0, 1, limit - tick));
    EXPECT_FALSE(capped.Find(info.key, 0, 1, limit));
}

TEST(IntervalOwnerHintsTest, OnlyNonemptyProperSubrangesCanHit)
{
    const OwnerInfo info;
    Hints hints(1, HINT_TTL_MS);
    hints.Remember(info, START);
    const auto max = std::numeric_limits<uint64_t>::max();
    EXPECT_FALSE(hints.Find(info.key, 0, 0, START));
    EXPECT_FALSE(hints.Find(info.key, 0, PAGE_BYTES, START));
    EXPECT_FALSE(hints.Find(info.key, PAGE_BYTES, 1, START));
    EXPECT_FALSE(hints.Find(info.key, PAGE_BYTES - 1, 2, START));
    EXPECT_FALSE(hints.Find(info.key, max, 1, START));
    EXPECT_FALSE(hints.Find(info.key, 1, max, START));
    EXPECT_TRUE(hints.Find(info.key, 0, PAGE_BYTES - 1, START));
    EXPECT_TRUE(hints.Find(info.key, 1, PAGE_BYTES - 1, START));
    EXPECT_TRUE(hints.Find(info.key, PAGE_BYTES - 1, 1, START));
}

TEST(IntervalOwnerHintsTest, CollisionAndLateInvalidationPreserveTenantIsolation)
{
    OwnerInfo first;
    first.key = "tenant-a$" + IndexedKey();
    OwnerInfo second;
    second.key = "tenant-b$" + IndexedKey();
    second.primary = second.owner = "worker-b";
    Hints hints(1, HINT_TTL_MS);
    hints.Remember(first, START);
    EXPECT_FALSE(hints.Find(second.key, 0, 1, START));
    auto altered = first.key;
    altered.back() = 'e';
    ASSERT_TRUE(IsIndexedMemoryObject(altered, PAGE_BYTES));
    EXPECT_FALSE(hints.Find(altered, 0, 1, START));
    auto held = hints.Find(first.key, 0, 1, START);
    ASSERT_TRUE(held);
    first.owner.clear();
    hints.Remember(second, START);
    EXPECT_FALSE(hints.Find(first.key, 0, 1, START));
    hints.Invalidate(first.key);
    auto current = hints.Find(second.key, 0, 1, START);
    ASSERT_TRUE(current);
    EXPECT_EQ(current->address(), second.owner);
    hints.Invalidate(second.key);
    EXPECT_FALSE(hints.Find(second.key, 0, 1, START));
    EXPECT_EQ(held->address(), "worker-a");
}

TEST(IntervalOwnerHintsTest, RefreshedOwnerReplacesSnapshotAndStartsNewLifetime)
{
    Hints hints(1, HINT_TTL_MS);
    OwnerInfo info;
    hints.Remember(info, START);
    auto previous = hints.Find(info.key, 0, 1, START);
    ASSERT_TRUE(previous);
    ++info.revision;
    info.primary = info.owner = "worker-b";
    const auto lifetime = std::chrono::milliseconds(HINT_TTL_MS);
    const auto refresh = START + lifetime / 2;
    hints.Remember(info, refresh);
    auto current = hints.Find(info.key, 0, 1, START + lifetime);
    ASSERT_TRUE(current);
    EXPECT_EQ(current->version(), info.revision);
    EXPECT_EQ(current->address(), info.owner);
    EXPECT_EQ(previous->version(), 1u);
    EXPECT_EQ(previous->address(), "worker-a");
    EXPECT_FALSE(hints.Find(info.key, 0, 1, refresh + lifetime));
}

TEST(IntervalOwnerHintsTest, RejectsIneligibleMetadataWithoutEvictingResident)
{
    Hints hints(1, HINT_TTL_MS);
    const OwnerInfo resident;
    hints.Remember(resident, START);
    auto reject = [&](auto mutate) {
        OwnerInfo other;
        other.key = "other$" + IndexedKey();
        mutate(other);
        hints.Remember(other, START);
        EXPECT_FALSE(hints.Find(other.key, 0, 1, START));
        EXPECT_TRUE(hints.Find(resident.key, 0, 1, START));
    };
    reject([](auto &info) { info.revision = 0; });
    reject([](auto &info) { info.ttl = 1; });
    reject([](auto &info) { info.recovered = true; });
    reject([](auto &info) { info.payloads = 1; });
    reject([](auto &info) { info.primary = info.owner = ""; });
    reject([](auto &info) { info.primary = "other-worker"; });
    reject([](auto &info) { ++info.encodedBytes; });
    reject([](auto &info) { ++info.bytes; });
    reject([](auto &info) { info.key = "unindexed"; });
}

TEST(IntervalOwnerHintsTest, ConcurrentReplacementAndInvalidationKeepSnapshotsConsistent)
{
    Hints hints(1, HINT_TTL_MS);
    std::promise<void> start;
    auto ready = start.get_future().share();
    auto exercise = [&hints, ready](const std::string &tenant) {
        constexpr uint64_t iterations = 512;
        OwnerInfo info;
        info.key = tenant + "$" + IndexedKey();
        ready.wait();
        for (uint64_t i = 1; i <= iterations; ++i) {
            info.revision = i;
            info.primary = info.owner = tenant + std::to_string(i);
            hints.Remember(info, START);
            auto held = hints.Find(info.key, 0, 1, START);
            hints.Invalidate(info.key);
            if (held) {
                EXPECT_EQ(held->object_key(), info.key);
                EXPECT_EQ(held->version(), i);
                EXPECT_EQ(held->address(), info.owner);
            }
        }
    };
    std::thread first(exercise, "tenant-a");
    std::thread second(exercise, "tenant-b");
    start.set_value();
    first.join();
    second.join();
    EXPECT_FALSE(hints.Find("tenant-a$" + IndexedKey(), 0, 1, START));
    EXPECT_FALSE(hints.Find("tenant-b$" + IndexedKey(), 0, 1, START));
}

TEST(IntervalOwnerHintsTest, StaleReplyCannotPurgeARefreshedHintForTheSameKey)
{
    Hints hints(8, HINT_TTL_MS);
    auto old = std::make_shared<const OwnerInfo>();
    hints.Remember(old, START);
    EXPECT_EQ(hints.Find(old->key, 0, 1, START), old);
    auto replacement = std::make_shared<const OwnerInfo>();
    hints.Remember(replacement, START);
    hints.Invalidate(old->key, old);
    EXPECT_EQ(hints.Find(old->key, 0, 1, START), replacement);
    hints.Invalidate(old->key, replacement);
    EXPECT_EQ(hints.Find(old->key, 0, 1, START), nullptr);
}
}  // namespace
}  // namespace test
}  // namespace datasystem
