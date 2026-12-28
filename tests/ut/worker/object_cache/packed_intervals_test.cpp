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
#include "datasystem/worker/object_cache/packed_multirail.h"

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
#include "datasystem/protos/meta_transport.pb.h"

namespace datasystem {
namespace test {
namespace {
namespace packed = object_cache::packed;
TEST(PackedIntervalsTest, AbsentLocalObjectsUseNoErrorAndNeverReserveASlot)
{
    SafeTable<std::string, uint64_t> table;
    EXPECT_FALSE(table.FindIfPresent("remote"));
    ASSERT_TRUE(table.Insert("local", uint64_t{ 42 }).IsOk());
    auto held = table.FindIfPresent("local");
    ASSERT_TRUE(held);
    std::shared_ptr<SafeObject<uint64_t>> byGet;
    ASSERT_TRUE(table.Get("local", byGet).IsOk());
    EXPECT_EQ(held, byGet);
    byGet.reset();
    EXPECT_EQ(table.Get("remote", byGet).GetCode(), K_NOT_FOUND);
}

TEST(PackedIntervalsTest, PackedClientUsesOneIdentityAcrossAllDevices)
{
    UrmaHandshakeReqPb client;
    client.set_client_id("client");
    client.set_client_entity_id("registered-entity");
    client.set_urma_instance_id("instance");
    client.set_eid("a");
    client.add_jfr_ids(1);
    auto copy = client;
    copy.set_eid("b");
    client.add_packed_rails()->CopyFrom(copy);
    ASSERT_TRUE(ValidPackedPeers(client, 2, true));
    EXPECT_FALSE(ValidPackedPeers(client, 2));
    EXPECT_FALSE(ValidPackedPeers(client, 1, true));
    auto *second = client.mutable_packed_rails(0);
    second->set_client_id("other-client");
    EXPECT_FALSE(ValidPackedPeers(client, 2, true));
    second->CopyFrom(copy);
    second->set_client_entity_id("other-entity");
    EXPECT_FALSE(ValidPackedPeers(client, 2, true));
    second->CopyFrom(copy);
    second->set_urma_instance_id("stale");
    EXPECT_FALSE(ValidPackedPeers(client, 2, true));
    second->CopyFrom(copy);
    second->set_eid("a");
    EXPECT_FALSE(ValidPackedPeers(client, 2, true));
    second->CopyFrom(copy);
    second->add_packed_rails()->CopyFrom(copy);
    EXPECT_FALSE(ValidPackedPeers(client, 2, true));
    second->CopyFrom(copy);
    second->clear_client_entity_id();
    client.clear_client_entity_id();
    EXPECT_FALSE(ValidPackedPeers(client, 2, true));
    client.clear_client_id();
    second->clear_client_id();
    EXPECT_FALSE(ValidPackedPeers(client, 2, true));
    client.mutable_address()->set_host("worker");
    client.mutable_address()->set_port(42);
    second->mutable_address()->CopyFrom(client.address());
    EXPECT_TRUE(ValidPackedPeers(client, 2));
    second->mutable_address()->set_port(43);
    EXPECT_FALSE(ValidPackedPeers(client, 2));
}

TEST(PackedIntervalsTest, ExplicitSendDepthMustFitBothQueues)
{
    uint32_t depth = 0;
    ASSERT_TRUE(ParseNativeJfsDepth("", 0, 0, depth));
    EXPECT_EQ(depth, 256u);
    ASSERT_TRUE(ParseNativeJfsDepth("1024", 2048, 1024, depth));
    EXPECT_EQ(depth, 1024u);
    ASSERT_TRUE(ParseNativeJfsDepth("65536", 65536, 65536, depth));
    EXPECT_EQ(depth, 65536u);
    EXPECT_FALSE(ParseNativeJfsDepth("65536", 32768, 65536, depth));
    EXPECT_FALSE(ParseNativeJfsDepth("65536", 65536, 32768, depth));
    for (const auto *value : { "0", "128", "300", "1024K", "-1", "131072", "4294967296" }) {
        EXPECT_FALSE(ParseNativeJfsDepth(value, UINT32_MAX, UINT32_MAX, depth));
    }
}

TEST(PackedIntervalsTest, DeviceSelectionRequiresNamedDistinctPhysicalPorts)
{
    std::vector<PackedDevice> devices;
    ASSERT_TRUE(ParsePackedDevices("", devices));
    EXPECT_TRUE(devices.empty());
    ASSERT_TRUE(ParsePackedDevices("udma2:0,udma5:17", devices));
    ASSERT_EQ(devices.size(), 2u);
    EXPECT_EQ(devices[1].name, "udma5");
    EXPECT_EQ(devices[1].eid, 17);
    for (auto invalid : { "udma2", "udma2:", ":1", "udma2:2147483648", "udma2:-1", "udma2:0,",
                          ",udma2:0", "udma2:1:0", "bonding_dev_0:1", "udma2:0,udma2:1", "udma2:0, udma5:0",
                          "a:0,b:0,c:0,d:0,e:0" }) {
        EXPECT_FALSE(ParsePackedDevices(invalid, devices)) << invalid;
        EXPECT_EQ(devices.size(), 2u);
    }
    using Bytes = std::vector<uint64_t>;
    EXPECT_TRUE(ValidPackedRailBytes(Bytes{}, 0, 99));
    EXPECT_TRUE(ValidPackedRailBytes(Bytes{ 0, 99 }, 2, 99));
    EXPECT_FALSE(ValidPackedRailBytes(Bytes{}, 2, 99));
    EXPECT_FALSE(ValidPackedRailBytes(Bytes{ 99, 0 }, 0, 99));
    EXPECT_FALSE(ValidPackedRailBytes(Bytes{ 1, UINT64_MAX }, 2, 0));
    EXPECT_FALSE(ValidPackedRailBytes(Bytes{ 1, 2 }, 2, 4));
}

TEST(PackedIntervalsTest, C4TwoPhysicalQueuesPreserveValueAndScale)
{
    std::vector<LocalSgeInfo> spans;
    for (uint64_t i = 0; i < 32; ++i) {
        spans.push_back({ 4096, 65536, 4096 + i * 1024, 32, 576, 0 });
        spans.push_back({ 4096, 65536, 4096 + i * 1024, 800, 8, 0 });
    }
    packed::RailPlans plans;
    ASSERT_TRUE(packed::PlanRails(spans, { 4, 8, 1, 65536 }, 18688, 2, 8192, 0, plans).IsOk());
    std::string order;
    auto post = [&](size_t rail, const packed::RailPost &group, std::vector<uint64_t> &events) {
        order += static_cast<char>('A' + rail);
        EXPECT_EQ(group.offset, rail * 9344u);
        EXPECT_EQ(group.spans.size(), 32u);
        for (size_t i = 0; i < group.spans.size(); ++i) {
            const auto &expected = spans[rail * 32 + i];
            EXPECT_EQ(group.spans[i].sgeAddr, expected.sgeAddr);
            EXPECT_EQ(group.spans[i].readOffset, expected.readOffset);
            EXPECT_EQ(group.spans[i].writeSize, expected.writeSize);
        }
        events = { 1, 2, 3, 4, 5, 6, 7, 8 };
        return Status::OK();
    };
    auto wait = [&](size_t rail, std::vector<uint64_t> &events) {
        EXPECT_EQ(events.size(), 8u);
        order += static_cast<char>('a' + rail);
        return Status::OK();
    };
    ASSERT_TRUE(packed::SubmitRailWaves(plans, post, wait).IsOk());
    EXPECT_EQ(order, "ABab");
    EXPECT_EQ(plans[0].bytes, 9344u);
    EXPECT_EQ(plans[1].bytes, 9344u);
    ASSERT_TRUE(packed::PlanRails(spans, { 4, 8, 1, 65536 }, 18688, 2, 20000, 1, plans).IsOk());
    EXPECT_EQ(plans[0].bytes, 0u);
    EXPECT_EQ(plans[1].bytes, 18688u);
    EXPECT_EQ(plans[1].posts.size(), 2u);
}

TEST(PackedIntervalsTest, RailCutsAndWrLimitsDoNotCopyHolesOrOverwriteNeighbours)
{
    for (size_t ports = 1; ports <= 4; ++ports) {
        for (size_t size = 1; size < 100; ++size) {
            std::vector<LocalSgeInfo> spans;
            std::vector<uint64_t> source;
            for (uint64_t i = 0; i < size; ++i) {
                uint64_t n = 1 + (size * 29 + i * 7) % 113;
                spans.push_back({ 32, 32768, 32, 256 * i, n, 0 });
                for (uint64_t j = 0; j < n; ++j) {
                    source.push_back(256 * i + j);
                }
            }
            packed::RailPlans plans;
            ASSERT_TRUE(packed::PlanRails(spans, { 3, 2, 1, 64 }, source.size(), ports, 1, ports - 1, plans).IsOk());
            std::vector<uint64_t> dest(source.size(), UINT64_MAX);
            for (const auto &rail : plans) {
                size_t bytes = 0;
                for (const auto &post : rail.posts) {
                    ASSERT_LE(post.spans.size(), 6u);
                    auto offset = post.offset;
                    size_t wr = 0;
                    for (size_t k = 0; k < post.spans.size(); ++k) {
                        const auto &span = post.spans[k];
                        wr = (k % 3 ? wr : 0) + span.writeSize;
                        ASSERT_LE(wr, 64u);
                        bytes += span.writeSize;
                        for (uint64_t j = 0; j < span.writeSize; ++j) {
                            ASSERT_LT(offset, dest.size());
                            ASSERT_EQ(dest[offset], UINT64_MAX);
                            dest[offset++] = span.readOffset + j;
                        }
                    }
                }
                EXPECT_EQ(bytes, rail.bytes);
            }
            EXPECT_EQ(dest, source);
        }
    }
}

TEST(PackedIntervalsTest, DrainEverySubmittedRailAndStopAtFirstFailedWave)
{
    const std::vector<LocalSgeInfo> spans{ { 4096, 256, 4096, 0, 81, 0 } };
    packed::RailPlans plans;
    const packed::GatherLimits limits{ 1, 1, 1, 12 };
    EXPECT_TRUE(packed::PlanRails(spans, limits, 81, 0, 1, 0, plans).IsError());
    EXPECT_TRUE(packed::PlanRails(spans, limits, 80, 3, 1, 0, plans).IsError());
    EXPECT_TRUE(packed::PlanRails(spans, limits, 81, 3, 0, 0, plans).IsError());
    ASSERT_TRUE(packed::PlanRails(spans, limits, 81, 3, 1, 0, plans).IsOk());
    for (int failure = 0; failure < 4; ++failure) {
        std::string log;
        auto post = [&](size_t id, const packed::RailPost &, std::vector<uint64_t> &keys) {
            log += static_cast<char>('A' + id);
            EXPECT_TRUE(keys.empty());
            if (failure == 1 && id == 1) {
                return Status(K_URMA_ERROR, "rejected");
            }
            keys.push_back(7);
            return failure == 2 && id == 1 ? Status(K_URMA_ERROR, "accepted prefix") : Status::OK();
        };
        auto wait = [&](size_t id, std::vector<uint64_t> &keys) {
            log += static_cast<char>('a' + id);
            EXPECT_EQ(keys, std::vector<uint64_t>{ 7 });
            return failure == 3 && id == 0 ? Status(K_URMA_WAIT_TIMEOUT, "unknown") : Status::OK();
        };
        EXPECT_EQ(packed::SubmitRailWaves(plans, post, wait).IsError(), failure != 0);
        std::vector<std::string> expected{ "ABCabcABCabcABCabc", "ABa", "ABab", "ABCabc" };
        EXPECT_EQ(log, expected[failure]);
    }
}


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

TEST(PackedIntervalsTest, SingleRangePerKeyPreservesPayloadOrderAndUsesOneGatherList)
{
    for (int keys : { 1, 28 }) {
        PackedRequest req;
        std::string backing = "metaabcdefghijklmnop";
        packed::Source source;
        source.meta = 4;
        source.unit = std::make_shared<ShmUnit>();
        source.unit->size = backing.size();
        Raii detach([&source] { source.unit->pointer = nullptr; });
        source.unit->pointer = backing.data();
        for (int i = 0; i < keys; ++i) {
            req.AddKey(16, 1);
            auto &key = req.keys.back();
            key.replace(key.find(".m.data2."), sizeof(".m.data2.") - 1, ".m.data3.");
            key.insert(0, "tenant$");
            req.AddSpan(i % 15, 2);
        }
        ASSERT_TRUE(req.Validate().IsOk());
        ASSERT_EQ(req.groups.size(), static_cast<size_t>(keys));
        std::vector<LocalSgeInfo> spans;
        for (int i = 0; i < keys; ++i) {
            const auto &group = req.groups[i];
            ASSERT_EQ(group.first, i);
            ASSERT_EQ(group.count, 1);
            ASSERT_EQ(group.bytes, 2u);
            RpcMessage payload;
            ASSERT_TRUE(packed::Copy(source, group, req.offsets, req.sizes, payload).IsOk());
            EXPECT_EQ(std::string(static_cast<const char *>(payload.Data()), payload.Size()),
                      backing.substr(source.meta + i % 15, 2));
            packed::AppendGatherSpan(spans, { 1024, 4096, 1088, req.offsets[i], group.bytes, 4 }, false);
        }
        size_t lists = 0;
        auto submit = [&](const auto &batch) {
            ++lists;
            EXPECT_EQ(batch.size(), static_cast<size_t>(keys));
            return Status::OK();
        };
        EXPECT_TRUE(packed::SubmitGatherBatches(spans, { 4, 8, 2, 4096 }, 2 * keys, submit).IsOk());
        EXPECT_EQ(lists, 1u);
        req.counts.Set(0, 0);
        EXPECT_EQ(req.Validate().GetCode(), K_INVALID);
    }
}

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
    EXPECT_TRUE(target.ValidGatherCount(64));
    EXPECT_FALSE(target.ValidGatherCount(65));
    target.packedSgeLimit = 14;
    EXPECT_FALSE(target.ValidGatherCount(1));
}

TEST(PackedIntervalsTest, PackedCreditsRetireOnlyOnFinalNotificationOrUnpostedCleanup)
{
    auto queue = std::make_shared<EventWaiter>();
    auto token = std::make_shared<Event>(7);
    for (bool partial : { false, true }) {
        auto notifier = std::make_shared<EventWaiter>(queue, token, 2);
        auto guard = std::make_shared<int>(1);
        std::weak_ptr<int> held = guard;
        notifier->HoldUntilReady(std::move(guard));
        auto event = std::make_shared<Event>(2, notifier);
        notifier->Notify(nullptr);
        EXPECT_FALSE(held.expired());
        if (partial) {
            notifier.reset();
            EXPECT_FALSE(held.expired());
            event.reset();
        } else {
            event->NotifyAll();
            std::shared_ptr<Event> done;
            EXPECT_TRUE(queue->WaitAny(std::chrono::milliseconds(10), done).IsOk());
            EXPECT_EQ(done, token);
        }
        EXPECT_TRUE(held.expired());
    }
}

TEST(PackedIntervalsTest, PackedPipelineRefillsTheFirstCompletedSlotAcrossRails)
{
    std::vector<LocalSgeInfo> spans(16, { 1024, 4096, 1088, 0, 1, 16 });
    packed::RailPlans plans;
    ASSERT_TRUE(packed::PlanRails(spans, { 1, 2, 1, 65536 }, 16, 2, 1, 0, plans).IsOk());
    packed::GatherActivity stats;
    std::vector<size_t> retired;
    std::shared_ptr<EventWaiter> slow;
    auto post = [&](size_t i, const packed::RailPost &batch, std::vector<uint64_t> &keys,
                    std::shared_ptr<EventWaiter> completion) {
        EXPECT_TRUE(keys.empty());
        const auto start = batch.offset % 8;
        keys.assign({ start, start + 1 });
        stats.Posted(i, keys.size());
        if (i == 0 && start == 0) {
            slow = completion;
            slow->Notify(nullptr);
        } else {
            completion->Notify(nullptr);
            completion->Notify(nullptr);
        }
        if (i == 1 && start == 4) {
            EXPECT_EQ(retired.front(), 8u);
            slow->Notify(nullptr);
        }
        return Status::OK();
    };
    auto drain = [&](size_t i, std::vector<uint64_t> &keys) {
        stats.Retired(i, keys.size());
        retired.push_back(i * 8 + keys.front());
        return Status::OK();
    };
    uint64_t blocked = 0;
    auto rc = packed::SubmitRailPipeline(plans, { 1, 2 }, 1, post, drain, [] { return 100; }, blocked);
    ASSERT_TRUE(rc.IsOk());
    EXPECT_EQ(stats.chains, 0u);
    EXPECT_EQ(stats.wrs, 0u);
    EXPECT_EQ(stats.peakDepth, 2u);
    EXPECT_EQ(stats.peakChains, 3u);
    EXPECT_EQ(stats.peakWrs, 6u);
    EXPECT_EQ(retired, (std::vector<size_t>{ 8, 10, 12, 0, 14, 2, 4, 6 }));
}

TEST(PackedIntervalsTest, PackedPipelineDrainsOnPostFailureTimeoutOrMissingCompletion)
{
    std::vector<LocalSgeInfo> spans(12, { 1024, 4096, 1088, 0, 1, 16 });
    packed::RailPlans plans;
    ASSERT_TRUE(packed::PlanRails(spans, { 1, 2, 1, 65536 }, 12, 2, 1, 0, plans).IsOk());
    for (int fault = 0; fault < 5; ++fault) {
        std::vector<uint64_t> posted;
        std::vector<uint64_t> drained;
        std::shared_ptr<EventWaiter> late;
        auto post = [&](size_t, const packed::RailPost &batch, std::vector<uint64_t> &keys,
                        std::shared_ptr<EventWaiter> completion) {
            posted.push_back(batch.offset);
            keys.push_back(batch.offset);
            if (fault == 0 && batch.offset == 2) {
                return Status(K_URMA_ERROR, "accepted prefix");
            }
            keys.push_back(batch.offset + 1);
            late = completion;
            if (fault != 1) {
                completion->Notify(nullptr);
                completion->Notify(nullptr);
            }
            return Status::OK();
        };
        auto drain = [&](size_t, std::vector<uint64_t> &keys) {
            drained.push_back(keys.front());
            return fault == 2 ? Status(K_URMA_ERROR, "failed WR") : Status::OK();
        };
        uint64_t ns = 0;
        const size_t cap = fault == 3 ? 0 : (fault == 4 ? 9 : 2);
        auto rc = packed::SubmitRailPipeline(plans, { 2, cap }, 1, post, drain, [] { return 1; }, ns);
        EXPECT_TRUE(rc.IsError());
        if (fault == 1 && late) {
            late->Notify(nullptr);
            late->Notify(nullptr);
        }
        EXPECT_EQ(posted.size(), fault > 2 ? 0u : (fault == 0 ? 3u : 4u));
        EXPECT_EQ(posted, drained);
    }
}

TEST(PackedIntervalsTest, ExtendedWriteChainsPreserveAllSpansAndBoundSingleWr)
{
    std::vector<LocalSgeInfo> spans(8192, { 1024, 4096, 1088, 0, 584, 16 });
    packed::RailPlans plans;
    for (uint32_t count : { 1u, 5u, 9u, 13u }) {
        packed::GatherLimits limits{ count, 64, 1, 65536, 832 };
        ASSERT_TRUE(packed::PlanRails(spans, limits, 8192 * 584, 1, 1, 0, plans).IsOk());
        size_t wrs = 0;
        size_t rows = 0;
        for (const auto &post : plans[0].posts) {
            EXPECT_EQ(post.offset, rows * 584);
            EXPECT_LE(post.spans.size(), 64 * count);
            rows += post.spans.size();
            wrs += (post.spans.size() + count - 1) / count;
        }
        EXPECT_EQ(rows, spans.size());
        EXPECT_EQ(wrs, (rows + count - 1) / count);
        limits.postSge = 833;
        EXPECT_FALSE(limits.Valid());
        limits.postSge = 832;
        limits.chain = 65;
        EXPECT_FALSE(limits.Valid());
    }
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
                                             { 1, 65, 0, 8 }, { 1, 1, 3, 8 }, { 1, 1, 0, 0 } };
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
