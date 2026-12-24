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
#include "datasystem/common/object_cache/native_read.h"

namespace datasystem {
namespace object_cache {
namespace native_read {
namespace {
struct Part {
    std::string key;
    uint64_t offset;
    uint64_t length;
};

class NativeReadSessionTest : public testing::Test {
protected:
    void SetUp() override
    {
        auto &grant = session.bindings["x"];
        grant.set_version(17);
        grant.set_size(37440);
        grant.set_instance_id("B");
        auto *remote = grant.mutable_urma_info();
        remote->set_seg_va(0x10000);
        remote->set_seg_data_offset(256);
        remote->mutable_request_address()->set_host("host");
        remote->mutable_request_address()->set_port(1);
    }

    Status Run(uint64_t capacity = 584)
    {
        auto post = [&](const std::vector<NativeReadSpan> &spans, NativeReadStats &stats) {
            ++calls;
            EXPECT_EQ(spans.size(), 2);
            EXPECT_EQ(spans[0].remote.seg_data_offset(), 256);
            EXPECT_EQ(spans[0].offset, 1152);
            EXPECT_EQ(spans[1].offset, 36880);
            EXPECT_EQ(spans[1].instanceId, "B");
            EXPECT_EQ(&spans[0].remote, &session.bindings.at("x").urma_info());
            EXPECT_EQ(&spans[1].instanceId, &session.bindings.at("x").instance_id());
            stats.completionGroups = 1;
            stats.dstSges = 2;
            stats.postNs = 10;
            stats.waitNs = 90;
            stats.bytes = 584;
            stats.wrs = 2;
            stats.completed = complete;
            stats.drained = drained;
            return fail ? Status(K_RUNTIME_ERROR, "failed submit") : Status::OK();
        };
        return Execute(session, rows, [](const Part &part) -> const std::string & { return part.key; },
                       [](const Part &part) { return part.offset; }, [](const Part &part) { return part.length; },
                       capacity, slot, output, post);
    }

    Session session;
    std::vector<Part> rows{ { "x", 1152, 576 }, { "x", 36880, 8 } };
    std::shared_ptr<int> slot = std::make_shared<int>(1);
    NativeReadReplyPb output;
    int calls = 0;
    bool fail = false;
    bool drained = true;
    unsigned complete = 2;
};

TEST_F(NativeReadSessionTest, BoundToOriginalRegistration)
{
    EXPECT_FALSE(session.MatchRegistration("", "tenant"));
    EXPECT_TRUE(session.MatchRegistration("id", "tenant"));
    EXPECT_TRUE(session.MatchRegistration("id", "tenant"));
    EXPECT_FALSE(session.MatchRegistration("id", "other"));
    EXPECT_FALSE(session.MatchRegistration("next", "tenant"));
    session.Reset();
    EXPECT_TRUE(session.MatchRegistration("next", "tenant"));
}

TEST_F(NativeReadSessionTest, ShortReadAfterShmLockHeader)
{
    GetRspPb::ObjectInfoPb view;
    view.set_shm_id("slot");
    view.set_offset(32);
    view.set_metadata_size(128);
    view.set_data_size(1);
    view.set_mmap_size(161);
    EXPECT_TRUE(ValidShmWindow(view, 1));
    view.set_mmap_size(160);
    EXPECT_FALSE(ValidShmWindow(view, 1));
    view.set_metadata_size(INT64_MAX);
    EXPECT_FALSE(ValidShmWindow(view, 1));
    view.set_metadata_size(-1);
    EXPECT_FALSE(ValidShmWindow(view, 1));
    view.set_metadata_size(0);
    EXPECT_TRUE(ValidShmWindow(view, 1));
    EXPECT_FALSE(ValidShmWindow(view, 2));
}

TEST_F(NativeReadSessionTest, BoundedBindingWindow)
{
    NativeReadReplyPb stats;
    stats.set_binds(5);
    session.Record(stats);
    EXPECT_FALSE(session.Rotate(3, 8));
    EXPECT_TRUE(session.Rotate(4, 8));
    session.Reset();
    EXPECT_FALSE(session.Rotate(4, 8));
    EXPECT_EQ(session.counters.at("peak_keys"), 5);
}

TEST_F(NativeReadSessionTest, ExactReadAndReuse)
{
    ASSERT_TRUE(CheckGrant(session.bindings.at("x")).IsOk());
    ASSERT_TRUE(Run().IsOk());
    ASSERT_TRUE(Run().IsOk());
    EXPECT_EQ(calls, 2);
    EXPECT_EQ(output.bytes(), 584);
    session.Record(output);
    EXPECT_EQ(session.counters.at("intervals"), 2u);
    EXPECT_EQ(session.counters.at("completion_groups"), 1u);
    EXPECT_EQ(session.counters.at("dst_sges"), 2u);
    EXPECT_EQ(session.counters.at("post_ns"), 10u);
    EXPECT_EQ(session.counters.at("wait_ns"), 90u);
    EXPECT_FALSE(session.quarantine);
    session.Reset();
    EXPECT_TRUE(Run().IsError());
    EXPECT_EQ(calls, 2);
}

TEST_F(NativeReadSessionTest, RejectBeforeSubmit)
{
    EXPECT_TRUE(Run(585).IsError());
    EXPECT_TRUE(Run(583).IsError());
    rows.back().offset = 37439;
    EXPECT_TRUE(Run().IsError());
    rows.back().offset = UINT64_MAX;
    EXPECT_TRUE(Run().IsError());
    session.bindings.at("x").clear_instance_id();
    EXPECT_TRUE(CheckGrant(session.bindings.at("x")).IsError());
    EXPECT_EQ(calls, 0);
}

TEST_F(NativeReadSessionTest, UnknownCompletionFencesReentry)
{
    drained = false;
    fail = true;
    complete = 1;
    ASSERT_TRUE(Run().IsError());
    EXPECT_EQ(output.bytes(), 0);
    EXPECT_EQ(session.quarantine.get(), slot.get());
    EXPECT_TRUE(Run().IsError());
    EXPECT_EQ(calls, 1);
    session.quarantine.reset();  // Simulate a device drain.
}

TEST_F(NativeReadSessionTest, DrainedErrorNeverPublishesShortResult)
{
    complete = 1;
    EXPECT_TRUE(Run().IsError());
    EXPECT_EQ(output.bytes(), 0);
    EXPECT_FALSE(session.quarantine);
    complete = 2;
    fail = true;
    EXPECT_TRUE(Run().IsError());
    EXPECT_EQ(output.bytes(), 0);
}

TEST_F(NativeReadSessionTest, NativeControlRoundTrip)
{
    GetReqPb req;
    req.mutable_native_read()->set_operation(Op::BIND);
    req.mutable_native_read()->set_session(std::string(16, 'x'));
    GetReqPb received;
    ASSERT_TRUE(received.ParseFromString(req.SerializeAsString()));
    EXPECT_EQ(received.native_read().operation(), Op::BIND);
    EXPECT_EQ(received.native_read().session(), std::string(16, 'x'));
    GetRspPb rsp;
    *rsp.mutable_native_read()->add_grants() = session.bindings.at("x");
    GetRspPb parsed;
    ASSERT_TRUE(parsed.ParseFromString(rsp.SerializeAsString()));
    ASSERT_EQ(parsed.native_read().grants_size(), 1);
    EXPECT_EQ(parsed.native_read().grants(0).version(), 17);
}
}  // namespace
}  // namespace native_read
}  // namespace object_cache
}  // namespace datasystem
