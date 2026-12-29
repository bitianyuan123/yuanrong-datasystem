/**
 * Copyright (c) Huawei Technologies Co., Ltd. 2025. All rights reserved.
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

#ifdef USE_URMA
#include "datasystem/common/rdma/urma_manager.h"
#include "datasystem/common/util/thread_local.h"
#include <gtest/gtest.h>

namespace datasystem {
TEST(UrmaPackedResourceTest, SecondaryCannotUseBonding)
{
    UrmaResource resource;
    resource.SetPackedSecondary();
    resource.Clear();

    urma_device_t device{};
    EXPECT_EQ(resource.Init(&device, 0, true).GetCode(), K_INVALID);
    EXPECT_FALSE(resource.IsBonding());
    EXPECT_EQ(resource.GetDevice(), nullptr);
}

class UrmaGatherCompletionTest : public ::testing::Test {
protected:
    void SetUp() override
    {
        if (manager.serverEventThread_ != nullptr) {
            GTEST_SKIP() << "Run the CPU completion test without a live URMA worker";
        }
        reqTimeoutDuration.Init(0);
    }

    void TearDown() override
    {
        reqTimeoutDuration = savedTimeout;
        for (auto key : keys) {
            manager.DeleteEvent(key);
        }
    }

    uint64_t AddEvent()
    {
        auto key = manager.GenerateReqId();
        TbbEventMap::accessor record;
        manager.tbbEventMap_.insert(record, key);
        record->second = std::make_shared<UrmaEvent>(key, std::weak_ptr<UrmaJetty>{}, "peer", "instance", 256,
                                                     UrmaEvent::OperationType::WRITE);
        keys.emplace_back(key);
        return key;
    }

    void Complete(uint64_t key, bool failed = false)
    {
        if (failed) {
            manager.pollControl_.failed[key] = URMA_CR_REM_ACCESS_ABORT_ERR;
        }
        manager.pollControl_.finished.insert(key);
        ASSERT_TRUE(manager.CheckAndNotify().IsOk());
    }

    UrmaManager &manager = UrmaManager::Instance();
    TimeoutDuration savedTimeout = reqTimeoutDuration;
    std::vector<uint64_t> keys;
};

TEST_F(UrmaGatherCompletionTest, LateCompletionReleasesSource)
{
    auto first = AddEvent();
    auto pending = AddEvent();
    auto last = AddEvent();
    Complete(last, true);
    Complete(first);

    auto source = std::make_shared<int>(1);
    std::weak_ptr<void> observed = source;
    auto events = keys;
    EXPECT_EQ(manager.WaitGather(events, source).GetCode(), K_URMA_WAIT_TIMEOUT);
    EXPECT_EQ(events, std::vector<uint64_t>{ pending });
    source.reset();
    EXPECT_FALSE(observed.expired());
    Complete(pending);
    EXPECT_TRUE(observed.expired());
}

TEST_F(UrmaGatherCompletionTest, TerminalErrorReturnsAfterAllCompletions)
{
    auto first = AddEvent();
    auto last = AddEvent();
    Complete(last);
    Complete(first, true);
    auto events = keys;
    EXPECT_EQ(manager.WaitGather(events, std::make_shared<int>(1)).GetCode(), K_URMA_ERROR);
    EXPECT_TRUE(events.empty());
}
}  // namespace datasystem
#endif
