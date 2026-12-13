/**
 * Copyright (c) Huawei Technologies Co., Ltd. 2022. All rights reserved.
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
#include "datasystem/common/flags/common_flags.h"
#include "datasystem/worker/object_cache/worker_worker_oc_service_impl.h"

namespace datasystem {
namespace object_cache {
class WorkerGatherResponseTest : public ::testing::Test {
protected:
    void SetUp() override
    {
        for (int i = 0; i < 5; ++i) {
            rsp.add_responses()->set_data_source(DataTransferSource::DATA_ALREADY_TRANSFERRED);
        }
    }

    void TearDown() override
    {
        FLAGS_enable_transport_fallback = originalFallback;
    }

    Status Finish(bool enabled, const Status &fallback = Status::OK())
    {
        FLAGS_enable_transport_fallback = enabled;
        return WorkerWorkerOCServiceImpl::ApplyTransportFallback(rsp, 1, 3, Status(K_URMA_ERROR, "terminal CQE"),
                                                                fallback, prepared, payload);
    }

    void CheckRejected(StatusCode code)
    {
        EXPECT_TRUE(payload.empty());
        EXPECT_EQ(prepared.size(), 3u);
        for (int i = 0; i < rsp.responses_size(); ++i) {
            EXPECT_EQ(rsp.responses(i).error().error_code(), (i >= 1 && i <= 3) ? code : K_OK);
            EXPECT_EQ(rsp.responses(i).data_source(), DataTransferSource::DATA_ALREADY_TRANSFERRED);
        }
    }

    bool originalFallback = FLAGS_enable_transport_fallback;
    BatchGetObjectRemoteRspPb rsp;
    std::vector<RpcMessage> prepared = std::vector<RpcMessage>(3);
    std::vector<RpcMessage> payload;
};

TEST_F(WorkerGatherResponseTest, DisabledFallbackRejectsEveryCoveredObject)
{
    EXPECT_EQ(Finish(false).GetCode(), K_URMA_ERROR);
    CheckRejected(K_URMA_ERROR);
}

TEST_F(WorkerGatherResponseTest, LimitedFallbackDoesNotMixPayload)
{
    EXPECT_EQ(Finish(true, Status(K_OUT_OF_MEMORY, "limiter rejected")).GetCode(), K_OUT_OF_MEMORY);
    CheckRejected(K_OUT_OF_MEMORY);
}

TEST_F(WorkerGatherResponseTest, PermittedFallbackMovesOnlyCoveredPayload)
{
    EXPECT_TRUE(Finish(true).IsOk());
    EXPECT_TRUE(prepared.empty());
    EXPECT_EQ(payload.size(), 3u);
    for (int i = 0; i < rsp.responses_size(); ++i) {
        EXPECT_EQ(rsp.responses(i).error().error_code(), K_OK);
        EXPECT_EQ(rsp.responses(i).data_source(), (i >= 1 && i <= 3) ? DataTransferSource::DATA_IN_PAYLOAD
                                                                   : DataTransferSource::DATA_ALREADY_TRANSFERRED);
    }
}
}  // namespace object_cache
}  // namespace datasystem
