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

#include "kernels/addressing.cuh"

namespace {
using datasystem::hisparse_onload::DeviceBoundAddress;
using datasystem::hisparse_onload::DeviceLinearAddress;
using datasystem::hisparse_onload::DevicePage;
using datasystem::hisparse_onload::DeviceUsableRows;
using datasystem::hisparse_onload::RowLayout;
using datasystem::hisparse_onload::Status;
}  // namespace

// The kernels cannot be compiled here, but their address arithmetic is host-callable: it must accept and
// reject exactly what the host reference accepts and rejects.
TEST(DeviceAddressing, LinearSegmentsAgreeWithTheHostLayout)
{
    alignas(16) uint8_t buffer[16384] = {};
    const int64_t limit = static_cast<int64_t>(sizeof(buffer));
    for (const RowLayout &layout : {RowLayout::Linear(64, 656), RowLayout::DeepSeekV4C4()}) {
        for (const int64_t page : {0, 1, 7, 24, 25}) {
            for (const int64_t row : {0, 1, 63, 64}) {
                for (int32_t segment = 0; segment <= layout.segmentCount; ++segment) {
                    int64_t expected = -1;
                    const Status host = layout.LinearAddress(0, page, row, segment, limit, &expected);
                    const uint8_t *device = nullptr;
                    const bool accepted = DeviceLinearAddress(layout, page, row, segment, limit, buffer, &device);
                    EXPECT_EQ(accepted, host.IsOk());
                    if (accepted) {
                        EXPECT_EQ(device - buffer, expected);
                    }
                }
            }
        }
    }
}

TEST(DeviceAddressing, BoundSegmentsAgreeWithTheHostLayout)
{
    alignas(16) uint8_t buffer[16384] = {};
    uint8_t *const pageBase = buffer + 256;
    const RowLayout layout = RowLayout::DeepSeekV4C4();
    const DevicePage page{pageBase, layout.pageBytes, 0};
    for (const int64_t row : {0, 31, 63, 64}) {
        for (int32_t segment = 0; segment <= layout.segmentCount; ++segment) {
            int64_t expected = -1;
            const Status host = layout.BoundAddress(reinterpret_cast<int64_t>(pageBase), layout.pageBytes, row, segment,
                                                    &expected);
            const uint8_t *device = nullptr;
            const bool accepted = DeviceBoundAddress(page, layout, row, segment, &device);
            EXPECT_EQ(accepted, host.IsOk());
            if (accepted) {
                EXPECT_EQ(device, reinterpret_cast<const uint8_t *>(expected));
            }
        }
    }
    const DevicePage shortPage{pageBase, 4096, 0};
    const uint8_t *device = nullptr;
    EXPECT_FALSE(DeviceBoundAddress(shortPage, layout, 0, 1, &device));
    int64_t expected = -1;
    EXPECT_FALSE(layout.BoundAddress(reinterpret_cast<int64_t>(pageBase), 4096, 0, 1, &expected).IsOk());
}

TEST(DeviceAddressing, UsableRowsIsCappedByTheLayoutAndByThePageWatermark)
{
    const RowLayout layout = RowLayout::Linear(64, 656);
    EXPECT_EQ(DeviceUsableRows(DevicePage{nullptr, 0, 0}, layout), 64);
    EXPECT_EQ(DeviceUsableRows(DevicePage{nullptr, 0, 10}, layout), 10);
    EXPECT_EQ(DeviceUsableRows(DevicePage{nullptr, 0, 100}, layout), 64);
}
