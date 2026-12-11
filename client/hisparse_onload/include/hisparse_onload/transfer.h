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

/**
 * Description: Row plans, their validation and the byte-exact host reference of the two transfer operators.
 */
#ifndef DATASYSTEM_CLIENT_HISPARSE_ONLOAD_INCLUDE_HISPARSE_ONLOAD_TRANSFER_H
#define DATASYSTEM_CLIENT_HISPARSE_ONLOAD_INCLUDE_HISPARSE_ONLOAD_TRANSFER_H

#include <cstdint>

#include "hisparse_onload/layout.h"
#include "hisparse_onload/status.h"

namespace datasystem {
namespace hisparse_onload {
constexpr int32_t ACCESS_READ = 1;
constexpr int32_t ACCESS_WRITE = 2;

struct BoundPage {
    uint8_t *base = nullptr;
    int64_t length = 0;
    int64_t validRows = 0;
};

struct Binding {
    BoundPage *pages = nullptr;
    int64_t pageCount = 0;
    int64_t generation = 0;
    int32_t access = 0;
};

struct GatherEntry {
    int64_t srcPage;
    int64_t srcRow;
    int64_t dstRow;
};

struct GatherPlan {
    const GatherEntry *entries = nullptr;
    int64_t count = 0;
    int64_t epoch = 0;
};

struct WriteRange {
    int64_t srcRow;
    int64_t dstPage;
    int64_t dstRow;
    int64_t rows;
};

struct TransferReport {
    Status status;
    int64_t rows = 0;
    int64_t bytes = 0;
    int64_t failedIndex = -1;
};

/**
 * @brief Rejects a plan before any byte is touched: bounds, layout, access and destination conflicts.
 */
Status ValidateGatherPlan(const GatherPlan &plan, const Binding &binding, const RowLayout &src, const RowLayout &dst,
                          int64_t dstRows);

/**
 * @brief Copies every planned row segment by segment. Stops at the first invalid entry without zero filling.
 */
Status GatherRows(const Binding &binding, const RowLayout &src, const RowLayout &dst, const GatherPlan &plan,
                  int64_t dstRows, uint8_t *dstBase, int64_t dstBytes, TransferReport *report);

Status ValidateWriteRanges(const WriteRange *ranges, int64_t count, const RowLayout &src, int64_t srcRows,
                           const Binding &binding, const RowLayout &dst);

/**
 * @brief Writes consecutive source rows into bound host pages. Returns only after the bytes are readable.
 */
Status WriteBlocks(const uint8_t *srcBase, int64_t srcBytes, const RowLayout &src, int64_t srcRows,
                   const Binding &binding, const RowLayout &dst, const WriteRange *ranges, int64_t count,
                   TransferReport *report);
}  // namespace hisparse_onload
}  // namespace datasystem

#endif  // DATASYSTEM_CLIENT_HISPARSE_ONLOAD_INCLUDE_HISPARSE_ONLOAD_TRANSFER_H
