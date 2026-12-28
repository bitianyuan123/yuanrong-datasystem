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

#ifndef DATASYSTEM_WORKER_OBJECT_CACHE_PACKED_GATHER_H
#define DATASYSTEM_WORKER_OBJECT_CACHE_PACKED_GATHER_H

#include <algorithm>
#include <cstdint>
#include <vector>

#include "datasystem/common/rdma/rdma_util.h"

namespace datasystem {
namespace object_cache {
namespace packed {
struct GatherLimits {
    uint32_t sge;
    uint32_t chain;
    uint32_t merge;
    uint64_t wrBytes;
    uint32_t postSge = 256;

    static constexpr uint32_t LEGACY = 0;
    static constexpr uint32_t FOLD_ADJACENT = 2;

    bool Valid() const
    {
        return sge > 0 && sge <= RemoteSegInfo::MAX_GATHER_SGE && chain > 0
               && chain <= RemoteSegInfo::MAX_PACKED_WR && merge <= FOLD_ADJACENT && wrBytes > 0
               && postSge > 0 && postSge <= RemoteSegInfo::MAX_PACKED_SGE;
    }
};

inline void AppendGatherSpan(std::vector<LocalSgeInfo> &spans, LocalSgeInfo span, bool allowFold)
{
    if (allowFold && !spans.empty()) {
        auto &last = spans.back();
        if (last.segAddr == span.segAddr && last.segSize == span.segSize && last.sgeAddr == span.sgeAddr
            && last.metaDataSize == span.metaDataSize && last.srcChipId == span.srcChipId
            && span.readOffset >= last.readOffset && span.readOffset - last.readOffset == last.writeSize
            && span.writeSize <= UINT64_MAX - last.writeSize) {
            last.writeSize += span.writeSize;
            return;
        }
    }
    spans.push_back(span);
}

template <typename Submit>
Status SubmitGatherBatches(const std::vector<LocalSgeInfo> &spans, const GatherLimits &limits, uint64_t totalBytes,
                           Submit submit)
{
    CHECK_FAIL_RETURN_STATUS(limits.Valid(), K_INVALID, "Invalid packed gather limits");
    const auto capacity = std::min(limits.postSge, limits.sge * limits.chain);
    if (spans.size() <= capacity && totalBytes <= limits.wrBytes) {
        return submit(spans);
    }
    std::vector<LocalSgeInfo> batch;
    batch.reserve(capacity);
    uint64_t wrBytes = 0;
    for (auto span : spans) {
        while (span.writeSize) {
            const auto n = std::min(limits.wrBytes - wrBytes, span.writeSize);
            batch.emplace_back(span);
            batch.back().writeSize = n;
            span.readOffset += n;
            span.writeSize -= n;
            wrBytes += n;
            if (batch.size() % limits.sge == 0) {
                wrBytes = 0;
            }
            // A short final WR is allowed only at a list boundary.
            if (batch.size() == capacity || wrBytes == limits.wrBytes) {
                RETURN_IF_NOT_OK(submit(batch));
                batch.clear();
                wrBytes = 0;
            }
        }
    }
    return batch.empty() ? Status::OK() : submit(batch);
}
}  // namespace packed
}  // namespace object_cache
}  // namespace datasystem
#endif
