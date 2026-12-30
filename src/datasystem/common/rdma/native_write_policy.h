/**
 * Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 * http://www.apache.org/licenses/LICENSE-2.0
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#ifndef DATASYSTEM_COMMON_RDMA_NATIVE_WRITE_POLICY_H
#define DATASYSTEM_COMMON_RDMA_NATIVE_WRITE_POLICY_H

#include <algorithm>
#include "datasystem/common/rdma/native_poll.h"

namespace datasystem::urma_write {
inline bool RegisteredRange(uint64_t base, uint64_t length, uint64_t address, uint64_t bytes)
{
    return length <= UINT64_MAX - base && address >= base && bytes <= length && address - base <= length - bytes;
}

struct Policy {
    static constexpr uint32_t MIN_KIB = 256;
    static constexpr uint32_t MAX_KIB = 2 * 1024 * 1024;
    static constexpr uint32_t MAX_FRAGMENTS = 128;

    explicit Policy(const char *chunk = std::getenv("DS_URMA_WRITE_CHUNK_KIB"),
                    const char *check = std::getenv("DS_URMA_WRITE_CHECK_BOUNDS"),
                    const char *trace = std::getenv("DS_URMA_WRITE_AUDIT"))
    {
        valid = urma_read::Option(chunk, MAX_KIB, kib) && (!kib || kib >= MIN_KIB)
                && urma_read::Option(check, 1, bounds) && urma_read::Option(trace, 1, audit);
    }

    uint64_t Limit(uint64_t device, uint64_t size) const
    {
        if (!valid || !device) {
            return 0;
        }
        const uint64_t cap = static_cast<uint64_t>(kib) * 1024;
        if (!cap || cap >= device) {
            return device;
        }
        return size <= cap * MAX_FRAGMENTS ? cap : 0;
    }

    uint32_t kib = 0;
    uint32_t bounds = 0;
    uint32_t audit = 0;
    bool valid = false;
};
}  // namespace datasystem::urma_write
#endif
