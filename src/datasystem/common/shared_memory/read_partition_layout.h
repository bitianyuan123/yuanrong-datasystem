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

#ifndef DATASYSTEM_COMMON_SHARED_MEMORY_READ_PARTITION_LAYOUT_H
#define DATASYSTEM_COMMON_SHARED_MEMORY_READ_PARTITION_LAYOUT_H

#include <cstdint>
#include <cstring>
#include <unistd.h>

namespace datasystem {
struct ReadPartitionLayout {
    uint64_t page = 0;
    uint64_t metadata = 0;
    uint64_t bytes = 0;
    uint64_t extent = 0;
    uint64_t backing = 0;

    static uint64_t PageSize()
    {
        static const long pageSize = sysconf(_SC_PAGESIZE);
        return pageSize > 0 ? static_cast<uint64_t>(pageSize) : 0;
    }

    static ReadPartitionLayout Plan(uint64_t bytes, uint64_t meta, uint64_t alignment, uint64_t page = PageSize())
    {
        if (!page || !bytes || bytes > UINT64_MAX - (page - 1)) {
            return {};
        }
        const auto extent = (bytes + page - 1) / page * page;
        // The SHM allocator and the metadata both guarantee this minimum alignment.
        const auto slack = alignment && page % alignment == 0 && meta % alignment == 0 ? page - alignment : page - 1;
        if (meta > UINT64_MAX - slack || extent > UINT64_MAX - (meta + slack)) {
            return {};
        }
        return { page, meta, bytes, extent, extent + meta + slack };
    }

    bool Place(void *base, uint64_t capacity, uint64_t &skip) const
    {
        auto addr = reinterpret_cast<uintptr_t>(base);
        if (!base || !page || !bytes || bytes > extent || extent - bytes >= page || extent % page
            || metadata > backing || extent > backing - metadata || capacity < backing || capacity > UINTPTR_MAX - addr) {
            return false;
        }
        skip = (page - (addr + metadata) % page) % page;
        if (skip > capacity - metadata - extent) {
            return false;
        }
        std::memset(static_cast<uint8_t *>(base) + skip + metadata + bytes, 0, extent - bytes);
        return true;
    }
};
}  // namespace datasystem
#endif
