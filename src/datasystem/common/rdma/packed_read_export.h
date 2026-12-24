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

#ifndef DATASYSTEM_COMMON_RDMA_PACKED_READ_EXPORT_H
#define DATASYSTEM_COMMON_RDMA_PACKED_READ_EXPORT_H

#include <array>
#include <cstdint>
#include <cstring>
#include <memory>
#include <string>
#include <sys/mman.h>
#include <unistd.h>

namespace datasystem {
struct ReadExportWire {
    uint32_t jettyId = 0;
    uint32_t jettyToken = 0;
    std::string segment;

    static void Put(std::string &bytes, uint64_t value, int width)
    {
        while (width--) {
            bytes.push_back(static_cast<char>(value >> (8 * width)));
        }
    }

    void Encode(const uint8_t *eid, uint32_t uasid, uint32_t id, uint64_t va, uint64_t length,
                uint32_t attr, uint32_t token)
    {
        segment.assign(reinterpret_cast<const char *>(eid), 16);
        Put(segment, uasid, 4);
        Put(segment, id, 4);
        Put(segment, va, 8);
        Put(segment, length, 8);
        Put(segment, attr, 4);
        Put(segment, token, 4);
    }
};

class ReadExportEndpoint {
public:
    virtual ~ReadExportEndpoint() = default;
    virtual bool Register(uint64_t address, uint64_t length, ReadExportWire &wire, void *&handle) = 0;
    virtual bool Unregister(void *handle) = 0;
};

class ReadExportSnapshot {
public:
    static constexpr uint32_t MAX_RAILS = 4;

    static uint64_t Cost(uint64_t bytes, uint32_t count)
    {
        const long page = sysconf(_SC_PAGESIZE);
        if (page <= 0 || !bytes || !count || count > MAX_RAILS || bytes > UINT64_MAX - (page - 1)) {
            return 0;
        }
        const uint64_t length = (bytes + page - 1) / page * page;
        return length <= UINT64_MAX / count && length <= SIZE_MAX ? length * count : 0;
    }

    ReadExportSnapshot() = default;
    ReadExportSnapshot(const ReadExportSnapshot &) = delete;
    ReadExportSnapshot &operator=(const ReadExportSnapshot &) = delete;

    ~ReadExportSnapshot()
    {
        // Service teardown or a failed revoke is not a client drain acknowledgement.
        if (region_ && region_->active) {
            (void)region_.release();
        }
    }

    bool Copy(const void *source, uint64_t bytes, uint32_t rails)
    {
        const auto charge = Cost(bytes, rails);
        if (region_ || !source || !charge) {
            return false;
        }
        region_ = std::make_unique<Region>();
        region_->length = charge / rails;
        region_->count = rails;
        region_->base = mmap(nullptr, region_->length, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
        if (region_->base == MAP_FAILED) {
            region_.reset();
            return false;
        }
        std::memcpy(region_->base, source, bytes);
        return true;
    }

    bool Register(const std::shared_ptr<ReadExportEndpoint> &endpoint)
    {
        if (!region_ || retiring_ || !endpoint || region_->active >= region_->count) {
            return false;
        }
        auto &slot = region_->slots[region_->active++];
        slot.endpoint = endpoint;
        if (!endpoint->Register(reinterpret_cast<uint64_t>(region_->base), region_->length, slot.wire, slot.handle)
            || !slot.handle) {
            retiring_ = true;
            return false;
        }
        return true;
    }

    const ReadExportWire *Wire(uint32_t index) const
    {
        return !retiring_ && region_ && region_->active == region_->count && index < region_->count
                   ? &region_->slots[index].wire : nullptr;
    }

    bool Revoke()
    {
        retiring_ = true;
        while (region_ && region_->active) {
            auto &slot = region_->slots[region_->active - 1];
            if (slot.handle && !slot.endpoint->Unregister(slot.handle)) {
                return false;
            }
            --region_->active;
        }
        region_.reset();
        return true;
    }

private:
    struct Slot {
        std::shared_ptr<ReadExportEndpoint> endpoint;
        ReadExportWire wire;
        void *handle = nullptr;
    };
    struct Region {
        ~Region()
        {
            if (base != MAP_FAILED) {
                munmap(base, length);
            }
        }
        void *base = MAP_FAILED;
        uint64_t length = 0;
        uint32_t count = 0;
        uint32_t active = 0;
        std::array<Slot, MAX_RAILS> slots;
    };
    std::unique_ptr<Region> region_;
    bool retiring_ = false;
};
}  // namespace datasystem
#endif
