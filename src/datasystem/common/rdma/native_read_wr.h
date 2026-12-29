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

#ifndef DATASYSTEM_COMMON_RDMA_NATIVE_READ_WR_H
#define DATASYSTEM_COMMON_RDMA_NATIVE_READ_WR_H

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <utility>

namespace datasystem::urma_read {
// Owned by one synchronous issuer call. Readers see a frozen table after preflight.
template <class Accessor, size_t Capacity = 8>
class SegmentPins {
public:
    template <class Import>
    bool Bind(uint64_t base, Import resolve)
    {
        if (Find(base)) {
            return true;
        }
        if (size_ == Capacity) {
            Accessor temporary;
            return resolve(base, temporary);
        }
        if (!resolve(base, entries_[size_])) {
            return false;
        }
        keys_[size_++] = base;
        return true;
    }

    const Accessor *Find(uint64_t base) const
    {
        for (size_t i = 0; i < size_; ++i) {
            if (keys_[i] == base) {
                return &entries_[i];
            }
        }
        return nullptr;
    }

    size_t Size() const { return size_; }

private:
    std::array<uint64_t, Capacity> keys_;
    std::array<Accessor, Capacity> entries_;
    size_t size_ = 0;
};

// Checkout removes the only idle entry. Nested calls cannot overwrite the outer provider's input.
template <class Work>
class ReadScratch {
public:
    explicit ReadScratch(bool enabled)
    {
        if (enabled) {
            cached_ = std::move(Idle());
            if (!cached_) {
                cached_ = std::make_unique<Work>();
            }
        }
    }

    ~ReadScratch()
    {
        if (cached_ && reusable_) {
            Idle() = std::move(cached_);
        }
    }

    ReadScratch(const ReadScratch &) = delete;
    ReadScratch &operator=(const ReadScratch &) = delete;
    Work &Get() { return cached_ ? *cached_ : fallback_; }
    void BeforePost() { reusable_ = false; }
    void AfterPost(bool success) { reusable_ = success; }

private:
    static std::unique_ptr<Work> &Idle()
    {
        static thread_local std::unique_ptr<Work> slot;
        return slot;
    }
    Work fallback_;
    std::unique_ptr<Work> cached_;
    bool reusable_ = true;
};

template <typename Flags>
inline void SetReadOrder(Flags &flags, uint32_t bits, bool last, bool hasPrevious, uint32_t relax, uint32_t strong)
{
    flags.comp_order = bits & 1U;
    flags.place_order = (bits & 2U) ? (last ? strong : relax) : 0U;
    flags.fence = (bits & 4U) && last && hasPrevious;
}

template <class Wr, class Sge, size_t Capacity>
struct ReadDescriptors {
    std::array<Sge, Capacity> sources;
    std::array<Sge, Capacity * 2> destinations;
    std::array<Wr, Capacity> wrs;
    size_t numWr = 0;

    ReadDescriptors() = default;
    ReadDescriptors(const ReadDescriptors &) = delete;
    ReadDescriptors &operator=(const ReadDescriptors &) = delete;

    static bool FixedLayout(size_t dstLimit, bool planes) { return dstLimit == 1 || planes; }

    // The public post API consumes input descriptors synchronously. Never cache a lease or a registration.
    bool PrepareFixed(size_t count, bool planes, uint32_t orderBits, decltype(Wr::opcode) opcode)
    {
        bytes_ = 0;
        const size_t stride = planes ? 2 : 1;
        const bool same = prepared_ && fixedStride_ == stride && orderBits_ == orderBits
                          && wrs[0].opcode == opcode;
        if (same && numWr == count) {
            return true;
        }
        // Ordered tails carry placement/fence bits. Only plain chains can move the terminator alone.
        if (!same || orderBits) {
            prepared_ = 0;
        } else if (numWr && numWr < Capacity) {
            wrs[numWr - 1].next = &wrs[numWr];
        }
        numWr = count;
        fixedStride_ = static_cast<uint8_t>(stride);
        orderBits_ = orderBits;
        if (count <= prepared_) {
            if (count) {
                wrs[count - 1].next = nullptr;
            }
            return true;
        }
        const auto added = count - prepared_;
        std::fill_n(sources.begin() + prepared_, added, Sge{});
        std::fill_n(destinations.begin() + prepared_ * stride, added * stride, Sge{});
        std::fill_n(wrs.begin() + prepared_, added, Wr{});
        for (size_t i = prepared_; i < count; ++i) {
            auto &wr = wrs[i];
            wr.opcode = opcode;
            wr.flag.bs.complete_enable = 1;
            wr.rw.src.sge = &sources[i];
            wr.rw.src.num_sge = 1;
            wr.rw.dst.sge = &destinations[i * stride];
            wr.rw.dst.num_sge = static_cast<uint32_t>(stride);
            wr.next = i + 1 == count ? nullptr : &wrs[i + 1];
        }
        prepared_ = count;
        return false;
    }

    template <class Piece, class Segment>
    void Bind(size_t i, const Piece &piece, Segment *remote, Segment *local, bool planes)
    {
        sources[i].addr = piece.source;
        sources[i].len = piece.size;
        sources[i].tseg = remote;
        auto *dst = &destinations[planes ? i * 2 : i];
        dst->addr = piece.destination;
        dst->len = planes ? 576 : piece.size;
        dst->tseg = local;
        if (planes) {
            dst[1].addr = piece.destination + piece.scaleDelta;
            dst[1].len = 8;
            dst[1].tseg = local;
        }
        bytes_ += piece.size;
    }

    template <class Submission>
    void Account(Submission &out) const
    {
        if (fixedStride_ && out.count == numWr) {
            out.bytes = bytes_;
            out.dstSges = numWr * fixedStride_;
            return;
        }
        for (size_t i = 0; i < out.count; ++i) {
            out.bytes += wrs[i].rw.src.sge->len;
            out.dstSges += wrs[i].rw.dst.num_sge;
        }
    }

private:
    size_t prepared_ = 0;
    uint64_t bytes_ = 0;
    uint8_t fixedStride_ = 0;
    uint32_t orderBits_ = 0;
};
}  // namespace datasystem::urma_read
#endif
