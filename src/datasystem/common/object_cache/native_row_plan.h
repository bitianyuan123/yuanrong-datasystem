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

#ifndef DATASYSTEM_NATIVE_ROW_PLAN_H
#define DATASYSTEM_NATIVE_ROW_PLAN_H

#include <algorithm>
#include <array>
#include <cstdint>
#include <limits>
#include <cstdlib>
#include <memory>
#include <stdexcept>
#include <string>
#include <tuple>
#include <unordered_map>
#include <unordered_set>
#include <string_view>
#include <vector>

namespace datasystem::native_rows {
constexpr uint64_t MAX_BYTES = 64 * 1024 * 1024;
constexpr size_t MAX_SPANS = 10000;
using Row = std::array<int64_t, 3>;
using Segment = std::array<uint64_t, 3>;
using Slice = std::array<uint64_t, 2>;

struct Selection {
    struct Item {
        size_t page;
        uint64_t row;
        uint64_t target;
    };
    using Page = std::tuple<uint64_t, uint64_t, uint64_t, uint64_t>;
    std::vector<Page> pages;  // slot, page, mask (up to 64 rows), highest selected row
    std::vector<Item> items;
    uint64_t pageRows = 0;
};

struct PageHash {
    size_t operator()(const std::pair<uint64_t, uint64_t> &page) const
    {
        return std::hash<uint64_t>()(page.first * 0x9e3779b97f4a7c15ULL + page.second);
    }
};

inline std::shared_ptr<Selection> Select(const std::vector<Row> &rows, uint64_t pageRows, uint64_t capacity)
{
    if (!pageRows || pageRows > MAX_BYTES || rows.empty() || rows.size() > MAX_SPANS) {
        throw std::invalid_argument("Invalid native row plan shape");
    }
    auto result = std::make_shared<Selection>();
    result->pageRows = pageRows;
    result->items.reserve(rows.size());
    result->pages.reserve(rows.size());
    std::unordered_map<std::pair<uint64_t, uint64_t>, size_t, PageHash> pages;
    pages.reserve(rows.size());
    std::vector<size_t> dense(capacity <= 4 * rows.size() ? capacity : 0, SIZE_MAX);
    std::unordered_map<uint64_t, size_t> sparse;
    if (dense.empty()) {
        sparse.reserve(rows.size());
    }
    for (const auto &[slot, source, dest] : rows) {
        if (slot < 0 || source < 0 || dest < 0 || static_cast<uint64_t>(dest) >= capacity) {
            throw std::invalid_argument("Invalid native row address");
        }
        const auto block = source / pageRows;
        const auto row = source % pageRows;
        auto [page, fresh] = pages.emplace(std::make_pair(slot, block), pages.size());
        auto &position = dense.empty() ? sparse.try_emplace(dest, SIZE_MAX).first->second : dense[dest];
        if (position != SIZE_MAX) {
            const auto &prev = result->items[position];
            if (page->second != prev.page || row != prev.row) {
                throw std::invalid_argument("Conflicting native row destinations");
            }
            continue;
        }
        position = result->items.size();
        if (fresh) {
            result->pages.emplace_back(slot, block, 0, row);
        }
        auto &entry = result->pages[page->second];
        if (pageRows <= 64) {
            std::get<2>(entry) |= uint64_t{ 1 } << row;
        }
        std::get<3>(entry) = std::max(std::get<3>(entry), row);
        result->items.push_back({ page->second, row, static_cast<uint64_t>(dest) });
    }
    return result;
}

using LocalRows = std::vector<std::vector<std::pair<uint64_t, uint64_t>>>;

inline std::pair<std::shared_ptr<Selection>, LocalRows> Split(const Selection &all, const std::vector<size_t> &local)
{
    auto remote = std::make_shared<Selection>();
    remote->pageRows = all.pageRows;
    LocalRows pairs(local.size());
    std::vector<size_t> positions(all.pages.size(), SIZE_MAX);
    for (size_t i = 0; i < local.size(); ++i) {
        if (local[i] >= positions.size() || positions[local[i]] != SIZE_MAX) {
            throw std::invalid_argument("Invalid local page selection");
        }
        positions[local[i]] = i;
    }
    for (size_t i = 0; i < all.pages.size(); ++i) {
        if (positions[i] == SIZE_MAX) {
            positions[i] = local.size() + remote->pages.size();
            remote->pages.emplace_back(all.pages[i]);
        }
    }
    remote->items.reserve(all.items.size());
    for (const auto &item : all.items) {
        const auto index = positions[item.page];
        if (index < local.size()) {
            pairs[index].emplace_back(item.row, item.target);
        } else {
            remote->items.push_back({ index - local.size(), item.row, item.target });
        }
    }
    return { remote, std::move(pairs) };
}

struct Layout {
    uint64_t rows;
    uint64_t bytes;
    std::vector<Segment> segments;

    void Validate() const
    {
        for (const auto &[base, stride, length] : segments) {
            if (!rows || !bytes || bytes > MAX_BYTES || !length || length > bytes || base > bytes - length
                || stride < length || rows - 1 > (bytes - length - base) / stride) {
                throw std::invalid_argument("Invalid native row layout");
            }
        }
    }
};

struct Plan {
    struct Range {
        size_t key;
        uint64_t offset;
        uint64_t length;
    };
    std::vector<std::string> keys;
    std::vector<Range> ranges;
    std::vector<Row> spans;
    std::vector<uint64_t> sizes;
    uint64_t size = 0;
    uint64_t copied = 0;
    bool c4Planes = false;
};

inline bool CompactPlanEnabled()
{
    static const bool enabled = [] {
        const char *setting = std::getenv("DS_NATIVE_READ_COMPACT_PLAN");
        return !setting || std::string_view(setting) != "0";
    }();
    return enabled;
}

// Check internal plans before admission, including callers other than the Python binding.
inline bool ValidReadPlan(const Plan &plan)
{
    if (plan.keys.empty() || plan.sizes.size() != plan.keys.size() || plan.ranges.size() > MAX_SPANS
        || plan.ranges.size() < plan.keys.size() || !plan.size || plan.size > MAX_BYTES) {
        return false;
    }
    std::unordered_set<std::string_view> seen;
    size_t cursor = 0;
    uint64_t total = 0;
    for (size_t i = 0; i < plan.keys.size(); ++i) {
        if (plan.keys[i].empty() || !seen.emplace(plan.keys[i]).second) {
            return false;
        }
        const size_t begin = cursor;
        uint64_t end = 0;
        const auto previous = total;
        while (cursor < plan.ranges.size() && plan.ranges[cursor].key == i) {
            const auto &part = plan.ranges[cursor++];
            if ((plan.c4Planes && (part.length != 584 || part.offset % 584))
                || !part.length || part.offset < end || part.length > plan.size - total
                || part.offset > UINT64_MAX - part.length) {
                return false;
            }
            end = part.offset + part.length;
            total += part.length;
        }
        if (cursor == begin || cursor - begin > 256 || total - previous != plan.sizes[i]) {
            return false;
        }
    }
    return cursor == plan.ranges.size() && total == plan.size;
}

template <typename Request>
void AppendIntervals(const Plan &plan, Request &request)
{
    size_t cursor = 0;
    for (size_t i = 0; i < plan.keys.size(); ++i) {
        request.add_object_keys(plan.keys[i]);
        const size_t begin = cursor;
        while (cursor < plan.ranges.size() && plan.ranges[cursor].key == i) {
            const auto &range = plan.ranges[cursor++];
            request.add_read_offset_list(range.offset);
            request.add_read_size_list(range.length);
        }
        request.add_read_interval_counts(static_cast<uint32_t>(cursor - begin));
    }
}

struct Piece {
    size_t key;
    uint64_t source;
    size_t index;
};

inline bool IsInterleavedC4(const Layout &src)
{
    return src.rows == 64 && src.bytes == 64 * 584 && src.segments.size() == 2
           && src.segments[0] == Segment{ 0, 584, 576 } && src.segments[1] == Segment{ 576, 584, 8 };
}

inline bool C4PlanesEnabled()
{
    static const bool enabled = [] {
        const char *setting = std::getenv("DS_NATIVE_READ_C4_PLANES");
        return setting && std::string_view(setting) == "1";
    }();
    return enabled && CompactPlanEnabled();
}

// Each parent owns one compact window. Duplicate rows keep the same two offsets.
inline void ScatterC4(const std::vector<Piece> &pieces, Plan &out)
{
    if (std::any_of(out.ranges.begin(), out.ranges.end(), [](const auto &range) {
            return range.length != 584 || range.offset % 584;
        })) {
        return;
    }
    size_t key = SIZE_MAX;
    int64_t base = 0;
    for (const auto &p : pieces) {
        auto &value = out.spans[p.index];
        if (p.key != key) {
            key = p.key;
            base = value[0];
        }
        const auto row = (value[0] - base) / 584;
        value[0] = base + row * 576;
        out.spans[p.index + 1][0] = base + static_cast<int64_t>(out.sizes[key] / 584) * 576 + row * 8;
    }
    out.c4Planes = true;
}

inline bool Compact(std::vector<Piece> &pieces, Plan &out, bool interleaved = false)
{
    auto bySource = [](const Piece &a, const Piece &b) {
        return std::tie(a.key, a.source) < std::tie(b.key, b.source);
    };
    if (!std::is_sorted(pieces.begin(), pieces.end(), bySource)) {
        std::sort(pieces.begin(), pieces.end(), bySource);
    }
    size_t count = 0;
    for (const auto &p : pieces) {
        auto &span = out.spans[p.index];
        const auto length = interleaved ? uint64_t{ 584 } : static_cast<uint64_t>(span[2]);
        const bool newKey = out.ranges.empty() || out.ranges.back().key != p.key;
        if (newKey) {
            count = 0;
        }
        if (newKey || p.source > out.ranges.back().offset + out.ranges.back().length) {
            if (++count > 256) {
                return false;
            }
            out.ranges.push_back({ p.key, p.source, 0 });
        }
        auto &range = out.ranges.back();
        const auto relative = p.source - range.offset;
        span[0] = static_cast<int64_t>(out.size - range.length + relative);
        if (interleaved) {
            out.spans[p.index + 1][0] = span[0] + 576;
        }
        if (relative + length > range.length) {
            const auto extra = relative + length - range.length;
            if (extra > MAX_BYTES - out.size) {
                return false;
            }
            range.length += extra;
            out.size += extra;
            out.sizes[p.key] += extra;
        }
    }
    return true;
}

inline std::shared_ptr<Plan> Build(const Selection &selection, const std::vector<uint64_t> &lengths,
                                   const std::vector<Slice> &slices, const Layout &src, const Layout &dst,
                                   const std::vector<uint64_t> &bounds)
{
    if (lengths.empty() || selection.pages.empty() || selection.items.empty() || !src.bytes
        || selection.pageRows != src.rows || src.segments.empty() || src.segments.size() != dst.segments.size()
        || bounds.empty() || slices.size() % selection.pages.size()
        || slices.size() / selection.pages.size() != bounds.size()) {
        throw std::invalid_argument("Inconsistent native row plan");
    }
    if (bounds.size() > MAX_SPANS / selection.items.size() / src.segments.size()) {
        return nullptr;
    }
    src.Validate();
    dst.Validate();
    for (size_t i = 0; i < src.segments.size(); ++i) {
        if (src.segments[i][2] != dst.segments[i][2]) {
            throw std::invalid_argument("Incompatible native segments");
        }
    }
    auto result = std::make_shared<Plan>();
    std::vector<Piece> pieces;
    const size_t count = bounds.size() * selection.items.size() * src.segments.size();
    result->sizes.resize(lengths.size());
    result->spans.reserve(count);
    result->ranges.reserve(count);
    const bool joined = IsInterleavedC4(src);
    pieces.reserve(joined ? count / 2 : count);
    for (size_t layer = 0; layer < bounds.size(); ++layer) {
        if (bounds[layer] > INT64_MAX) {
            throw std::invalid_argument("Native destination too large");
        }
        const auto bound = bounds[layer];
        const auto lastBlock = bound / dst.bytes;
        for (const auto &row : selection.items) {
            const auto block = row.target / dst.rows;
            const auto position = row.target % dst.rows;
            if (row.page >= selection.pages.size() || row.row >= src.rows || block > lastBlock) {
                throw std::invalid_argument("Invalid native row selection");
            }
            const auto start = block * dst.bytes;
            const auto &[key, base] = slices[layer * selection.pages.size() + row.page];
            if (key >= lengths.size() || base > lengths[key] || src.bytes > lengths[key] - base || base % src.bytes) {
                throw std::invalid_argument("Invalid native page slice");
            }
            for (size_t i = 0; i < src.segments.size(); ++i) {
                const auto &[offset, stride, length] = src.segments[i];
                const auto from = base + offset + row.row * stride;
                const auto to = start + dst.segments[i][0] + position * dst.segments[i][1];
                if (to + length > bound) {
                    throw std::invalid_argument("Native row exceeds buffer");
                }
                if (!joined || !i) {
                    pieces.push_back({ key, from, result->spans.size() });
                }
                result->spans.push_back({ 0, static_cast<int64_t>(to), static_cast<int64_t>(length) });
                result->copied += length;
            }
        }
    }
    if (!Compact(pieces, *result, joined)) {
        return nullptr;
    }
    if (std::find(result->sizes.begin(), result->sizes.end(), 0) != result->sizes.end()) {
        throw std::invalid_argument("Unused native parent");
    }
    if (joined && C4PlanesEnabled()) {
        ScatterC4(pieces, *result);
    }
    return result;
}
}  // namespace datasystem::native_rows
#endif
