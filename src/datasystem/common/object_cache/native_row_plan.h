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
#include <map>
#include <memory>
#include <stdexcept>
#include <string>
#include <tuple>
#include <unordered_map>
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

inline std::shared_ptr<Selection> Select(const std::vector<Row> &rows, uint64_t pageRows, uint64_t capacity)
{
    if (!pageRows || pageRows > MAX_BYTES || rows.empty() || rows.size() > MAX_SPANS) {
        throw std::invalid_argument("Invalid native row plan shape");
    }
    auto result = std::make_shared<Selection>();
    result->pageRows = pageRows;
    result->items.reserve(rows.size());
    std::map<std::pair<uint64_t, uint64_t>, size_t> pages;
    std::unordered_map<uint64_t, size_t> targets;
    targets.reserve(rows.size());
    for (const auto &[slot, source, dest] : rows) {
        if (slot < 0 || source < 0 || dest < 0 || static_cast<uint64_t>(dest) >= capacity) {
            throw std::invalid_argument("Invalid native row address");
        }
        const auto block = source / pageRows;
        const auto row = source % pageRows;
        auto [page, fresh] = pages.emplace(std::make_pair(slot, block), pages.size());
        auto [target, first] = targets.emplace(dest, result->items.size());
        if (!first) {
            const auto &prev = result->items[target->second];
            if (page->second != prev.page || row != prev.row) {
                throw std::invalid_argument("Conflicting native row destinations");
            }
            continue;
        }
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

    uint64_t Offset(uint64_t row, size_t part, uint64_t bound) const
    {
        const auto &[base, stride, length] = segments[part];
        if (!rows || !bytes || bytes > MAX_BYTES || !length || length > bytes || base > bytes - length
            || stride < length || rows - 1 > (bytes - length - base) / stride || row / rows > bound / bytes) {
            throw std::invalid_argument("Invalid native row layout");
        }
        const auto block = row / rows * bytes;
        const auto off = base + (row % rows) * stride;
        if (off + length > bound - block) {
            throw std::invalid_argument("Native row exceeds buffer");
        }
        return block + off;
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
};

struct Piece {
    size_t key;
    uint64_t source;
    size_t index;
};

inline bool Compact(std::vector<Piece> &pieces, Plan &out)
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
        const auto length = static_cast<uint64_t>(span[2]);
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
    auto result = std::make_shared<Plan>();
    std::vector<Piece> pieces;
    const size_t count = bounds.size() * selection.items.size() * src.segments.size();
    result->sizes.resize(lengths.size());
    result->spans.reserve(count);
    pieces.reserve(count);
    for (size_t layer = 0; layer < bounds.size(); ++layer) {
        if (bounds[layer] > INT64_MAX) {
            throw std::invalid_argument("Native destination too large");
        }
        for (const auto &row : selection.items) {
            const auto &[key, base] = slices[layer * selection.pages.size() + row.page];
            if (key >= lengths.size() || base > lengths[key] || src.bytes > lengths[key] - base || base % src.bytes) {
                throw std::invalid_argument("Invalid native page slice");
            }
            for (size_t i = 0; i < src.segments.size(); ++i) {
                const auto length = src.segments[i][2];
                if (length != dst.segments[i][2]) {
                    throw std::invalid_argument("Incompatible native segments");
                }
                const auto from = base + src.Offset(row.row, i, src.bytes);
                const auto to = dst.Offset(row.target, i, bounds[layer]);
                pieces.push_back({ key, from, result->spans.size() });
                result->spans.push_back({ 0, static_cast<int64_t>(to), static_cast<int64_t>(length) });
                result->copied += length;
            }
        }
    }
    if (!Compact(pieces, *result)) {
        return nullptr;
    }
    if (std::find(result->sizes.begin(), result->sizes.end(), 0) != result->sizes.end()) {
        throw std::invalid_argument("Unused native parent");
    }
    return result;
}
}  // namespace datasystem::native_rows
#endif
