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
#include <charconv>
#include <chrono>
#include <cstdint>
#include <functional>
#include <limits>
#include <cstdlib>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <tuple>
#include <type_traits>
#include <unordered_map>
#include <unordered_set>
#include <string_view>
#include <vector>

namespace datasystem::native_rows {
constexpr uint64_t MAX_BYTES = 64 * 1024 * 1024;
constexpr size_t MAX_SPANS = 10000;
constexpr size_t WIRE_RANGES_PER_KEY = 256;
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

inline bool WideOrdinalsEnabled()
{
    static const bool enabled = [] {
        const char *setting = std::getenv("DS_NATIVE_READ_WIDE_ORDINALS");
        return setting && std::string_view(setting) == "1";
    }();
    return enabled;
}

// Entries are one-based ordinals into existing vectors, never truncated object keys.
class Ordinals {
public:
    explicit Ordinals(size_t count)
    {
        if (count > MAX_SPANS) {
            throw std::invalid_argument("Invalid native ordinal count");
        }
        size_t slots = 1;
        const auto target = count * (WideOrdinalsEnabled() ? 4 : 2);
        while (slots < target) {
            slots *= 2;
        }
        slots_.resize(slots);
    }

    template <typename Matches>
    uint16_t &Find(uint64_t value, Matches matches)
    {
        uint64_t h = (value ^ (value >> 32)) * 0x9e3779b97f4a7c15ULL;
        const size_t mask = slots_.size() - 1;
        size_t pos = (h ^ (h >> 32)) & mask;
        while (slots_[pos] && !matches(slots_[pos] - 1)) {
            pos = (pos + 1) & mask;
        }
        return slots_[pos];
    }

private:
    static_assert(MAX_SPANS < UINT16_MAX);
    std::vector<uint16_t> slots_;
};

inline bool DensePlanEnabled()
{
    static const bool enabled = [] {
        const char *setting = std::getenv("DS_NATIVE_READ_DENSE_PLAN");
        return setting && std::string_view(setting) == "1";
    }();
    return enabled;
}

inline bool FastRowsEnabled()
{
    static const bool enabled = [] {
        const char *setting = std::getenv("DS_NATIVE_READ_FAST_ROWS");
        return setting && std::string_view(setting) == "1";
    }();
    return enabled;
}

inline bool LinearPlanEnabled()
{
    static const bool enabled = [] {
        const auto *setting = std::getenv("DS_NATIVE_READ_LINEAR_PLAN");
        return setting && std::string_view(setting) == "1";
    }();
    return enabled;
}

inline bool RowMaskEnabled()
{
    static const bool enabled = [] {
        const char *setting = std::getenv("DS_NATIVE_READ_ROW_MASK");
        return setting && std::string_view(setting) == "1";
    }();
    return enabled;
}

inline bool SparseMaskEnabled()
{
    static const bool enabled = [] {
        const char *setting = std::getenv("DS_NATIVE_READ_SPARSE_MASK");
        return setting && std::string_view(setting) == "1";
    }();
    return enabled;
}

inline bool UsePageMasks(size_t rows, const std::vector<uint64_t> &lengths, uint64_t page)
{
    if (rows < 128 || lengths.empty() || lengths.size() > 64) {
        return false;
    }
    const auto bins = lengths.size() * 64;
    const bool dense = RowMaskEnabled() && bins <= rows * 2;
    return (dense || (SparseMaskEnabled() && bins <= rows * 8))
           && std::all_of(lengths.begin(), lengths.end(), [page](auto n) { return n <= page * 64; });
}

struct PageGrid {
    uint64_t owner = 0;
    uint64_t first = 0;
    uint64_t stride = 0;
    std::vector<uint16_t> positions;
    bool ordered = false;

    template <class Rows>
    void Prepare(const Rows &rows)
    {
        owner = first = UINT64_MAX;
        uint64_t lastOwner = 0, lastPage = 0;
        int64_t previous = -1;
        bool distinct = true;
        for (size_t i = 0; i < rows.size(); ++i) {
            const auto &[slot, source, target] = rows[i];
            if (slot < 0 || source < 0) {
                return;
            }
            auto page = static_cast<uint64_t>(source) >> 6;
            owner = std::min(owner, static_cast<uint64_t>(slot));
            lastOwner = std::max(lastOwner, static_cast<uint64_t>(slot));
            first = std::min(first, page);
            lastPage = std::max(lastPage, page);
            distinct &= target > previous;
            previous = target;
        }
        stride = lastPage - first + 1;
        if (stride <= rows.size() * 4 / (lastOwner - owner + 1)) {
            positions.resize(stride * (lastOwner - owner + 1));
        }
        ordered = distinct && (!positions.empty() || FastRowsEnabled());
    }
};

struct PairSnapshot {
    size_t count;
    std::unique_ptr<int32_t[]> data;

    size_t size() const { return count; }
    bool empty() const { return count == 0; }
    Row operator[](size_t i) const { return { 0, data[i * 2], data[i * 2 + 1] }; }
};

template <class Rows>
inline std::shared_ptr<Selection> SelectRows(const Rows &rows, uint64_t pageRows, uint64_t capacity, bool useGrid)
{
    if (!pageRows || pageRows > MAX_BYTES || rows.empty() || rows.size() > MAX_SPANS) {
        throw std::invalid_argument("Invalid native row plan shape");
    }
    auto result = std::make_shared<Selection>();
    result->pageRows = pageRows;
    result->items.reserve(rows.size());
    result->pages.reserve(rows.size());
    PageGrid grid;
    if (useGrid && pageRows == 64 && rows.size() >= 256) {
        grid.Prepare(rows);
    }
    std::optional<Ordinals> pages;
    if (grid.positions.empty()) {
        pages.emplace(rows.size());
    }
    std::vector<uint16_t> dense(!grid.ordered && capacity <= 4 * rows.size() ? capacity : 0);
    std::optional<Ordinals> sparse;
    if (!grid.ordered && dense.empty()) {
        sparse.emplace(rows.size());
    }
    for (size_t i = 0; i < rows.size(); ++i) {
        const auto &[slot, source, dest] = rows[i];
        if (slot < 0 || source < 0 || dest < 0 || static_cast<uint64_t>(dest) >= capacity) {
            throw std::invalid_argument("Invalid native row address");
        }
        const auto pos = static_cast<uint64_t>(source);
        const auto block = pageRows == 64 ? pos >> 6 : pos / pageRows;
        const auto row = pageRows == 64 ? pos & 63 : pos % pageRows;
        const auto owner = static_cast<uint64_t>(slot);
        const auto target = static_cast<uint64_t>(dest);
        auto matches = [&](size_t i) {
            const auto &entry = result->pages[i];
            return std::get<0>(entry) == owner && std::get<1>(entry) == block;
        };
        auto &ordinal = pages ? pages->Find(owner * 0x517cc1b727220a95ULL + block, matches)
                              : grid.positions[(owner - grid.owner) * grid.stride + (block - grid.first)];
        if (!grid.ordered) {
            auto same = [&](size_t i) { return result->items[i].target == target; };
            auto &position = sparse ? sparse->Find(target, same) : dense[target];
            if (position) {
                const auto &prev = result->items[position - 1];
                if (ordinal != prev.page + 1 || row != prev.row) {
                    throw std::invalid_argument("Conflicting native row destinations");
                }
                continue;
            }
            position = static_cast<uint16_t>(result->items.size() + 1);
        }
        if (!ordinal) {
            result->pages.emplace_back(owner, block, 0, row);
            ordinal = static_cast<uint16_t>(result->pages.size());
        }
        const size_t page = ordinal - 1;
        auto &entry = result->pages[page];
        if (pageRows <= 64) {
            std::get<2>(entry) |= uint64_t{ 1 } << row;
        }
        std::get<3>(entry) = std::max(std::get<3>(entry), row);
        result->items.push_back({ page, row, target });
    }
    return result;
}

inline std::shared_ptr<Selection> Select(const std::vector<Row> &rows, uint64_t pageRows, uint64_t capacity,
                                         bool useGrid = DensePlanEnabled())
{
    return SelectRows(rows, pageRows, capacity, useGrid);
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

struct RowTimings {
    bool enabled = false;
    uint64_t copy = 0, select = 0, lockWait = 0, snapshot = 0, dedup = 0, build = 0, sort = 0, merge = 0;

    uint64_t Now() const
    {
        if (!enabled) {
            return 0;
        }
        return std::chrono::duration_cast<std::chrono::nanoseconds>(
            std::chrono::steady_clock::now().time_since_epoch()).count();
    }
};

struct RowPolicy {
    uint32_t gapBytes = 0;
    uint32_t extraPercent = 0;
    RowTimings times;
    bool directRanges = false;
};

inline bool ParentSlotsEnabled()
{
    static const bool enabled = [] {
        const auto *setting = std::getenv("DS_NATIVE_READ_PARENT_SLOTS");
        return setting && std::string_view(setting) == "1";
    }();
    return enabled;
}

struct ParentName {
    explicit ParentName(std::string name)
        : key(std::move(name)), keyHash(std::hash<std::string_view>{}(key))
    {
    }
    const std::string key;
    const size_t keyHash;
    // A cached token cannot be recycled until the binding slot is evicted. Never retain the Scope or Grant.
    const std::shared_ptr<const uint8_t> identity = ParentSlotsEnabled() ? std::make_shared<uint8_t>() : nullptr;
};

using ParentNames = std::vector<std::shared_ptr<const ParentName>>;

struct Plan {
    struct Range {
        size_t key;
        uint64_t offset;
        uint64_t length;
    };
    size_t KeyCount() const { return parents.empty() ? keys.size() : parents.size(); }
    const std::string &Key(size_t i) const { return parents.empty() ? keys[i] : parents[i]->key; }

    ParentNames parents;
    std::vector<std::string> keys;
    std::vector<Range> ranges;
    std::vector<Row> spans;
    std::vector<uint64_t> sizes;
    uint64_t size = 0;
    uint64_t copied = 0;
    uint64_t extraBytes = 0;
    size_t savedIntervals = 0;
    RowTimings times;
    bool c4Planes = false;
    uint16_t rowSortStride = 0;
    bool fastJoined = false;
    bool fastIndexed = false;
    bool directJoined = false;
    bool maskedJoined = false;
    bool linearPlan = false;
    size_t parallelShards = 0;
    size_t rangesPerKey = WIRE_RANGES_PER_KEY;
};

// Client-only accelerator under SessionAccess. Map rehash preserves node addresses.
// Evict the bucket before erasing a binding. A hash never grants authority.
template <typename Bindings>
class BindingIndex {
    using Node = typename Bindings::value_type;
    struct Overflow {
        const Node *node = nullptr;
        std::shared_ptr<const uint8_t> identity;
    };

    static bool OverflowEnabled()
    {
        static const bool enabled = [] {
            const char *setting = std::getenv("DS_NATIVE_READ_BIND_OVERFLOW");
            return setting && std::string_view(setting) == "1";
        }();
        return enabled;
    }

    Overflow &Spill(size_t hash)
    {
        return overflow_[(hash >> 16) & (overflow_.size() - 1)];
    }

public:
    void Clear()
    {
        slots_.clear();
        identities_.clear();
        overflow_.clear();
    }

    void Invalidate(const std::string &key)
    {
        if (!slots_.empty()) {
            const auto hash = std::hash<std::string_view>{}(key);
            if (!overflow_.empty()) {
                Spill(hash) = {};
            }
            const auto i = hash & (slots_.size() - 1);
            slots_[i] = {};
            if (!identities_.empty()) {
                identities_[i] = {};
            }
        }
    }

    auto Resolve(const Bindings &bindings, const ParentNames &parents, size_t &hits, size_t *identityHits = nullptr)
    {
        constexpr size_t MAX_BUCKETS = 32768;  // At most 65536 borrowed pointers.
        size_t n = 64;
        while (n < bindings.size() * 2 && n < MAX_BUCKETS) {
            n *= 2;
        }
        if (slots_.size() < n) {
            if (ParentSlotsEnabled()) {
                identities_.assign(n, {});
            }
            if (OverflowEnabled()) {
                overflow_.assign(n / 4, {});
            }
            slots_.assign(n, {});
        }
        hits = 0;
        size_t matched = 0;
        std::vector<const typename Bindings::mapped_type *> result;
        result.reserve(parents.size());
        for (const auto &parent : parents) {
            const auto i = parent->keyHash & (slots_.size() - 1);
            auto &bucket = slots_[i];
            auto *ids = identities_.empty() ? nullptr : &identities_[i];
            const Node *node = nullptr;
            if (ids && parent->identity && ((*ids)[0] == parent->identity || (*ids)[1] == parent->identity)) {
                node = bucket[(*ids)[0] != parent->identity];
                ++matched;
                ++hits;
            } else if (bucket[0] && bucket[0]->first == parent->key) {
                node = bucket[0];
                ++hits;
            } else if (bucket[1] && bucket[1]->first == parent->key) {
                node = bucket[1];
                ++hits;
            } else {
                // Keep the first two occupants stable. A secondary collision costs a map lookup, never authority.
                auto *extra = !overflow_.empty() && bucket[1] ? &Spill(parent->keyHash) : nullptr;
                if (extra && extra->node) {
                    const bool same = parent->identity && extra->identity == parent->identity;
                    if (same || extra->node->first == parent->key) {
                        matched += same;
                        ++hits;
                        result.emplace_back(&extra->node->second);
                        continue;
                    }
                }
                const auto it = bindings.find(parent->key);
                if (it == bindings.end()) {
                    result.clear();
                    break;
                }
                node = &*it;
                if (extra) {
                    *extra = { node, parent->identity };
                    result.emplace_back(&node->second);
                    continue;
                }
                bucket[1] = bucket[0];
                bucket[0] = node;
                if (ids) {
                    (*ids)[1] = std::move((*ids)[0]);
                    (*ids)[0] = parent->identity;
                }
            }
            result.emplace_back(&node->second);
        }
        if (identityHits) {
            *identityHits = matched;
        }
        return result;
    }

private:
    std::vector<Overflow> overflow_;
    std::vector<std::array<const Node *, 2>> slots_;
    std::vector<std::array<std::shared_ptr<const uint8_t>, 2>> identities_;
};

// Borrow only while a session guard pins the table. Discard every pointer before a cold bind.
template <class Bindings>
inline auto ResolvePlanBindings(const std::vector<std::string> &keys, const Bindings &bindings,
                                std::vector<std::string> &cold)
{
    std::vector<const typename Bindings::mapped_type *> result;
    result.reserve(keys.size());
    for (const auto &key : keys) {
        auto it = bindings.find(key);
        if (it == bindings.end()) {
            cold.push_back(key);
        } else {
            result.push_back(&it->second);
        }
    }
    if (!cold.empty()) {
        result.clear();
    }
    return result;
}

inline bool CompactPlanEnabled()
{
    static const bool enabled = [] {
        const char *setting = std::getenv("DS_NATIVE_READ_COMPACT_PLAN");
        return !setting || std::string_view(setting) != "0";
    }();
    return enabled;
}

// Check internal plans before admission, including callers other than the Python binding.
inline bool ValidReadPlan(const Plan &plan, size_t maxKeyBytes = SIZE_MAX)
{
    if ((!plan.parents.empty() && (!plan.keys.empty() || !FastRowsEnabled())) || !plan.KeyCount()
        || plan.sizes.size() != plan.KeyCount() || plan.ranges.size() > MAX_SPANS
        || plan.ranges.size() < plan.KeyCount() || !plan.size || plan.size > MAX_BYTES) {
        return false;
    }
    std::unordered_set<std::string_view> seen;
    std::optional<Ordinals> unique;
    if (FastRowsEnabled()) {
        unique.emplace(plan.KeyCount());
    }
    size_t cursor = 0;
    uint64_t total = 0;
    for (size_t i = 0; i < plan.KeyCount(); ++i) {
        if (!plan.parents.empty() && !plan.parents[i]) {
            return false;
        }
        const std::string_view key(plan.Key(i));
        if (key.empty() || key.size() > maxKeyBytes) {
            return false;
        }
        if (unique) {
            const size_t hash = plan.parents.empty() ? std::hash<std::string_view>{}(key) : plan.parents[i]->keyHash;
            auto &id = unique->Find(hash, [&](size_t j) {
                return (plan.parents.empty() || plan.parents[j]->keyHash == hash) && plan.Key(j) == key;
            });
            if (id) {
                return false;
            }
            id = static_cast<uint16_t>(i + 1);
        } else if (!seen.emplace(key).second) {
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
        // A physical plan can only run on the client. All RPC plans keep the packed wire limit.
        if (cursor == begin || (plan.parents.empty() && cursor - begin > WIRE_RANGES_PER_KEY)
            || total - previous != plan.sizes[i]) {
            return false;
        }
    }
    return cursor == plan.ranges.size() && total == plan.size;
}

template <typename Request>
void AppendIntervals(const Plan &plan, Request &request)
{
    size_t cursor = 0;
    for (size_t i = 0; i < plan.KeyCount(); ++i) {
        request.add_object_keys(plan.Key(i));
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

    Piece Unpack() const { return *this; }

    bool operator<(const Piece &other) const
    {
        return std::tie(key, source, index) < std::tie(other.key, other.source, other.index);
    }
};

// The upper and lower 14 bits hold parent and span ordinals. No object is addressed by its hash.
struct PackedPiece {
    static constexpr size_t BITS = 14;
    static constexpr uint64_t LIMIT = uint64_t{ 1 } << (64 - 2 * BITS);
    static_assert(MAX_SPANS < (1U << BITS));

    PackedPiece(size_t key, uint64_t source, size_t index)
        : word((static_cast<uint64_t>(key) << (64 - BITS)) | (source << BITS) | index)
    {
    }

    bool operator<(const PackedPiece &other) const
    {
        return word < other.word;
    }

    Piece Unpack() const
    {
        return { static_cast<size_t>(word >> (64 - BITS)), (word >> BITS) & (LIMIT - 1),
                 static_cast<size_t>(word & ((1U << BITS) - 1)) };
    }

    uint64_t word;
};

inline bool RadixSortEnabled()
{
    static const bool enabled = [] {
        const char *setting = std::getenv("DS_NATIVE_READ_RADIX_SORT");
        return setting && std::string_view(setting) == "1";
    }();
    return enabled;
}

inline bool RowSortEnabled()
{
    static const bool enabled = [] {
        const char *setting = std::getenv("DS_NATIVE_READ_ROW_SORT");
        return setting && std::string_view(setting) == "1";
    }();
    return enabled;
}

inline PackedPiece *PackedScratch(size_t count)
{
    static thread_local std::vector<PackedPiece> scratch;
    if (scratch.size() < count) {
        const auto capacity = std::min(MAX_SPANS, std::max(count, scratch.size() * 2));
        scratch = std::vector<PackedPiece>(capacity, PackedPiece{ 0, 0, 0 });
    }
    return scratch.data();
}

inline void PrefixOffsets(uint16_t *offsets, size_t buckets)
{
    uint16_t start = 0;
    for (size_t i = 0; i < buckets; ++i) {
        const auto count = offsets[i];
        offsets[i] = start;
        start += count;
    }
}

template <uint64_t Stride, size_t Spans = 2>
inline bool SortJoinedRows(std::vector<PackedPiece> &pieces, size_t keys)
{
    constexpr size_t extentRows = 64 * 64;
    if (!keys || keys > MAX_SPANS || pieces.size() > MAX_SPANS) {
        return false;
    }
    std::array<uint16_t, extentRows> rows{};
    std::array<uint16_t, MAX_SPANS> parents;
    std::fill_n(parents.begin(), keys, 0);
    for (size_t i = 0; i < pieces.size(); ++i) {
        const auto p = pieces[i].Unpack();
        if (p.source >= extentRows * Stride || p.key >= keys || p.source % Stride || p.index != i * Spans) {
            return false;
        }
        ++rows[p.source / Stride];
        ++parents[p.key];
    }
    PrefixOffsets(rows.data(), rows.size());
    PrefixOffsets(parents.data(), keys);
    // The input span ordinal breaks ties between duplicate rows in both layouts.
    auto *scratch = PackedScratch(pieces.size());
    for (const auto &item : pieces) {
        scratch[rows[item.Unpack().source / Stride]++] = item;
    }
    for (size_t i = 0; i < pieces.size(); ++i) {
        pieces[parents[scratch[i].Unpack().key]++] = scratch[i];
    }
    return true;
}

inline bool SortPacked(std::vector<PackedPiece> &pieces, uint64_t stride = 0, size_t keys = 0, bool linear = false)
{
    constexpr uint64_t indexMask = (uint64_t{ 1 } << PackedPiece::BITS) - 1;
    constexpr uint64_t digitMask = (1u << 10) - 1;
    static_assert(MAX_SPANS < UINT16_MAX);
    if (pieces.size() < 1024 || pieces.size() > MAX_SPANS) {
        std::sort(pieces.begin(), pieces.end());
        return false;
    }
    if (std::is_sorted(pieces.rbegin(), pieces.rend())) {
        std::reverse(pieces.begin(), pieces.end());
        return false;
    }
    if (stride && RowSortEnabled()) {
        const bool sorted = linear ? (stride == 584 && SortJoinedRows<584, 1>(pieces, keys))
                                         || (stride == 656 && SortJoinedRows<656, 1>(pieces, keys))
                                   : (stride == 584 && SortJoinedRows<584>(pieces, keys))
                                         || (stride == 640 && SortJoinedRows<640>(pieces, keys))
                                         || (stride == 1024 && SortJoinedRows<1024>(pieces, keys));
        if (sorted) {
            return true;
        }
    }
    // BuildSorted appends spans in ordinal order. Stable passes can then omit the low 14 bits.
    uint64_t varying = 0;
    uint64_t previous = 0;
    bool ordered = true;
    for (const auto &piece : pieces) {
        varying |= piece.word ^ pieces.front().word;
        const auto index = piece.word & indexMask;
        ordered &= previous <= index;
        previous = index;
    }
    if (ordered) {
        varying &= ~indexMask;
    }
    auto *src = pieces.data();
    auto *dst = PackedScratch(pieces.size());
    std::array<uint16_t, digitMask + 1> offsets;
    while (varying) {
        const auto shift = __builtin_ctzll(varying);
        const auto mask = (varying >> shift) & digitMask;
        const auto buckets = mask + 1;
        varying &= ~(digitMask << shift);
        std::fill_n(offsets.begin(), buckets, 0);
        for (size_t i = 0; i < pieces.size(); ++i) {
            ++offsets[(src[i].word >> shift) & mask];
        }
        PrefixOffsets(offsets.data(), buckets);
        for (size_t i = 0; i < pieces.size(); ++i) {
            dst[offsets[(src[i].word >> shift) & mask]++] = src[i];
        }
        std::swap(src, dst);
    }
    if (src != pieces.data()) {
        std::copy_n(src, pieces.size(), pieces.data());
    }
    return false;
}

template <typename T>
inline bool SortPieces(std::vector<T> &pieces, uint64_t stride, size_t keys, bool linear = false)
{
    if constexpr (std::is_same_v<T, PackedPiece>) {
        if (RadixSortEnabled()) {
            return SortPacked(pieces, stride, keys, linear);
        }
    }
    std::sort(pieces.begin(), pieces.end());
    return false;
}

inline bool IsInterleavedC4(const Layout &src)
{
    if (src.rows != 64 || src.segments.size() != 2) {
        return false;
    }
    const auto stride = src.segments[0][1];
    return (stride == 584 || stride == 640 || stride == 1024) && src.bytes == 64 * stride
           && src.segments[0] == Segment{ 0, stride, 576 } && src.segments[1] == Segment{ 576, stride, 8 };
}

inline bool C4PlanesEnabled()
{
    static const bool enabled = [] {
        const char *setting = std::getenv("DS_NATIVE_READ_C4_PLANES");
        return setting && std::string_view(setting) == "1";
    }();
    return enabled && CompactPlanEnabled();
}

inline const RowPolicy &ConfiguredRowPolicy()
{
    static const RowPolicy policy = [] {
        auto setting = [](const char *name) -> uint32_t {
            auto text = std::getenv(name);
            if (!text) {
                return 0;
            }
            auto end = text + std::string_view(text).size();
            uint32_t value = 0;
            auto rc = std::from_chars(text, end, value);
            if (rc.ec != std::errc{} || rc.ptr != end) {
                throw std::invalid_argument(name);
            }
            return value;
        };
        const auto gap = setting("DS_NATIVE_READ_COALESCE_GAP");
        const auto pct = setting("DS_NATIVE_READ_MAX_EXTRA_PCT");
        const auto trace = setting("DS_NATIVE_READ_PLAN_TRACE");
        if ((gap && gap != 584 && gap != 1168) || bool(gap) != bool(pct) || pct > 50 || trace > 1
            || (gap && (C4PlanesEnabled() || !CompactPlanEnabled()))) {
            throw std::invalid_argument("Expected compact interleaved READ gap 584/1168 with 1..50 percent or both zero");
        }
        return RowPolicy{ gap, pct, RowTimings{ trace == 1 } };
    }();
    return policy;
}

// Only complete, authorized interleaved pages can fund holes. Prefer one-row holes per saved interval.
class RowGapBudget {
public:
    template <class T>
    RowGapBudget(const std::vector<T> &pieces, const RowPolicy &policy)
    {
        if (!policy.gapBytes || !policy.extraPercent) {
            return;
        }
        uint64_t unique = 0;
        Piece previous{ SIZE_MAX, 0, 0 };
        for (const auto &item : pieces) {
            const auto p = item.Unpack();
            if (p.key == previous.key && p.source == previous.source) {
                continue;
            }
            ++unique;
            if (p.key == previous.key && p.source == previous.source + 2 * ROW
                && previous.source / PAGE == p.source / PAGE) {
                ++single_;
            }
            previous = p;
        }
        const auto rows = std::min<uint64_t>(unique * policy.extraPercent / 100, MAX_BYTES / ROW - unique);
        single_ = std::min(single_, rows);
        if (policy.gapBytes >= 2 * ROW) {
            pairs_ = (rows - single_) / 2;
        }
    }

    bool Take(uint64_t end, uint64_t source)
    {
        if ((!single_ && !pairs_) || (end - 1) / PAGE != source / PAGE) {
            return false;
        }
        const auto gap = source - end;
        if (gap == ROW && single_) {
            --single_;
            return true;
        }
        if (gap == 2 * ROW && pairs_) {
            --pairs_;
            return true;
        }
        return false;
    }

private:
    static constexpr uint64_t ROW = 584;
    static constexpr uint64_t PAGE = 64 * ROW;
    uint64_t single_ = 0;
    uint64_t pairs_ = 0;
};

// Each parent owns one compact window. Duplicate rows keep the same two offsets.
template <typename T = Piece>
inline void ScatterC4(const std::vector<T> &pieces, Plan &out)
{
    if (std::any_of(out.ranges.begin(), out.ranges.end(), [](const auto &range) {
            return range.length != 584 || range.offset % 584;
        })) {
        return;
    }
    size_t key = SIZE_MAX;
    int64_t base = 0;
    for (const auto &item : pieces) {
        const auto p = item.Unpack();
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

class JoinedMerge {
public:
    static constexpr uint64_t ROW_BYTES = 584;
    static_assert(MAX_SPANS * ROW_BYTES <= MAX_BYTES);

    explicit JoinedMerge(uint64_t width = ROW_BYTES) : width_(width) {}

    bool Append(Plan &out, size_t key, uint64_t source)
    {
        const bool same = key_ == key;
        if (same && source == previous_) {
            return true;
        }
        if (same && source == previous_ + width_) {
            out.ranges.back().length += width_;
        } else {
            if (!same) {
                first_ = out.ranges.size();
            } else if (out.ranges.size() - first_ >= out.rangesPerKey) {
                return false;
            }
            out.ranges.push_back({ key, source, width_ });
        }
        out.size += width_;
        out.sizes[key] += width_;
        previous_ = source;
        key_ = key;
        return true;
    }

private:
    const uint64_t width_;
    size_t key_ = SIZE_MAX;
    size_t first_ = 0;
    uint64_t previous_ = 0;
};

inline bool CompactJoined(const std::vector<PackedPiece> &pieces, Plan &out)
{
    JoinedMerge merge;
    for (const auto &item : pieces) {
        const auto p = item.Unpack();
        if (!merge.Append(out, p.key, p.source)) {
            return false;
        }
        out.spans[p.index][0] = static_cast<int64_t>(out.size - JoinedMerge::ROW_BYTES);
        out.spans[p.index + 1][0] = static_cast<int64_t>(out.size - JoinedMerge::ROW_BYTES + 576);
    }
    out.fastJoined = true;
    return true;
}

inline bool OrderedRows(const Selection &selection, const Slice *pages, uint64_t capacity)
{
    for (size_t i = 1; i < selection.pages.size(); ++i) {
        if (pages[i] <= pages[i - 1]) {
            return false;
        }
    }
    size_t page = 0;
    uint64_t row = 0;
    for (const auto &item : selection.items) {
        if (item.page < page || (item.page == page && item.row < row)) {
            return false;
        }
        if (item.page >= selection.pages.size() || item.row >= 64 || item.target >= capacity) {
            throw std::invalid_argument("Invalid interleaved row");
        }
        page = item.page;
        row = item.row;
    }
    return true;
}

inline bool DirectJoined(const Selection &selection, const Slice *pages, uint64_t stride, Plan &out)
{
    JoinedMerge merge;
    const auto begin = out.times.Now();
    for (const auto &item : selection.items) {
        const auto &[key, base] = pages[item.page];
        if (!merge.Append(out, key, base + item.row * stride)) {
            return false;
        }
        const auto dest = static_cast<int64_t>(item.target * JoinedMerge::ROW_BYTES);
        const auto src = static_cast<int64_t>(out.size - JoinedMerge::ROW_BYTES);
        out.spans.push_back({ src, dest, 576 });
        out.spans.push_back({ src + 576, dest + 576, 8 });
    }
    out.times.merge = out.times.Now() - begin;
    out.copied = selection.items.size() * JoinedMerge::ROW_BYTES;
    out.fastJoined = true;
    out.directJoined = true;
    return true;
}

// Each set bit denotes one physical row, even when requests share a prefix. Rank within
// the page gives its compact offset without sorting or writing spans out of input order.
inline bool MaskedJoined(const Selection &selection, const Slice *pages, uint64_t capacity, Plan &out,
                         uint64_t width = JoinedMerge::ROW_BYTES)
{
    constexpr size_t WIDTH = 64;
    const uint64_t page = WIDTH * width;
    const auto begin = out.times.Now();
    static_assert(MAX_BYTES <= UINT32_MAX);
    const auto bins = out.sizes.size() * WIDTH;
    std::vector<uint16_t> ids;
    ids.reserve(selection.pages.size());
    for (size_t i = 0; i < selection.pages.size(); ++i) {
        const auto &[key, base] = pages[i];
        ids.push_back(static_cast<uint16_t>(key * WIDTH + base / page));
    }
    // One bit per occupied page lets sparse batches skip empty pages without sorting rows.
    const bool sparse = SparseMaskEnabled();
    std::array<uint64_t, WIDTH> occupied{};
    std::vector<uint64_t> masks(bins);
    for (const auto &item : selection.items) {
        if (item.page >= ids.size() || item.row >= WIDTH || item.target >= capacity) {
            throw std::invalid_argument("Invalid interleaved row");
        }
        const auto id = ids[item.page];
        masks[id] |= uint64_t{ 1 } << item.row;
        if (sparse) {
            occupied[id / WIDTH] |= uint64_t{ 1 } << (id % WIDTH);
        }
    }
    const auto grouped = out.times.Now();
    out.times.sort = grouped - begin;
    std::vector<uint32_t> starts(bins);
    JoinedMerge merge(width);
    const auto append = [&](size_t i) {
        auto bits = masks[i];
        starts[i] = static_cast<uint32_t>(out.size);
        const auto base = (i % WIDTH) * page;
        do {
            if (!merge.Append(out, i / WIDTH, base + __builtin_ctzll(bits) * width)) {
                return false;
            }
            bits &= bits - 1;
        } while (bits);
        return true;
    };
    if (sparse) {
        for (size_t k = 0; k < out.sizes.size(); ++k) {
            for (auto pagesLeft = occupied[k]; pagesLeft; pagesLeft &= pagesLeft - 1) {
                if (!append(k * WIDTH + __builtin_ctzll(pagesLeft))) {
                    return false;
                }
            }
        }
    } else {
        for (size_t i = 0; i < bins; ++i) {
            if (masks[i] && !append(i)) {
                return false;
            }
        }
    }
    for (size_t i = 0; i < selection.items.size(); ++i) {
        const auto &item = selection.items[i];
        const auto id = ids[item.page];
        const auto earlier = masks[id] & ((uint64_t{ 1 } << item.row) - 1);
        const auto src = static_cast<int64_t>(starts[id] + __builtin_popcountll(earlier) * width);
        if (out.linearPlan) {
            out.spans[i][0] = src;
        } else {
            const auto dst = static_cast<int64_t>(item.target * width);
            out.spans.push_back({ src, dst, 576 });
            out.spans.push_back({ src + 576, dst + 576, 8 });
        }
    }
    out.times.merge = out.times.Now() - grouped;
    out.copied = selection.items.size() * width;
    out.fastJoined = !out.linearPlan;
    out.maskedJoined = true;
    return true;
}

template <typename T>
inline bool Compact(std::vector<T> &pieces, Plan &out, uint64_t joinedStride = 0, const RowPolicy &policy = {})
{
    const bool interleaved = joinedStride != 0;
    const auto begin = out.times.Now();
    if (!std::is_sorted(pieces.begin(), pieces.end()) && SortPieces(pieces, joinedStride, out.sizes.size())) {
        out.rowSortStride = static_cast<uint16_t>(joinedStride);
    }
    const auto sorted = out.times.Now();
    out.times.sort = sorted - begin;
    if constexpr (std::is_same_v<T, PackedPiece>) {
        if (interleaved && !policy.gapBytes && FastRowsEnabled()) {
            const bool ok = CompactJoined(pieces, out);
            out.times.merge = out.times.Now() - sorted;
            return ok;
        }
    }
    RowGapBudget gaps(pieces, interleaved ? policy : RowPolicy{});
    size_t count = 0;
    for (const auto &item : pieces) {
        const auto p = item.Unpack();
        auto &span = out.spans[p.index];
        const auto length = interleaved ? uint64_t{ 584 } : static_cast<uint64_t>(span[2]);
        const bool newKey = out.ranges.empty() || out.ranges.back().key != p.key;
        if (newKey) {
            count = 0;
        }
        const auto end = newKey ? 0 : out.ranges.back().offset + out.ranges.back().length;
        if (!newKey && p.source > end && gaps.Take(end, p.source)) {
            out.extraBytes += p.source - end;
            ++out.savedIntervals;
        } else if (newKey || p.source > end) {
            if (++count > out.rangesPerKey) {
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
    out.times.merge = out.times.Now() - sorted;
    return true;
}

// One contiguous source row maps to one destination span. Preserve physical block
// stride even when the view of the final block omits trailing padding.
inline bool LinearRows(const Selection &selection, const std::vector<uint64_t> &lengths,
                       const std::vector<Slice> &slices, const Layout &src, const Layout &dst,
                       uint64_t bound, Plan &out)
{
    const uint64_t width = src.segments.front()[2];
    if (bound > INT64_MAX) {
        throw std::invalid_argument("Native destination too large");
    }
    for (const auto &[key, offset] : slices) {
        if (key >= lengths.size() || offset > lengths[key] || src.bytes > lengths[key] - offset || offset % src.bytes) {
            throw std::invalid_argument("Invalid linear slice");
        }
    }
    out.linearPlan = true;
    const bool contiguous = dst.bytes == dst.rows * width;
    const bool mask = UsePageMasks(selection.items.size(), lengths, src.bytes);
    std::vector<PackedPiece> pieces;
    if (!mask) {
        pieces.reserve(selection.items.size());
    }
    const auto blocks = bound / dst.bytes;
    const auto capacity = blocks * dst.rows + std::min(dst.rows, (bound % dst.bytes) / width);
    for (const auto &item : selection.items) {
        if (item.page >= slices.size() || item.row >= 64 || item.target >= capacity) {
            throw std::invalid_argument("Invalid linear address");
        }
        const auto destination = contiguous ? item.target * width
                                            : (item.target / dst.rows) * dst.bytes + (item.target % dst.rows) * width;
        if (!mask) {
            const auto &[key, offset] = slices[item.page];
            pieces.emplace_back(key, offset + item.row * width, out.spans.size());
        }
        out.spans.push_back({ 0, static_cast<int64_t>(destination), static_cast<int64_t>(width) });
    }
    if (mask) {
        return MaskedJoined(selection, slices.data(), capacity, out, width);
    }
    auto started = out.times.Now();
    if (!std::is_sorted(pieces.begin(), pieces.end()) && SortPieces(pieces, width, lengths.size(), true)) {
        out.rowSortStride = static_cast<uint16_t>(width);
    }
    const auto sorted = out.times.Now();
    out.times.sort = sorted - started;
    JoinedMerge merge(width);
    for (const auto &piece : pieces) {
        const auto p = piece.Unpack();
        if (!merge.Append(out, p.key, p.source)) {
            return false;
        }
        out.spans[p.index][0] = static_cast<int64_t>(out.size - width);
    }
    out.times.merge = out.times.Now() - sorted;
    out.copied = selection.items.size() * width;
    return true;
}

template <typename T>
inline std::shared_ptr<Plan> BuildSorted(const Selection &selection, const std::vector<uint64_t> &lengths,
                                         const std::vector<Slice> &slices, const Layout &src, const Layout &dst,
                                         const std::vector<uint64_t> &bounds, const RowPolicy &policy = {})
{
    auto result = std::make_shared<Plan>();
    result->times = policy.times;
    result->rangesPerKey = policy.directRanges ? MAX_SPANS : WIRE_RANGES_PER_KEY;
    std::vector<T> pieces;
    const size_t count = bounds.size() * selection.items.size() * src.segments.size();
    result->sizes.resize(lengths.size());
    result->spans.reserve(count);
    const bool joined = IsInterleavedC4(src);
    const bool pair = dst.rows == 1 && dst.segments.size() == 2 && dst.segments[0][0] == 0
                      && dst.segments[1][0] == dst.segments[0][2]
                      && dst.segments[0][2] + dst.segments[1][2] == dst.bytes;
    result->ranges.reserve(joined ? count / 2 : count);
    if (std::is_same_v<T, PackedPiece> && bounds.size() == 1 && src.rows == 64 && src.segments.size() == 1
        && LinearPlanEnabled() && FastRowsEnabled() && DensePlanEnabled()) {
        const auto width = src.segments[0][2];
        if (src.bytes == width * 64 && src.segments[0] == Segment{ 0, width, width }
            && dst.segments[0] == src.segments[0] && count <= MAX_BYTES / width) {
            if (!LinearRows(selection, lengths, slices, src, dst, bounds.front(), *result)) {
                return nullptr;
            }
            if (std::find(result->sizes.begin(), result->sizes.end(), 0) != result->sizes.end()) {
                throw std::invalid_argument("Unused native parent");
            }
            return result;
        }
    }
    const bool direct = std::is_same_v<T, PackedPiece> && joined && pair && bounds.size() == 1
                        && DensePlanEnabled() && FastRowsEnabled() && !policy.gapBytes && !C4PlanesEnabled();
    if (!direct) {
        pieces.reserve(joined ? count / 2 : count);
    }
    for (size_t layer = 0; layer < bounds.size(); ++layer) {
        if (bounds[layer] > INT64_MAX) {
            throw std::invalid_argument("Native destination too large");
        }
        const auto bound = bounds[layer];
        const auto lastBlock = bound / dst.bytes;
        if (joined && pair && DensePlanEnabled()) {
            const auto bytes = src.bytes;
            const auto stride = src.segments[0][1];
            const auto *pages = slices.data() + layer * selection.pages.size();
            for (size_t i = 0; i < selection.pages.size(); ++i) {
                const auto &[key, base] = pages[i];
                if (key >= lengths.size() || base > lengths[key] || bytes > lengths[key] - base || base % bytes) {
                    throw std::invalid_argument("Invalid interleaved slice");
                }
            }
            if (direct) {
                if (OrderedRows(selection, pages, lastBlock)) {
                    if (!DirectJoined(selection, pages, stride, *result)) {
                        return nullptr;
                    }
                    break;
                }
                // Keep masks and prefix offsets within 48 KiB. Sparse wide batches prefer radix sort.
                if (stride == 584 && UsePageMasks(selection.items.size(), lengths, bytes)) {
                    if (!MaskedJoined(selection, pages, lastBlock, *result)) {
                        return nullptr;
                    }
                    break;
                }
                pieces.reserve(count / 2);
            }
            for (const auto &row : selection.items) {
                if (row.page >= selection.pages.size() || row.row >= 64 || row.target >= lastBlock) {
                    throw std::invalid_argument("Invalid interleaved row");
                }
                const auto &[key, base] = pages[row.page];
                const auto dest = static_cast<int64_t>(row.target * 584);
                pieces.emplace_back(T{ key, base + row.row * stride, result->spans.size() });
                result->spans.push_back({ 0, dest, 576 });
                result->spans.push_back({ 0, dest + 576, 8 });
            }
            result->copied += selection.items.size() * 584;
            continue;
        }
        for (const auto &row : selection.items) {
            const auto block = pair ? row.target : row.target / dst.rows;
            if (row.page >= selection.pages.size() || row.row >= src.rows || block > lastBlock) {
                throw std::invalid_argument("Invalid native row selection");
            }
            const auto start = block * dst.bytes;
            const auto &[key, base] = slices[layer * selection.pages.size() + row.page];
            if (key >= lengths.size() || base > lengths[key] || src.bytes > lengths[key] - base || base % src.bytes) {
                throw std::invalid_argument("Invalid native page slice");
            }
            if (pair) {
                if (block == lastBlock) {
                    throw std::invalid_argument("Native row exceeds buffer");
                }
                const auto &[a, strideA, bytesA] = src.segments[0];
                const auto &[b, strideB, bytesB] = src.segments[1];
                const auto index = result->spans.size();
                pieces.push_back({ key, base + a + row.row * strideA, index });
                if (!joined) {
                    pieces.push_back({ key, base + b + row.row * strideB, index + 1 });
                }
                result->spans.push_back({ 0, static_cast<int64_t>(start), static_cast<int64_t>(bytesA) });
                result->spans.push_back({ 0, static_cast<int64_t>(start + bytesA), static_cast<int64_t>(bytesB) });
                result->copied += dst.bytes;
                continue;
            }
            const auto position = row.target % dst.rows;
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
    const bool tight = joined && src.segments[0][1] == 584;
    if (!result->directJoined && !result->maskedJoined
        && !Compact(pieces, *result, joined ? src.segments[0][1] : 0, tight ? policy : RowPolicy{})) {
        return nullptr;
    }
    if (std::find(result->sizes.begin(), result->sizes.end(), 0) != result->sizes.end()) {
        throw std::invalid_argument("Unused native parent");
    }
    if (tight && C4PlanesEnabled()) {
        ScatterC4(pieces, *result);
    }
    return result;
}

inline std::shared_ptr<Plan> Build(const Selection &selection, const std::vector<uint64_t> &lengths,
                                   const std::vector<Slice> &slices, const Layout &src, const Layout &dst,
                                   const std::vector<uint64_t> &bounds, const RowPolicy &policy = {})
{
    if (lengths.empty() || selection.pages.empty() || selection.items.empty() || !src.bytes
        || selection.pageRows != src.rows || src.segments.empty() || src.segments.size() != dst.segments.size()
        || bounds.empty() || slices.size() % selection.pages.size()
        || slices.size() / selection.pages.size() != bounds.size()) {
        throw std::invalid_argument("Inconsistent native row plan");
    }
    const size_t sourcesPerRow = IsInterleavedC4(src) ? 1 : src.segments.size();
    if (bounds.size() > MAX_SPANS / selection.items.size() / sourcesPerRow) {
        return nullptr;
    }
    src.Validate();
    dst.Validate();
    for (size_t i = 0; i < src.segments.size(); ++i) {
        if (src.segments[i][2] != dst.segments[i][2]) {
            throw std::invalid_argument("Incompatible native segments");
        }
    }
    const size_t destinationSpans = bounds.size() * selection.items.size() * src.segments.size();
    if (destinationSpans <= (1U << PackedPiece::BITS) && lengths.size() <= MAX_SPANS
        && std::all_of(lengths.begin(), lengths.end(), [](uint64_t n) {
            return n <= PackedPiece::LIMIT;
        })) {
        return BuildSorted<PackedPiece>(selection, lengths, slices, src, dst, bounds, policy);
    }
    return BuildSorted<Piece>(selection, lengths, slices, src, dst, bounds, policy);
}
}  // namespace datasystem::native_rows
#endif
