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

#ifndef DATASYSTEM_NATIVE_ROW_INDEX_H
#define DATASYSTEM_NATIVE_ROW_INDEX_H

#include <bitset>
#include <functional>
#include <mutex>
#include <string_view>
#include <unordered_set>

#include "datasystem/common/object_cache/native_row_plan.h"

namespace datasystem::native_rows {
struct Domain {
    std::mutex mutex;
};

struct Scope {
    explicit Scope(std::shared_ptr<Domain> owner) : domain(std::move(owner)) {}

    bool Close()
    {
        std::lock_guard<std::mutex> lock(domain->mutex);
        if (active) {
            return false;
        }
        closed = true;
        return true;
    }

    const std::shared_ptr<Domain> domain;
    size_t active = 0;
    bool closed = false;
};

struct Grant {
    Grant(std::shared_ptr<Scope> owner, std::string name, uint64_t bytes, uint64_t stride)
        : scope(std::move(owner)), key(std::move(name)), size(bytes), pageBytes(stride)
    {
        if (key.empty() || !pageBytes || !size || size % pageBytes || size / pageBytes > live.size()) {
            throw std::invalid_argument("Invalid native extent geometry");
        }
    }

    size_t Slot(uint64_t offset) const
    {
        if (offset >= size || offset % pageBytes) {
            throw std::invalid_argument("Invalid native slice offset");
        }
        return offset / pageBytes;
    }

    void Revoke(uint64_t offset)
    {
        std::lock_guard<std::mutex> lock(scope->domain->mutex);
        live.reset(Slot(offset));
    }

    bool Retire()
    {
        std::lock_guard<std::mutex> lock(scope->domain->mutex);
        if (active) {
            return false;
        }
        retired = true;
        return true;
    }

    const std::shared_ptr<Scope> scope;
    const std::string key;
    const size_t keyHash = FastRowsEnabled() ? std::hash<std::string_view>{}(key) : 0;
    const uint64_t size;
    const uint64_t pageBytes;
    std::bitset<1024> live;
    size_t active = 0;
    bool retired = false;
};

struct Entry {
    std::shared_ptr<Grant> grant;
    uint64_t offset = 0;
    uint64_t mask = 0;
};

class Table {
public:
    Table(std::shared_ptr<Domain> owner, uint64_t rows) : domain(std::move(owner)), pageRows(rows)
    {
        if (!rows || rows > 64) {
            throw std::invalid_argument("Native index requires 1..64 rows per page");
        }
    }

    void Set(uint64_t page, const std::shared_ptr<Grant> &grant, uint64_t offset, uint64_t mask)
    {
        std::lock_guard<std::mutex> lock(domain->mutex);
        if (!mask || (pageRows < 64 && (mask >> pageRows)) || (!grant && offset)) {
            throw std::invalid_argument("Invalid native page entry");
        }
        if (grant) {
            if (grant->scope->domain != domain || grant->scope->closed || grant->retired) {
                throw std::invalid_argument("Invalid native row authority");
            }
            grant->live.set(grant->Slot(offset));
        }
        chunks_[page / WIDTH].Put(page % WIDTH, { grant, offset, mask });
    }

    void Erase(uint64_t page)
    {
        std::lock_guard<std::mutex> lock(domain->mutex);
        auto it = chunks_.find(page / WIDTH);
        if (it != chunks_.end() && it->second.Erase(page % WIDTH)) {
            chunks_.erase(it);
        }
    }

    void Clear()
    {
        decltype(chunks_) old;
        std::lock_guard<std::mutex> lock(domain->mutex);
        old.swap(chunks_);
    }

    const Entry *FindLocked(uint64_t page, uint64_t &offset) const
    {
        auto it = chunks_.find(page / WIDTH);
        const auto slot = page % WIDTH;
        if (it == chunks_.end() || !(it->second.present & (uint64_t{ 1 } << slot))) {
            return nullptr;
        }
        const auto &chunk = it->second;
        if (chunk.dense) {
            const auto &entry = (*chunk.dense)[slot];
            offset = entry.offset;
            return &entry;
        }
        offset = chunk.Offset(slot);
        return &chunk.base;
    }

    size_t StorageBytes() const
    {
        std::lock_guard<std::mutex> lock(domain->mutex);
        size_t bytes = 0;
        for (const auto &[id, chunk] : chunks_) {
            bytes += sizeof(Chunk) + (chunk.dense ? sizeof(*chunk.dense) : 0);
        }
        return bytes;
    }

    const std::shared_ptr<Domain> domain;
    const uint64_t pageRows;

private:
    static constexpr size_t WIDTH = 64;
    struct Chunk {
        // A sequential extent needs one base and a presence bitmap. Only scattered chunks expand.
        Entry base;
        uint64_t anchor = 0;
        uint64_t present = 0;
        std::unique_ptr<std::array<Entry, WIDTH>> dense;

        uint64_t Offset(uint64_t slot) const
        {
            return base.grant ? base.offset + (slot - anchor) * base.grant->pageBytes : 0;
        }

        Entry Get(uint64_t slot) const
        {
            if (!(present & (uint64_t{ 1 } << slot))) {
                return {};
            }
            return dense ? (*dense)[slot] : Entry{ base.grant, Offset(slot), base.mask };
        }

        void Put(uint64_t slot, const Entry &entry)
        {
            const auto bit = uint64_t{ 1 } << slot;
            if (!(present & ~bit)) {
                base = entry;
                anchor = slot;
                dense.reset();
            } else if (!dense && (base.grant != entry.grant || base.mask != entry.mask
                                  || Offset(slot) != entry.offset)) {
                auto expanded = std::make_unique<std::array<Entry, WIDTH>>();
                for (size_t i = 0; i < WIDTH; ++i) {
                    (*expanded)[i] = Get(i);
                }
                dense = std::move(expanded);
                base = {};
            }
            if (dense) {
                (*dense)[slot] = entry;
            }
            present |= bit;
        }

        bool Erase(uint64_t slot)
        {
            present &= ~(uint64_t{ 1 } << slot);
            if (dense) {
                (*dense)[slot] = {};
            }
            return !present;
        }
    };
    std::unordered_map<uint64_t, Chunk> chunks_;
};

using Tables = std::vector<std::unordered_map<uint64_t, std::shared_ptr<Table>>>;
using Tail = std::tuple<uint64_t, uint64_t, LocalRows::value_type>;

struct Indexed {
    explicit Indexed(std::shared_ptr<Domain> owner) : domain(std::move(owner)) {}
    Indexed(const Indexed &) = delete;
    Indexed &operator=(const Indexed &) = delete;

    ~Indexed()
    {
        Release();
    }

    void Release()
    {
        std::lock_guard<std::mutex> lock(domain->mutex);
        if (pinned) {
            for (auto &grant : grants) {
                --grant->active;
                --grant->scope->active;
            }
            pinned = false;
        }
    }

    bool Snapshot(const Selection &sel, const Tables &layers, uint64_t bytes, std::vector<size_t> &local,
                  std::vector<Slice> &slices, RowPolicy &policy)
    {
        if (sel.pages.empty() || layers.size() > MAX_SPANS / sel.pages.size()) {
            return false;
        }
        Ordinals unique(layers.size() * sel.pages.size());
        grants.reserve(std::min<size_t>(64, layers.size() * sel.pages.size()));
        const auto start = policy.times.Now();
        std::lock_guard<std::mutex> lock(domain->mutex);
        policy.times.lockWait = policy.times.Now() - start;
        for (size_t layer = 0; layer < layers.size(); ++layer) {
            const Table *table = nullptr;
            uint64_t owner = 0;
            size_t next = 0;
            for (size_t i = 0; i < sel.pages.size(); ++i) {
                const auto &[slot, page, mask, highest] = sel.pages[i];
                if (!table || slot != owner) {
                    auto it = layers[layer].find(slot);
                    if (it == layers[layer].end() || !it->second || it->second->domain != domain
                        || it->second->pageRows != sel.pageRows) {
                        return false;
                    }
                    owner = slot;
                    table = it->second.get();
                }
                uint64_t offset = 0;
                const auto *entry = table->FindLocked(page, offset);
                if (!entry || !mask || (mask & ~entry->mask)) {
                    return false;
                }
                if (entry->mask != UINT64_MAX) {
                    policy.gapBytes = 0;
                }
                const auto &g = entry->grant;
                if (!layer && !g) {
                    local.push_back(i);
                }
                if (next < local.size() && local[next] == i) {
                    if (g) {
                        return false;
                    }
                    ++next;
                    continue;
                }
                if (!g || g->pageBytes != bytes || g->retired || g->scope->closed
                    || !g->live.test(offset / bytes)) {
                    return false;
                }
                auto &id = unique.Find(reinterpret_cast<uintptr_t>(g.get()), [&](size_t j) {
                    return grants[j] == g;
                });
                if (!id) {
                    grants.push_back(g);
                    id = static_cast<uint16_t>(grants.size());
                }
                slices.push_back({ static_cast<uint64_t>(id - 1), offset });
            }
        }
        if (slices.empty()) {
            return false;
        }
        for (auto &grant : grants) {
            ++grant->active;
            ++grant->scope->active;
        }
        pinned = true;
        return true;
    }

    const std::shared_ptr<Domain> domain;
    std::shared_ptr<Plan> plan;
    std::vector<std::shared_ptr<Grant>> grants;
    std::vector<Tail> tails;
    size_t pages = 0;
    size_t count = 0;
    size_t scopes = 0;
    bool pinned = false;
};

inline size_t MapParents(const std::vector<std::shared_ptr<Grant>> &grants, std::vector<Slice> &slices,
                         std::vector<std::string> &keys, std::vector<uint64_t> &lengths)
{
    std::unordered_set<Scope *> scopes;
    std::unordered_map<std::string_view, size_t> parents;
    parents.reserve(grants.size());
    std::vector<size_t> ids;
    ids.reserve(grants.size());
    for (const auto &g : grants) {
        scopes.insert(g->scope.get());
        auto [it, fresh] = parents.emplace(g->key, parents.size());
        if (fresh) {
            keys.push_back(g->key);
            lengths.push_back(g->size);
        } else if (lengths[it->second] != g->size) {
            throw std::invalid_argument("Inconsistent native parent length");
        }
        ids.push_back(it->second);
    }
    if (keys.size() != ids.size()) {
        for (auto &slice : slices) {
            slice[0] = ids[slice[0]];
        }
    }
    return scopes.size();
}

inline size_t FlatParents(const std::vector<std::shared_ptr<Grant>> &grants, std::vector<Slice> &slices,
                          std::vector<std::string> &keys, std::vector<uint64_t> &lengths)
{
    Ordinals scopes(grants.size()), parents(grants.size());
    std::vector<uint16_t> ids;
    size_t scopeCount = 0;
    for (size_t i = 0; i < grants.size(); ++i) {
        const auto &g = grants[i];
        auto &scopeId = scopes.Find(reinterpret_cast<uintptr_t>(g->scope.get()), [&](size_t j) {
            return grants[j]->scope == g->scope;
        });
        if (!scopeId) {
            scopeId = static_cast<uint16_t>(i + 1);
            ++scopeCount;
        }
        auto &id = parents.Find(g->keyHash, [&](size_t j) { return keys[j] == g->key; });
        if (!id) {
            keys.push_back(g->key);
            lengths.push_back(g->size);
            id = static_cast<uint16_t>(keys.size());
        } else if (lengths[id - 1] != g->size) {
            throw std::invalid_argument("Inconsistent native parent length");
        } else if (ids.empty()) {
            ids.resize(grants.size());
            for (size_t k = 0; k < i; ++k) {
                ids[k] = static_cast<uint16_t>(k);
            }
        }
        if (!ids.empty()) {
            ids[i] = id - 1;
        }
    }
    if (!ids.empty()) {
        for (auto &slice : slices) {
            slice[0] = ids[slice[0]];
        }
    }
    return scopeCount;
}

inline std::shared_ptr<Indexed> Lookup(const std::shared_ptr<Domain> &domain, const Selection &sel,
                                       const Tables &layers, const Layout &src, const Layout &dst,
                                       const std::vector<uint64_t> &bounds, RowPolicy policy = {})
{
    if (!domain || !src.bytes || !src.rows || src.rows != sel.pageRows || layers.empty()
        || layers.size() != bounds.size() || sel.pages.empty() || layers.size() > MAX_SPANS / sel.pages.size()) {
        return nullptr;
    }
    auto &times = policy.times;
    const auto start = times.Now();
    auto out = std::make_shared<Indexed>(domain);
    std::vector<size_t> local;
    std::vector<Slice> slices;
    slices.reserve(sel.pages.size() * layers.size());
    if (!out->Snapshot(sel, layers, src.bytes, local, slices, policy)) {
        return nullptr;
    }
    const auto snapped = times.Now();
    times.snapshot = snapped - start;
    std::shared_ptr<Selection> remote;
    if (!local.empty()) {
        policy.gapBytes = 0;
        auto split = Split(sel, local);
        remote = std::move(split.first);
        for (size_t i = 0; i < local.size(); ++i) {
            const auto &p = sel.pages[local[i]];
            out->tails.emplace_back(std::get<0>(p), std::get<1>(p), std::move(split.second[i]));
        }
    }
    std::vector<uint64_t> lengths;
    std::vector<std::string> keys;
    lengths.reserve(out->grants.size());
    keys.reserve(out->grants.size());
    const bool fast = FastRowsEnabled();
    out->scopes = fast ? FlatParents(out->grants, slices, keys, lengths)
                       : MapParents(out->grants, slices, keys, lengths);
    const auto &selected = remote ? *remote : sel;
    const auto deduped = times.Now();
    times.dedup = deduped - snapped;
    out->plan = Build(selected, lengths, slices, src, dst, bounds, policy);
    if (!out->plan) {
        return nullptr;
    }
    out->plan->times.build = times.Now() - deduped;
    out->plan->keys = std::move(keys);
    out->pages = slices.size();
    out->count = selected.items.size();
    out->plan->fastIndexed = fast;
    return out;
}
}  // namespace datasystem::native_rows
#endif
