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
inline bool PhysicalIndexEnabled()
{
    static const bool enabled = [] {
        const auto *setting = std::getenv("DS_NATIVE_READ_PHYSICAL_INDEX");
        const auto *concurrency = std::getenv("DS_NATIVE_READ_CONCURRENCY");
        return setting && std::string_view(setting) == "1" && (!concurrency || std::string_view(concurrency) == "1")
               && FastRowsEnabled() && CompactPlanEnabled();
    }();
    return enabled;
}

inline size_t PlannerThreads()
{
    static const size_t threads = [] {
        const char *setting = std::getenv("DS_NATIVE_READ_PLAN_THREADS");
        if (!setting) {
            return size_t{ 1 };
        }
        const auto text = std::string_view(setting);
        if (text.size() != 1 || text.front() < '1' || text.front() > '8') {
            throw std::invalid_argument("Expected DS_NATIVE_READ_PLAN_THREADS=1..8");
        }
        return static_cast<size_t>(text.front() - '0');
    }();
    return threads;
}

using RowJobs = bool (*)(size_t, const std::function<void(size_t)> &);

struct Domain {
    explicit Domain(bool client = false, RowJobs run = nullptr) : clientIndex(client), runJobs(run) {}
    const bool clientIndex;
    const RowJobs runJobs;
    size_t Jobs(size_t count) const
    {
        return runJobs && count >= 2048 ? std::min(PlannerThreads(), count / 1024) : 1;
    }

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

struct Grant : ParentName {
    Grant(std::shared_ptr<Scope> owner, std::string name, uint64_t bytes, uint64_t stride)
        : ParentName(std::move(name)), scope(std::move(owner)), size(bytes), pageBytes(stride)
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
    const uint64_t size;
    const uint64_t pageBytes;
    std::bitset<1024> live;
    size_t active = 0;
    uint16_t lastOrdinal = 0;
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

    Table(const Table &) = delete;
    Table &operator=(const Table &) = delete;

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
        const auto id = page / WIDTH;
        auto &chunk = chunks_[id];
        chunk.Put(page % WIDTH, { grant, offset, mask });
        if (domain->clientIndex && id < MAX_DIRECT && id <= 2 * chunks_.size()) {
            if (id >= direct_.size()) {
                direct_.resize(id + 1);
            }
            direct_[id] = &chunk;
        }
    }

    void Erase(uint64_t page)
    {
        std::lock_guard<std::mutex> lock(domain->mutex);
        auto it = chunks_.find(page / WIDTH);
        if (it != chunks_.end() && it->second.Erase(page % WIDTH)) {
            if (it->first < direct_.size()) {
                direct_[it->first] = nullptr;
            }
            chunks_.erase(it);
        }
    }

    void Clear()
    {
        decltype(chunks_) old;
        std::lock_guard<std::mutex> lock(domain->mutex);
        old.swap(chunks_);
        decltype(direct_){}.swap(direct_);
    }

    const Entry *FindLocked(uint64_t page, uint64_t &offset) const
    {
        const auto id = page / WIDTH;
        const auto slot = page % WIDTH;
        const Chunk *found = id < direct_.size() ? direct_[id] : nullptr;
        if (!found) {
            const auto it = chunks_.find(id);
            if (it == chunks_.end()) {
                return nullptr;
            }
            found = &it->second;
        }
        const auto &chunk = *found;
        if (!(chunk.present & (uint64_t{ 1 } << slot))) {
            return nullptr;
        }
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
        size_t bytes = direct_.capacity() * sizeof(const Chunk *);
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
    static constexpr size_t MAX_DIRECT = 4096;
    std::unordered_map<uint64_t, Chunk> chunks_;
    std::vector<const Chunk *> direct_;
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

    struct Resolved {
        const Entry *entry = nullptr;
        uint64_t offset = 0;
    };

    static bool Live(const Grant &grant, uint64_t bytes, uint64_t offset)
    {
        return grant.pageBytes == bytes && !grant.retired && !grant.scope->closed && grant.live.test(offset / bytes);
    }

    // The caller holds the domain mutex through the join. Helpers only read the tables
    // and live bits. The caller alone updates ordinals and pins grants before unlocking.
    void ReadPages(const Selection &sel, const Tables::value_type &tables, size_t first, size_t end,
                   uint64_t bytes, std::vector<Resolved> &out) const
    {
        const Table *table = nullptr;
        uint64_t owner = 0;
        for (size_t i = first; i < end; ++i) {
            const auto &[slot, page, mask, highest] = sel.pages[i];
            if (!table || slot != owner) {
                const auto it = tables.find(slot);
                if (it == tables.end() || !it->second || it->second->domain != domain
                    || it->second->pageRows != sel.pageRows) {
                    return;
                }
                table = it->second.get();
                owner = slot;
            }
            const auto *entry = table->FindLocked(page, out[i].offset);
            if (!entry || !mask || (mask & ~entry->mask)
                || (entry->grant && !Live(*entry->grant, bytes, out[i].offset))) {
                return;
            }
            out[i].entry = entry;
        }
    }

    bool Snapshot(const Selection &sel, const Tables &layers, uint64_t bytes, std::vector<size_t> &local,
                  std::vector<Slice> &slices, RowPolicy &policy)
    {
        if (sel.pages.empty() || layers.size() > MAX_SPANS / sel.pages.size()) {
            return false;
        }
        const bool hinted = domain->clientIndex;
        std::optional<Ordinals> unique;
        if (!hinted) {
            unique.emplace(layers.size() * sel.pages.size());
        }
        grants.reserve(std::min<size_t>(64, layers.size() * sel.pages.size()));
        const auto jobs = layers.size() == 1 ? domain->Jobs(sel.pages.size()) : 1;
        std::vector<Resolved> resolved(jobs > 1 ? sel.pages.size() : 0);
        const auto start = policy.times.Now();
        std::lock_guard<std::mutex> lock(domain->mutex);
        policy.times.lockWait = policy.times.Now() - start;
        if (jobs > 1 && domain->runJobs(jobs, [&](size_t part) {
            ReadPages(sel, layers.front(), resolved.size() * part / jobs, resolved.size() * (part + 1) / jobs,
                      bytes, resolved);
        })) {
            parallelShards = jobs;
        }
        for (size_t layer = 0; layer < layers.size(); ++layer) {
            const Table *table = nullptr;
            uint64_t owner = 0;
            size_t next = 0;
            for (size_t i = 0; i < sel.pages.size(); ++i) {
                const auto &[slot, page, mask, highest] = sel.pages[i];
                if (!parallelShards && (!table || slot != owner)) {
                    auto it = layers[layer].find(slot);
                    if (it == layers[layer].end() || !it->second || it->second->domain != domain
                        || it->second->pageRows != sel.pageRows) {
                        return false;
                    }
                    owner = slot;
                    table = it->second.get();
                }
                uint64_t offset = parallelShards ? resolved[i].offset : 0;
                const auto *entry = parallelShards ? resolved[i].entry : table->FindLocked(page, offset);
                if (!entry || (!parallelShards && (!mask || (mask & ~entry->mask)))) {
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
                if (!g || (!parallelShards && !Live(*g, bytes, offset))) {
                    return false;
                }
                auto &id = hinted ? g->lastOrdinal : unique->Find(reinterpret_cast<uintptr_t>(g.get()), [&](size_t j) {
                    return grants[j] == g;
                });
                if (!id || (hinted && (id > grants.size() || grants[id - 1] != g))) {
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
    size_t parallelShards = 0;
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
                          std::vector<std::string> &keys, std::vector<uint64_t> &lengths,
                          ParentNames *borrowed = nullptr)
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
        auto &id = parents.Find(g->keyHash, [&](size_t j) {
            return borrowed ? (*borrowed)[j]->keyHash == g->keyHash && (*borrowed)[j]->key == g->key
                            : keys[j] == g->key;
        });
        if (!id) {
            if (borrowed) {
                borrowed->push_back(g);
            } else {
                keys.push_back(g->key);
            }
            lengths.push_back(g->size);
            id = static_cast<uint16_t>(lengths.size());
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
    const bool fast = FastRowsEnabled();
    const bool borrow = fast && domain->clientIndex && CompactPlanEnabled();
    ParentNames parents;
    if (borrow) {
        parents.reserve(out->grants.size());
    } else {
        keys.reserve(out->grants.size());
    }
    out->scopes = fast ? FlatParents(out->grants, slices, keys, lengths, borrow ? &parents : nullptr)
                       : MapParents(out->grants, slices, keys, lengths);
    const auto &selected = remote ? *remote : sel;
    const auto deduped = times.Now();
    times.dedup = deduped - snapped;
    out->plan = Build(selected, lengths, slices, src, dst, bounds, policy);
    if (!out->plan) {
        return nullptr;
    }
    out->plan->times.build = times.Now() - deduped;
    out->plan->parents = std::move(parents);
    out->plan->keys = std::move(keys);
    out->pages = slices.size();
    out->count = selected.items.size();
    out->plan->parallelShards = out->parallelShards;
    out->plan->fastIndexed = fast;
    return out;
}
}  // namespace datasystem::native_rows
#endif
