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

#include <atomic>
#include <bitset>
#include <functional>
#include <mutex>
#include <new>
#include <shared_mutex>
#include <string_view>
#include <unordered_set>

#include "datasystem/common/object_cache/native_row_plan.h"

namespace datasystem::native_rows {
inline bool PhysicalIndexEnabled()
{
    static const bool enabled = [] {
        const auto *setting = std::getenv("DS_NATIVE_READ_PHYSICAL_INDEX");
        return setting && std::string_view(setting) == "1" && FastRowsEnabled() && CompactPlanEnabled();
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
    static bool Enabled(const char *name, bool fallback = false)
    {
        const auto *value = std::getenv(name);
        return value ? std::string_view(value) == "1" : fallback;
    }

    explicit Domain(bool client = false, RowJobs run = nullptr,
                    bool compact = Enabled("DS_NATIVE_READ_COMPACT_CHUNKS"),
                    bool batch = Enabled("DS_NATIVE_READ_BATCH_SCOPE"),
                    bool shared = Enabled("DS_NATIVE_READ_SHARED_SNAPSHOT"),
                    std::optional<bool> wide = std::nullopt,
                    bool sparse = Enabled("DS_NATIVE_READ_SPARSE_TAIL"))
        : clientIndex(client), runJobs(run), compactChunks(client && compact), batchScope(client && batch),
          sharedSnapshot(client && shared),
          wideDirectory(client && wide.value_or(Enabled("DS_NATIVE_READ_WIDE_DIRECTORY", compact))),
          sparseTail(compactChunks && sparse),
          directRanges(client && Enabled("DS_NATIVE_READ_CLIENT_RANGES", true))
    {
    }
    const bool clientIndex;
    const RowJobs runJobs;
    const bool compactChunks;
    const bool batchScope;
    const bool sharedSnapshot;
    const bool wideDirectory;
    const bool sparseTail;
    const bool directRanges;
    size_t Jobs(size_t count) const
    {
        return runJobs && count >= 2048 ? std::min(PlannerThreads(), count / 1024) : 1;
    }

    // Writers take the table gate before the pin mutex. Release needs only the pin mutex.
    struct Update {
        explicit Update(Domain &d) : gate(d.tableGate, std::defer_lock), pins(d.mutex, std::defer_lock)
        {
            if (d.sharedSnapshot) {
                gate.lock();
            }
            pins.lock();
        }

        std::unique_lock<std::shared_mutex> gate;
        std::unique_lock<std::mutex> pins;
    };

    std::shared_mutex tableGate;
    std::mutex mutex;
};

struct Scope {
    explicit Scope(std::shared_ptr<Domain> owner) : domain(std::move(owner)) {}

    bool Close()
    {
        Domain::Update lock(*domain);
        if (active) {
            return false;
        }
        closed = true;
        return true;
    }

    const std::shared_ptr<Domain> domain;
    size_t active = 0;
    uint16_t lastOrdinal = 0;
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
        Domain::Update lock(*scope->domain);
        live.reset(Slot(offset));
    }

    bool Retire()
    {
        Domain::Update lock(*scope->domain);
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

    uint64_t Revision() const noexcept
    {
        return revision_.load(std::memory_order_acquire);
    }

    void Set(uint64_t page, const std::shared_ptr<Grant> &grant, uint64_t offset, uint64_t mask)
    {
        Domain::Update lock(*domain);
        if (!mask || (pageRows < 64 && (mask >> pageRows)) || (!grant && offset)) {
            throw std::invalid_argument("Invalid native page entry");
        }
        size_t grantSlot = 0;
        if (grant) {
            if (grant->scope->domain != domain || grant->scope->closed || grant->retired) {
                throw std::invalid_argument("Invalid native row authority");
            }
            grantSlot = grant->Slot(offset);
        }
        PublishOnExit change{ *this };
        PutLocked(page, grant, offset, mask, grantSlot);
    }

    // Initial publication only. The caller owns the logical table and discards this index on allocation failure.
    void InstallSlices(const std::shared_ptr<Grant> &grant, const std::vector<uint64_t> &pages,
                       const std::vector<uint64_t> &offsets, const std::vector<uint64_t> &masks)
    {
        if (!grant || pages.empty() || pages.size() > grant->live.size() || pages.size() != offsets.size()
            || pages.size() != masks.size() || grant->scope->domain != domain) {
            throw std::invalid_argument("Invalid native history batch");
        }
        const bool ordered = std::is_sorted(pages.begin(), pages.end(), std::less<uint64_t>());
        if ((ordered && std::adjacent_find(pages.begin(), pages.end()) != pages.end())
            || (!ordered && std::unordered_set<uint64_t>(pages.begin(), pages.end()).size() != pages.size())) {
            throw std::invalid_argument("Duplicate native history page");
        }
        for (size_t i = 0; i < pages.size(); ++i) {
            grant->Slot(offsets[i]);
            if (!masks[i] || (pageRows < 64 && (masks[i] >> pageRows))) {
                throw std::invalid_argument("Invalid native history mask");
            }
        }
        Domain::Update lock(*domain);
        if (grant->scope->closed || grant->retired) {
            throw std::invalid_argument("Invalid native history authority");
        }
        uint64_t offset;
        for (auto page : pages) {
            if (FindLocked(page, offset)) {
                throw std::invalid_argument("Native history page already installed");
            }
        }
        PublishOnExit change{ *this };
        for (size_t i = 0; i < pages.size(); ++i) {
            PutLocked(pages[i], grant, offsets[i], masks[i], offsets[i] / grant->pageBytes);
        }
    }

    // Only existing private entries may grow. A compact run can share one mask across slots.
    bool AppendLocal(const std::vector<uint64_t> &pages, const std::vector<uint64_t> &masks)
    {
        if (pages.empty() || pages.size() != masks.size() || pages.size() > MAX_SPANS) {
            throw std::invalid_argument("Invalid native local append batch");
        }
        struct Pending {
            uint64_t missing;
            uint64_t mask;
        };
        std::unordered_map<Entry *, Pending> changes;
        changes.reserve(pages.size());
        Domain::Update lock(*domain);
        for (size_t i = 0; i < pages.size(); ++i) {
            const auto id = pages[i] / WIDTH;
            const auto slot = pages[i] % WIDTH;
            auto *chunk = id < direct_.size() ? direct_[id] : nullptr;
            if (!chunk) {
                auto it = chunks_.find(id);
                if (it == chunks_.end()) {
                    return false;
                }
                chunk = &it->second;
            }
            const auto bit = uint64_t{ 1 } << slot;
            uint64_t slots;
            Entry *entry = chunk->LocalRun(bit, slot, slots);
            if (!entry || entry->grant || (pageRows < 64 && (masks[i] >> pageRows))) {
                return false;
            }
            const auto added = masks[i] ^ entry->mask;
            if (!added || (added & (added - 1)) || (added & entry->mask)) {
                return false;
            }
            auto &pending = changes.try_emplace(entry, Pending{ slots, masks[i] }).first->second;
            if (pending.mask != masks[i] || !(pending.missing & bit)) {
                return false;
            }
            pending.missing &= ~bit;
        }
        for (const auto &change : changes) {
            if (change.second.missing) {
                return false;
            }
        }
        for (const auto &change : changes) {
            change.first->mask = change.second.mask;
        }
        PublishRevision();
        return true;
    }

    void Erase(uint64_t page)
    {
        Domain::Update lock(*domain);
        auto it = chunks_.find(page / WIDTH);
        const auto slot = page % WIDTH;
        if (it == chunks_.end() || !(it->second.present & (uint64_t{ 1 } << slot))) {
            return;
        }
        if (it->second.Erase(slot, *domain)) {
            if (it->first < direct_.size()) {
                direct_[it->first] = nullptr;
            }
            chunks_.erase(it);
        }
        PublishRevision();
    }

    void Clear()
    {
        decltype(chunks_) old;
        Domain::Update lock(*domain);
        old.swap(chunks_);
        decltype(direct_){}.swap(direct_);
        PublishRevision();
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
        return found->Find(slot, offset);
    }

    size_t DirectLimit() const
    {
        return domain->wideDirectory ? MAX_WIDE_DIRECT : MAX_DIRECT;
    }

    size_t StorageBytes() const
    {
        return Measure().bytes;
    }

    std::unordered_map<std::string, uint64_t> StorageStats() const
    {
        const auto stats = Measure();
        return { { "storage_bytes", stats.bytes }, { "chunks", stats.chunks }, { "dense_chunks", stats.dense },
                 { "two_run_chunks", stats.split }, { "direct_chunks", stats.direct }, { "direct_slots", stats.slots },
                 { "compact_chunks", domain->compactChunks }, { "batch_scope", domain->batchScope },
                 { "client_ranges", domain->directRanges }, { "sparse_tail", domain->sparseTail }, { "tail_chunks", stats.tailChunks },
                 { "tail_entries", stats.tailEntries },
                 { "shared_snapshot", domain->sharedSnapshot }, { "wide_directory", domain->wideDirectory },
                 { "direct_limit", domain->clientIndex ? DirectLimit() : 0 } };
    }

    const std::shared_ptr<Domain> domain;
    const uint64_t pageRows;

private:
    struct PublishOnExit {
        Table &table;
        ~PublishOnExit() { table.PublishRevision(); }
    };

    void PutLocked(uint64_t page, const std::shared_ptr<Grant> &grant, uint64_t offset, uint64_t mask,
                   size_t grantSlot)
    {
        const auto id = page / WIDTH;
        auto &chunk = chunks_[id];
        chunk.Put(page % WIDTH, { grant, offset, mask }, *domain);
        if (grant) {
            grant->live.set(grantSlot);
        }
        if (domain->clientIndex && id < DirectLimit() && id <= 2 * chunks_.size()) {
            if (id >= direct_.size()) {
                direct_.resize(id + 1);
            }
            direct_[id] = &chunk;
        }
    }

    void PublishRevision()
    {
        // Domain::Update serializes writers. A queued reader only needs a change detector.
        revision_.store(revision_.load(std::memory_order_relaxed) + 1, std::memory_order_release);
    }

    static constexpr size_t WIDTH = 64;
    struct Chunk {
        Entry base;
        uint64_t present = 0;
        uint64_t second = 0;
        Entry alternate;
        // Two independent sealed pages can share a chunk with two history runs.
        static constexpr size_t TAIL_SLOTS = 2;
        uint64_t exceptions = 0;
        std::unique_ptr<Entry[]> extra;

        bool Dense() const
        {
            return exceptions == UINT64_MAX;
        }

        size_t TailIndex(uint64_t bit) const
        {
            return (exceptions & (bit - 1)) != 0;
        }

        static uint64_t Delta(const Entry &entry, uint64_t slot)
        {
            return entry.grant ? slot * entry.grant->pageBytes : 0;
        }

        const Entry *Find(uint64_t slot, uint64_t &offset) const
        {
            const auto bit = uint64_t{ 1 } << slot;
            if (!(present & bit)) {
                return nullptr;
            }
            if (exceptions & bit) {
                const auto &entry = extra[Dense() ? slot : TailIndex(bit)];
                offset = entry.offset;
                return &entry;
            }
            const auto &run = second & bit ? alternate : base;
            offset = run.offset + Delta(run, slot);
            return &run;
        }

        Entry *LocalRun(uint64_t bit, size_t slot, uint64_t &slots)
        {
            if (!(present & bit)) {
                return nullptr;
            }
            if (exceptions & bit) {
                slots = bit;
                return &extra[Dense() ? slot : TailIndex(bit)];
            }
            if (second & bit) {
                slots = second;
                return &alternate;
            }
            slots = present & ~second & ~exceptions;
            return &base;
        }

        bool PutRun(uint64_t slot, const Entry &entry, bool compact)
        {
            const auto bit = uint64_t{ 1 } << slot;
            // Unsigned bias is relative to slot zero, even when an extent begins partway through a chunk.
            const uint64_t bias = entry.offset - Delta(entry, slot);
            const auto fits = [&](const Entry &run) {
                return run.grant == entry.grant && run.mask == entry.mask && run.offset == bias;
            };
            const auto primary = present & ~second & ~exceptions & ~bit;
            const auto other = second & ~bit;
            if (fits(base) || (!primary && !(other && fits(alternate)))) {
                if (!primary) {
                    base = { entry.grant, bias, entry.mask };
                }
                if (!other) {
                    alternate = {};
                }
                second = other;
            } else if (compact && (!other || fits(alternate))) {
                if (!other) {
                    alternate = { entry.grant, bias, entry.mask };
                }
                if (!primary) {
                    base = {};
                }
                second = other | bit;
            } else {
                return false;
            }
            present |= bit;
            return true;
        }

        void RemoveTail(uint64_t bit)
        {
            if (!(exceptions & bit)) {
                return;
            }
            const auto at = TailIndex(bit);
            exceptions &= ~bit;
            if (!exceptions) {
                extra.reset();
                return;
            }
            if (!at) {
                extra[0] = std::move(extra[1]);
            }
            extra[1] = {};
        }

        bool PutTail(uint64_t bit, const Entry &entry)
        {
            if (exceptions & bit) {
                extra[TailIndex(bit)] = entry;
                return true;
            }
            if (exceptions & (exceptions - 1)) {
                return false;
            }
            if (!exceptions) {
                extra = std::make_unique<Entry[]>(TAIL_SLOTS);
            } else if (bit < exceptions) {
                extra[1] = std::move(extra[0]);
            }
            exceptions |= bit;
            extra[TailIndex(bit)] = entry;
            second &= ~bit;
            present |= bit;
            return true;
        }

        void Repack(bool sparse)
        {
            Chunk runs;
            uint64_t tails = 0;
            for (auto bits = present; bits; bits &= bits - 1) {
                const auto slot = static_cast<size_t>(__builtin_ctzll(bits));
                if (!runs.PutRun(slot, extra[slot], true)) {
                    if (!sparse || (tails & (tails - 1))) {
                        return;
                    }
                    tails |= uint64_t{ 1 } << slot;
                }
            }
            if (tails) {
                runs.extra.reset(new (std::nothrow) Entry[TAIL_SLOTS]);
                if (!runs.extra) {
                    return;
                }
                runs.exceptions = tails;
                runs.present |= tails;
                for (auto bits = tails; bits; bits &= bits - 1) {
                    const auto slot = static_cast<size_t>(__builtin_ctzll(bits));
                    runs.extra[runs.TailIndex(uint64_t{ 1 } << slot)] = extra[slot];
                }
            }
            *this = std::move(runs);
        }

        void Put(uint64_t slot, const Entry &entry, const Domain &policy)
        {
            const auto bit = uint64_t{ 1 } << slot;
            const bool retry = policy.compactChunks && Dense() && (present & bit);
            if (!Dense()) {
                if (PutRun(slot, entry, policy.compactChunks)) {
                    RemoveTail(bit);
                    return;
                }
                if (policy.sparseTail && PutTail(bit, entry)) {
                    return;
                }
                auto expanded = std::make_unique<Entry[]>(WIDTH);
                for (auto bits = present; bits; bits &= bits - 1) {
                    const auto i = static_cast<size_t>(__builtin_ctzll(bits));
                    uint64_t offset = 0;
                    const auto *prior = Find(i, offset);
                    expanded[i] = { prior->grant, offset, prior->mask };
                }
                extra = std::move(expanded);
                exceptions = UINT64_MAX;
                second = 0;
                base = {};
                alternate = {};
            }
            extra[slot] = entry;
            present |= bit;
            if (retry) {
                Repack(policy.sparseTail);
            }
        }

        bool Erase(uint64_t slot, const Domain &policy)
        {
            const auto bit = uint64_t{ 1 } << slot;
            present &= ~bit;
            if (Dense()) {
                extra[slot] = {};
                if (policy.compactChunks && present) {
                    Repack(policy.sparseTail);
                } else if (present && !(present & (present - 1))) {
                    const auto last = static_cast<size_t>(__builtin_ctzll(present));
                    base = std::move(extra[last]);
                    base.offset -= Delta(base, last);
                    exceptions = 0;
                    extra.reset();
                }
            } else {
                RemoveTail(bit);
                second &= present;
                if (!second) {
                    alternate = {};
                }
                if (second == (present & ~exceptions)) {
                    base = std::move(alternate);
                    alternate = {};
                    second = 0;
                }
                while (exceptions && !second) {
                    const auto next = static_cast<size_t>(__builtin_ctzll(exceptions));
                    (void)PutRun(next, extra[0], true);
                    RemoveTail(uint64_t{ 1 } << next);
                }
            }
            return !present;
        }
    };

    struct Storage {
        size_t bytes = 0;
        size_t chunks = 0;
        size_t dense = 0;
        size_t tailChunks = 0;
        size_t tailEntries = 0;
        size_t split = 0;
        size_t direct = 0;
        size_t slots = 0;
    };

    Storage Measure() const
    {
        std::lock_guard<std::mutex> lock(domain->mutex);
        Storage result;
        result.chunks = chunks_.size();
        result.slots = direct_.size();
        result.bytes = direct_.capacity() * sizeof(const Chunk *);
        for (const auto &[id, chunk] : chunks_) {
            result.bytes += sizeof(Chunk);
            if (chunk.Dense()) {
                ++result.dense;
                result.bytes += WIDTH * sizeof(Entry);
            } else if (chunk.exceptions) {
                ++result.tailChunks;
                result.tailEntries += __builtin_popcountll(chunk.exceptions);
                result.bytes += Chunk::TAIL_SLOTS * sizeof(Entry);
            }
            result.split += chunk.second && chunk.second != chunk.present;
            result.direct += id < direct_.size() && direct_[id] == &chunk;
        }
        return result;
    }

    static constexpr size_t MAX_DIRECT = 4096;
    static constexpr size_t MAX_WIDE_DIRECT = 65536;
    std::atomic<uint64_t> revision_{ 1 };
    std::unordered_map<uint64_t, Chunk> chunks_;
    std::vector<Chunk *> direct_;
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
        if (!pinned.load(std::memory_order_acquire)) {
            return;
        }
        std::lock_guard<std::mutex> lock(domain->mutex);
        if (!pinned.load(std::memory_order_relaxed)) {
            return;
        }
        if (domain->batchScope) {
            for (auto &grant : grants) {
                --grant->active;
            }
            for (auto *scope : pinnedScopes) {
                --scope->active;
            }
        } else {
            for (auto &grant : grants) {
                --grant->active;
                --grant->scope->active;
            }
        }
        pinned.store(false, std::memory_order_release);
    }

    struct Resolved {
        const Entry *entry = nullptr;
        uint64_t offset = 0;
    };

    static bool Live(const Grant &grant, uint64_t bytes, uint64_t offset)
    {
        return grant.pageBytes == bytes && !grant.retired && !grant.scope->closed && grant.live.test(offset / bytes);
    }

    // The table view is stable through the join. Only the caller updates pins.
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
        const bool hinted = domain->clientIndex && !domain->sharedSnapshot;
        std::optional<Ordinals> unique;
        if (!hinted) {
            unique.emplace(layers.size() * sel.pages.size());
        }
        const auto capacity = layers.size() * sel.pages.size();
        grants.reserve(domain->batchScope ? capacity : std::min<size_t>(64, capacity));
        if (domain->batchScope) {
            pinnedScopes.reserve(std::min<size_t>(256, capacity));
        }
        const auto jobs = layers.size() == 1 ? domain->Jobs(sel.pages.size()) : 1;
        std::vector<Resolved> resolved(jobs > 1 ? sel.pages.size() : 0);
        const auto start = policy.times.Now();
        std::shared_lock<std::shared_mutex> view(domain->tableGate, std::defer_lock);
        std::unique_lock<std::mutex> pins(domain->mutex, std::defer_lock);
        if (domain->sharedSnapshot) {
            view.lock();
        } else {
            pins.lock();
        }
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
        if (domain->sharedSnapshot) {
            const auto waiting = policy.times.Now();
            pins.lock();
            policy.times.lockWait += policy.times.Now() - waiting;
        }
        Pin();
        return true;
    }

    void Pin()
    {
        if (domain->batchScope) {
            Scope *previous = nullptr;
            for (const auto &g : grants) {
                auto *scope = g->scope.get();
                if (scope == previous) {
                    continue;
                }
                previous = scope;
                auto &id = scope->lastOrdinal;
                if (!id || id > pinnedScopes.size() || pinnedScopes[id - 1] != scope) {
                    pinnedScopes.push_back(scope);
                    id = static_cast<uint16_t>(pinnedScopes.size());
                }
            }
            for (auto &grant : grants) {
                ++grant->active;
            }
            for (auto *scope : pinnedScopes) {
                ++scope->active;
            }
        } else {
            for (auto &grant : grants) {
                ++grant->active;
                ++grant->scope->active;
            }
        }
        pinned.store(true, std::memory_order_release);
    }

    const std::shared_ptr<Domain> domain;
    std::shared_ptr<Plan> plan;
    std::vector<std::shared_ptr<Grant>> grants;
    std::vector<Tail> tails;
    size_t pages = 0;
    size_t count = 0;
    size_t scopes = 0;
    size_t parallelShards = 0;
    std::vector<Scope *> pinnedScopes;
    std::atomic<bool> pinned{ false };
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
                          ParentNames *borrowed = nullptr, size_t knownScopes = 0)
{
    std::optional<Ordinals> scopes;
    if (!knownScopes) {
        scopes.emplace(grants.size());
    }
    Ordinals parents(grants.size());
    std::vector<uint16_t> ids;
    size_t scopeCount = knownScopes;
    for (size_t i = 0; i < grants.size(); ++i) {
        const auto &g = grants[i];
        if (scopes) {
            auto &scopeId = scopes->Find(reinterpret_cast<uintptr_t>(g->scope.get()), [&](size_t j) {
                return grants[j]->scope == g->scope;
            });
            if (!scopeId) {
                scopeId = static_cast<uint16_t>(i + 1);
                ++scopeCount;
            }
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
    out->scopes = fast ? FlatParents(out->grants, slices, keys, lengths, borrow ? &parents : nullptr,
                                     out->pinnedScopes.size())
                       : MapParents(out->grants, slices, keys, lengths);
    const auto &selected = remote ? *remote : sel;
    const auto deduped = times.Now();
    times.dedup = deduped - snapped;
    policy.directRanges = borrow && domain->directRanges;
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
