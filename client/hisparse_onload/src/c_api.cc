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

#include "hisparse_onload/c_api.h"

#include <atomic>
#include <cstring>
#include <string>
#include <vector>

#include "hisparse_onload/compact.h"
#include "hisparse_onload/store.h"
#include "hisparse_onload/transfer.h"

namespace datasystem {
namespace hisparse_onload {
namespace {
constexpr int32_t INT64S_PER_SEGMENT = 3;

static_assert(sizeof(GatherEntry) == 3 * sizeof(int64_t), "gather entries are three int64 values");

std::atomic<int64_t> g_deferredCalls{ 0 };

Status DeferredHook(const std::string &, int64_t, std::vector<uint8_t> *)
{
    ++g_deferredCalls;
    return Status(StatusCode::K_PENDING);
}

RowLayout ToLayout(const HisparseOnloadLayout *layout)
{
    RowLayout result;
    result.pageTokens = layout->pageTokens;
    result.pageBytes = layout->pageBytes;
    result.pageStride = layout->pageStride;
    result.blockPages = layout->blockPages;
    result.blockStride = layout->blockStride;
    result.segmentCount = static_cast<int32_t>(layout->segmentCount);
    for (int32_t segment = 0; segment < kMaxSegments; ++segment) {
        const int64_t *values = layout->segments + INT64S_PER_SEGMENT * segment;
        result.segments[segment] = Segment{ values[0], values[1], values[2] };
    }
    return result;
}

std::vector<std::string> ToKeys(const char *const *keys, int64_t count)
{
    std::vector<std::string> result;
    result.reserve(static_cast<size_t>(count));
    for (int64_t i = 0; i < count; ++i) {
        result.emplace_back(keys[i]);
    }
    return result;
}

int32_t Code(const Status &status)
{
    return static_cast<int32_t>(status.code);
}

Binding ToBinding(const uintptr_t *pageBases, const int64_t *pageLengths, const int64_t *validRows, int64_t pageCount,
                  int32_t access, int64_t generation, std::vector<BoundPage> *pages)
{
    pages->resize(static_cast<size_t>(pageCount));
    for (int64_t i = 0; i < pageCount; ++i) {
        (*pages)[i] = BoundPage{ reinterpret_cast<uint8_t *>(pageBases[i]), pageLengths[i],
                                 validRows == nullptr ? 0 : validRows[i] };
    }
    return Binding{ pages->data(), pageCount, generation, access };
}

void FillReport(const TransferReport &native, HisparseOnloadReport *report)
{
    report->status = static_cast<int64_t>(native.status.code);
    report->rows = native.rows;
    report->bytes = native.bytes;
    report->failedIndex = native.failedIndex;
}

int64_t *CopyOf(const std::vector<int64_t> &source)
{
    if (source.empty()) {
        return nullptr;
    }
    int64_t *copy = new int64_t[source.size()];
    std::memcpy(copy, source.data(), source.size() * sizeof(int64_t));
    return copy;
}

void FillCompact(const CompactResult &result, HisparseOnloadCompact *compact)
{
    std::memset(compact, 0, sizeof(*compact));
    compact->readySrc = CopyOf(result.readySrc);
    compact->readyDst = CopyOf(result.readyDst);
    compact->readyPositions = CopyOf(result.readyPositions);
    compact->readyCounts = CopyOf(result.readyCounts);
    compact->pendingSrc = CopyOf(result.pendingSrc);
    compact->pendingPositions = CopyOf(result.pendingPositions);
    compact->pendingCounts = CopyOf(result.pendingCounts);
    compact->readyCount = static_cast<int64_t>(result.readySrc.size());
    compact->pendingCount = static_cast<int64_t>(result.pendingSrc.size());
    compact->requests = static_cast<int64_t>(result.readyCounts.size());
}
}  // namespace
}  // namespace hisparse_onload
}  // namespace datasystem

using namespace datasystem::hisparse_onload;

struct HisparseOnloadStore {
    explicit HisparseOnloadStore(const Store::Options &options) : store(options)
    {
    }

    Store store;
};

HisparseOnloadStore *hisparse_onload_store_create(int64_t budgetBytes, int32_t durableBackend, int32_t externalBacking)
{
    Store::Options options;
    options.localBudgetBytes = budgetBytes;
    options.durableBackend = durableBackend != 0;
    options.externalBacking = externalBacking != 0;
    return new (std::nothrow) HisparseOnloadStore(options);
}

void hisparse_onload_store_destroy(HisparseOnloadStore *store)
{
    delete store;
}

int32_t hisparse_onload_resolve(HisparseOnloadStore *store, const char *const *keys, int64_t count,
                                HisparseOnloadHint *hints)
{
    if (store == nullptr || hints == nullptr) {
        return static_cast<int32_t>(StatusCode::K_INVALID_ARGUMENT);
    }
    std::vector<LocationHint> found;
    const Status status = store->store.Resolve(ToKeys(keys, count), &found);
    for (size_t i = 0; i < found.size(); ++i) {
        hints[i].version = found[i].contentVersion;
        hints[i].locality = static_cast<int64_t>(found[i].locality);
        hints[i].size = found[i].size;
        hints[i].manifestVersion = found[i].manifestVersion;
    }
    return Code(status);
}

int32_t hisparse_onload_prefetch(HisparseOnloadStore *store, const char *const *keys, const int64_t *versions,
                                 int64_t count, int64_t byteBudget, uint64_t *ticket, int32_t *statuses)
{
    if (store == nullptr || ticket == nullptr) {
        return static_cast<int32_t>(StatusCode::K_INVALID_ARGUMENT);
    }
    std::vector<ObjectRef> refs;
    refs.reserve(static_cast<size_t>(count));
    for (int64_t i = 0; i < count; ++i) {
        refs.push_back(ObjectRef{ keys[i], versions[i] });
    }
    std::vector<PrefetchItem> items;
    const Status status = store->store.Prefetch(refs, byteBudget, ticket, &items);
    for (size_t i = 0; i < items.size() && statuses != nullptr; ++i) {
        statuses[i] = static_cast<int32_t>(items[i].status.code);
    }
    return Code(status);
}

int32_t hisparse_onload_prefetch_poll(HisparseOnloadStore *store, uint64_t ticket, int32_t *statuses, int64_t capacity,
                                      int64_t *count)
{
    if (store == nullptr || count == nullptr) {
        return static_cast<int32_t>(StatusCode::K_INVALID_ARGUMENT);
    }
    std::vector<PrefetchItem> items;
    const Status status = store->store.PollPrefetch(ticket, &items);
    *count = static_cast<int64_t>(items.size());
    for (size_t i = 0; i < items.size() && static_cast<int64_t>(i) < capacity; ++i) {
        statuses[i] = static_cast<int32_t>(items[i].status.code);
    }
    return Code(status);
}

int32_t hisparse_onload_prefetch_cancel(HisparseOnloadStore *store, uint64_t ticket)
{
    return store == nullptr ? static_cast<int32_t>(StatusCode::K_INVALID_ARGUMENT)
                            : Code(store->store.CancelPrefetch(ticket));
}

int32_t hisparse_onload_acquire_read(HisparseOnloadStore *store, const char *key, int64_t version, int64_t offset,
                                     int64_t length, HisparseOnloadLease *lease)
{
    if (store == nullptr || key == nullptr || lease == nullptr) {
        return static_cast<int32_t>(StatusCode::K_INVALID_ARGUMENT);
    }
    ReadLease native;
    const Status status = store->store.AcquireRead(ObjectRef{ key, version }, offset, length, &native);
    lease->opId = native.leaseId;
    lease->offset = native.offset;
    lease->length = native.length;
    lease->generation = native.extentGeneration;
    lease->version = native.contentVersion;
    return Code(status);
}

int32_t hisparse_onload_release(HisparseOnloadStore *store, uint64_t leaseId)
{
    if (store == nullptr) {
        return static_cast<int32_t>(StatusCode::K_INVALID_ARGUMENT);
    }
    ReadLease lease;
    lease.leaseId = leaseId;
    return Code(store->store.Release(lease));
}

int32_t hisparse_onload_read_region(HisparseOnloadStore *store, uint64_t leaseId, const uint8_t **data,
                                    int64_t *length)
{
    if (store == nullptr || data == nullptr || length == nullptr) {
        return static_cast<int32_t>(StatusCode::K_INVALID_ARGUMENT);
    }
    return Code(store->store.ReadRegion(leaseId, data, length));
}

int32_t hisparse_onload_retain(HisparseOnloadStore *store, const char *pageKey, int64_t manifestVersion,
                               uint64_t requestEpoch, int64_t *grantedVersion)
{
    if (store == nullptr || pageKey == nullptr || grantedVersion == nullptr) {
        return static_cast<int32_t>(StatusCode::K_INVALID_ARGUMENT);
    }
    LogicalRef logical;
    const Status status = store->store.Retain(pageKey, manifestVersion, requestEpoch, &logical);
    *grantedVersion = logical.manifestVersion;
    return Code(status);
}

int32_t hisparse_onload_drop_logical_ref(HisparseOnloadStore *store, const char *pageKey, int64_t manifestVersion)
{
    if (store == nullptr || pageKey == nullptr) {
        return static_cast<int32_t>(StatusCode::K_INVALID_ARGUMENT);
    }
    return Code(store->store.DropLogicalRef(LogicalRef{ pageKey, manifestVersion, 0 }));
}

int32_t hisparse_onload_begin_write(HisparseOnloadStore *store, const char *objectKey, const char *pageKey,
                                    int32_t shared, int64_t size, int64_t requestEpoch, int64_t branchEpoch,
                                    HisparseOnloadLease *lease)
{
    if (store == nullptr || objectKey == nullptr || lease == nullptr) {
        return static_cast<int32_t>(StatusCode::K_INVALID_ARGUMENT);
    }
    WriteIntent intent{ objectKey, pageKey == nullptr ? "" : pageKey, "kv", size, shared != 0, requestEpoch,
                        branchEpoch };
    WriteLease native;
    const Status status = store->store.BeginWrite(intent, &native);
    lease->opId = native.opId;
    lease->offset = native.offset;
    lease->length = native.length;
    lease->generation = native.extentGeneration;
    lease->version = -1;
    return Code(status);
}

int32_t hisparse_onload_write_region(HisparseOnloadStore *store, uint64_t opId, uint8_t **data, int64_t *length)
{
    if (store == nullptr || data == nullptr || length == nullptr) {
        return static_cast<int32_t>(StatusCode::K_INVALID_ARGUMENT);
    }
    return Code(store->store.WriteRegion(opId, data, length));
}

int32_t hisparse_onload_commit(HisparseOnloadStore *store, uint64_t opId, int64_t generation, int64_t validBytes,
                               uint64_t digest, int32_t ack, HisparseOnloadReceipt *receipt)
{
    if (store == nullptr || receipt == nullptr) {
        return static_cast<int32_t>(StatusCode::K_INVALID_ARGUMENT);
    }
    WriteLease lease;
    lease.opId = opId;
    lease.extentGeneration = generation;
    CommitReceipt native;
    const Status status = store->store.Commit(lease, validBytes, digest,
                                              ack == 0 ? AckLevel::K_OWNER : AckLevel::K_DURABLE, &native);
    receipt->opId = native.opId;
    receipt->version = native.contentVersion;
    receipt->validBytes = native.validBytes;
    receipt->ack = static_cast<int64_t>(native.ack);
    receipt->state = static_cast<int64_t>(native.state);
    return Code(status);
}

int32_t hisparse_onload_abort(HisparseOnloadStore *store, uint64_t opId, int64_t generation)
{
    if (store == nullptr) {
        return static_cast<int32_t>(StatusCode::K_INVALID_ARGUMENT);
    }
    WriteLease lease;
    lease.opId = opId;
    lease.extentGeneration = generation;
    return Code(store->store.Abort(lease));
}

int32_t hisparse_onload_query_commit(HisparseOnloadStore *store, uint64_t opId, HisparseOnloadReceipt *receipt)
{
    if (store == nullptr || receipt == nullptr) {
        return static_cast<int32_t>(StatusCode::K_INVALID_ARGUMENT);
    }
    CommitReceipt native;
    const Status status = store->store.QueryCommit(opId, &native);
    receipt->opId = native.opId;
    receipt->version = native.contentVersion;
    receipt->validBytes = native.validBytes;
    receipt->ack = static_cast<int64_t>(native.ack);
    receipt->state = static_cast<int64_t>(native.state);
    return Code(status);
}

int32_t hisparse_onload_publish_manifest(HisparseOnloadStore *store, const char *pageKey, const char *compatibilityId,
                                         int64_t validTokens, const char *const *keys, const int64_t *versions,
                                         const int64_t *lengths, const uint64_t *digests, int64_t count, int32_t ack,
                                         int64_t *manifestVersion, int32_t *grantedAck)
{
    if (store == nullptr || pageKey == nullptr || manifestVersion == nullptr || grantedAck == nullptr) {
        return static_cast<int32_t>(StatusCode::K_INVALID_ARGUMENT);
    }
    Manifest manifest;
    manifest.pageKey = pageKey;
    manifest.compatibilityId = compatibilityId == nullptr ? "" : compatibilityId;
    manifest.validTokens = validTokens;
    for (int64_t i = 0; i < count; ++i) {
        manifest.shards.push_back(
            ShardRef{ keys[i], versions[i], lengths[i], digests == nullptr ? 0 : digests[i] });
    }
    ManifestReceipt native;
    const Status status = store->store.PublishManifest(
        manifest, ack == 0 ? AckLevel::K_OWNER : AckLevel::K_DURABLE, &native);
    *manifestVersion = native.manifestVersion;
    *grantedAck = static_cast<int32_t>(native.ack);
    return Code(status);
}

int32_t hisparse_onload_expire(HisparseOnloadStore *store, const char *key, int64_t ttlNs)
{
    return store == nullptr || key == nullptr ? static_cast<int32_t>(StatusCode::K_INVALID_ARGUMENT)
                                              : Code(store->store.Expire(key, ttlNs));
}

int32_t hisparse_onload_evict(HisparseOnloadStore *store, const char *key)
{
    return store == nullptr || key == nullptr ? static_cast<int32_t>(StatusCode::K_INVALID_ARGUMENT)
                                              : Code(store->store.Evict(key));
}

int32_t hisparse_onload_spill(HisparseOnloadStore *store, const char *key)
{
    return store == nullptr || key == nullptr ? static_cast<int32_t>(StatusCode::K_INVALID_ARGUMENT)
                                              : Code(store->store.Spill(key));
}

int32_t hisparse_onload_set_remote_copy(HisparseOnloadStore *store, const char *key, int64_t version,
                                        const uint8_t *bytes, int64_t length)
{
    if (store == nullptr || key == nullptr) {
        return static_cast<int32_t>(StatusCode::K_INVALID_ARGUMENT);
    }
    const std::vector<uint8_t> copy(bytes, bytes + (bytes == nullptr ? 0 : length));
    return Code(store->store.SetRemoteCopy(key, version, copy));
}

int32_t hisparse_onload_declare_remote(HisparseOnloadStore *store, const char *key, int64_t version, int64_t size)
{
    return store == nullptr || key == nullptr ? static_cast<int32_t>(StatusCode::K_INVALID_ARGUMENT)
                                              : Code(store->store.DeclareRemote(key, version, size));
}

int32_t hisparse_onload_complete_transfer(HisparseOnloadStore *store, const char *key, int64_t version,
                                          const uint8_t *bytes, int64_t length)
{
    return store == nullptr || key == nullptr ? static_cast<int32_t>(StatusCode::K_INVALID_ARGUMENT)
                                              : Code(store->store.CompleteTransfer(key, version, bytes, length));
}

int32_t hisparse_onload_finish_transfer(HisparseOnloadStore *store, const char *key, int64_t version, int32_t ok)
{
    return store == nullptr || key == nullptr ? static_cast<int32_t>(StatusCode::K_INVALID_ARGUMENT)
                                              : Code(store->store.FinishTransfer(key, version, ok != 0));
}

int32_t hisparse_onload_defer_transfers(HisparseOnloadStore *store, int32_t enable)
{
    if (store == nullptr) {
        return static_cast<int32_t>(StatusCode::K_INVALID_ARGUMENT);
    }
    if (enable != 0) {
        g_deferredCalls = 0;
        store->store.SetTransferHook(&DeferredHook);
    } else {
        store->store.ResetTransferHook();
    }
    return static_cast<int32_t>(StatusCode::K_OK);
}

int64_t hisparse_onload_deferred_transfer_calls(void)
{
    return g_deferredCalls.load();
}

void hisparse_onload_restart(HisparseOnloadStore *store)
{
    if (store != nullptr) {
        store->store.Restart();
    }
}

int64_t hisparse_onload_local_bytes(HisparseOnloadStore *store)
{
    return store == nullptr ? 0 : store->store.LocalBytesUsed();
}

int64_t hisparse_onload_generation(HisparseOnloadStore *store)
{
    return store == nullptr ? 0 : store->store.Generation();
}

int32_t hisparse_onload_locality(HisparseOnloadStore *store, const char *key)
{
    if (store == nullptr || key == nullptr) {
        return static_cast<int32_t>(StatusCode::K_INVALID_ARGUMENT);
    }
    return static_cast<int32_t>(store->store.LocalityOf(key));
}

int32_t hisparse_onload_gather_rows(const uintptr_t *pageBases, const int64_t *pageLengths, const int64_t *validRows,
                                    int64_t pageCount, int32_t access, int64_t generation,
                                    const HisparseOnloadLayout *srcLayout, const HisparseOnloadLayout *dstLayout,
                                    const int64_t *entries, int64_t count, int64_t dstRows, uint8_t *dstBase,
                                    int64_t dstBytes, HisparseOnloadReport *report)
{
    if (report == nullptr || srcLayout == nullptr || dstLayout == nullptr) {
        return static_cast<int32_t>(StatusCode::K_INVALID_ARGUMENT);
    }
    std::vector<BoundPage> pages;
    const Binding binding = ToBinding(pageBases, pageLengths, validRows, pageCount, access, generation, &pages);
    const GatherPlan plan{ reinterpret_cast<const GatherEntry *>(entries), count, 0 };
    TransferReport native;
    const Status status = GatherRows(binding, ToLayout(srcLayout), ToLayout(dstLayout), plan, dstRows, dstBase,
                                     dstBytes, &native);
    FillReport(native, report);
    return Code(status);
}

int32_t hisparse_onload_write_blocks(const uint8_t *src, int64_t srcBytes, int64_t srcRows,
                                     const HisparseOnloadLayout *srcLayout, const uintptr_t *pageBases,
                                     const int64_t *pageLengths, const int64_t *validRows, int64_t pageCount,
                                     int32_t access, int64_t generation, const HisparseOnloadLayout *dstLayout,
                                     const int64_t *ranges, int64_t count, HisparseOnloadReport *report)
{
    if (report == nullptr || srcLayout == nullptr || dstLayout == nullptr) {
        return static_cast<int32_t>(StatusCode::K_INVALID_ARGUMENT);
    }
    std::vector<BoundPage> pages;
    const Binding binding = ToBinding(pageBases, pageLengths, validRows, pageCount, access, generation, &pages);
    TransferReport native;
    const Status status = WriteBlocks(src, srcBytes, ToLayout(srcLayout), srcRows, binding, ToLayout(dstLayout),
                                      reinterpret_cast<const WriteRange *>(ranges), count, &native);
    FillReport(native, report);
    return Code(status);
}

int32_t hisparse_onload_compact_by_reach(const int64_t *srcRows, const int64_t *dstRows, const int64_t *counts,
                                         int64_t requests, int64_t width, const uint8_t *reach, int64_t reachPages,
                                         int64_t pageTokens, HisparseOnloadCompact *compact)
{
    if (compact == nullptr) {
        return static_cast<int32_t>(StatusCode::K_INVALID_ARGUMENT);
    }
    CompactResult result;
    const SegmentedPlan plan{ srcRows, dstRows, counts, requests, width };
    const Status status = CompactByReach(plan, reach, reachPages, pageTokens, &result);
    FillCompact(result, compact);
    return Code(status);
}

int32_t hisparse_onload_compact_by_mask(const int64_t *srcRows, const int64_t *dstRows, const int64_t *counts,
                                        int64_t requests, int64_t width, const uint8_t *mask,
                                        HisparseOnloadCompact *compact)
{
    if (compact == nullptr) {
        return static_cast<int32_t>(StatusCode::K_INVALID_ARGUMENT);
    }
    CompactResult result;
    const SegmentedPlan plan{ srcRows, dstRows, counts, requests, width };
    const Status status = CompactByMask(plan, mask, &result);
    FillCompact(result, compact);
    return Code(status);
}

void hisparse_onload_compact_free(HisparseOnloadCompact *compact)
{
    if (compact == nullptr) {
        return;
    }
    delete[] compact->readySrc;
    delete[] compact->readyDst;
    delete[] compact->readyPositions;
    delete[] compact->readyCounts;
    delete[] compact->pendingSrc;
    delete[] compact->pendingPositions;
    delete[] compact->pendingCounts;
    std::memset(compact, 0, sizeof(*compact));
}
