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

/**
 * Description: Flat C interface of the onload library for the Python SDK. Status codes match StatusCode.
 */
#ifndef DATASYSTEM_CLIENT_HISPARSE_ONLOAD_INCLUDE_HISPARSE_ONLOAD_C_API_H
#define DATASYSTEM_CLIENT_HISPARSE_ONLOAD_INCLUDE_HISPARSE_ONLOAD_C_API_H

#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

typedef struct HisparseOnloadStore HisparseOnloadStore;

typedef struct {
    int64_t pageTokens;
    int64_t pageBytes;
    int64_t pageStride;
    int64_t blockPages;
    int64_t blockStride;
    int64_t segmentCount;
    int64_t segments[12];
} HisparseOnloadLayout;

typedef struct {
    int64_t version;
    int64_t locality;
    int64_t size;
    int64_t manifestVersion;
} HisparseOnloadHint;

typedef struct {
    uint64_t opId;
    int64_t offset;
    int64_t length;
    int64_t generation;
    int64_t version;
} HisparseOnloadLease;

typedef struct {
    uint64_t opId;
    int64_t version;
    int64_t validBytes;
    int64_t ack;
    int64_t state;
} HisparseOnloadReceipt;

typedef struct {
    int64_t status;
    int64_t rows;
    int64_t bytes;
    int64_t failedIndex;
} HisparseOnloadReport;

typedef struct {
    int64_t *readySrc;
    int64_t *readyDst;
    int64_t *readyPositions;
    int64_t *readyCounts;
    int64_t *pendingSrc;
    int64_t *pendingPositions;
    int64_t *pendingCounts;
    int64_t readyCount;
    int64_t pendingCount;
    int64_t requests;
} HisparseOnloadCompact;

HisparseOnloadStore *hisparse_onload_store_create(int64_t budgetBytes, int32_t durableBackend, int32_t externalBacking);
void hisparse_onload_store_destroy(HisparseOnloadStore *store);

int32_t hisparse_onload_resolve(HisparseOnloadStore *store, const char *const *keys, int64_t count,
                                HisparseOnloadHint *hints);
int32_t hisparse_onload_prefetch(HisparseOnloadStore *store, const char *const *keys, const int64_t *versions,
                                 int64_t count, int64_t byteBudget, uint64_t *ticket, int32_t *statuses);
int32_t hisparse_onload_prefetch_poll(HisparseOnloadStore *store, uint64_t ticket, int32_t *statuses, int64_t capacity,
                                      int64_t *count);
int32_t hisparse_onload_prefetch_cancel(HisparseOnloadStore *store, uint64_t ticket);
int32_t hisparse_onload_acquire_read(HisparseOnloadStore *store, const char *key, int64_t version, int64_t offset,
                                     int64_t length, HisparseOnloadLease *lease);
int32_t hisparse_onload_release(HisparseOnloadStore *store, uint64_t leaseId);
int32_t hisparse_onload_read_region(HisparseOnloadStore *store, uint64_t leaseId, const uint8_t **data,
                                    int64_t *length);
int32_t hisparse_onload_retain(HisparseOnloadStore *store, const char *pageKey, int64_t manifestVersion,
                               uint64_t requestEpoch, int64_t *grantedVersion);
int32_t hisparse_onload_drop_logical_ref(HisparseOnloadStore *store, const char *pageKey, int64_t manifestVersion);

int32_t hisparse_onload_begin_write(HisparseOnloadStore *store, const char *objectKey, const char *pageKey,
                                    int32_t shared, int64_t size, int64_t requestEpoch, int64_t branchEpoch,
                                    HisparseOnloadLease *lease);
int32_t hisparse_onload_write_region(HisparseOnloadStore *store, uint64_t opId, uint8_t **data, int64_t *length);
int32_t hisparse_onload_commit(HisparseOnloadStore *store, uint64_t opId, int64_t generation, int64_t validBytes,
                               uint64_t digest, int32_t ack, HisparseOnloadReceipt *receipt);
int32_t hisparse_onload_abort(HisparseOnloadStore *store, uint64_t opId, int64_t generation);
int32_t hisparse_onload_query_commit(HisparseOnloadStore *store, uint64_t opId, HisparseOnloadReceipt *receipt);
int32_t hisparse_onload_publish_manifest(HisparseOnloadStore *store, const char *pageKey, const char *compatibilityId,
                                         int64_t validTokens, const char *const *keys, const int64_t *versions,
                                         const int64_t *lengths, const uint64_t *digests, int64_t count, int32_t ack,
                                         int64_t *manifestVersion, int32_t *grantedAck);

int32_t hisparse_onload_expire(HisparseOnloadStore *store, const char *key, int64_t ttlNs);
int32_t hisparse_onload_evict(HisparseOnloadStore *store, const char *key);
int32_t hisparse_onload_spill(HisparseOnloadStore *store, const char *key);
int32_t hisparse_onload_set_remote_copy(HisparseOnloadStore *store, const char *key, int64_t version,
                                        const uint8_t *bytes, int64_t length);
int32_t hisparse_onload_declare_remote(HisparseOnloadStore *store, const char *key, int64_t version, int64_t size);
int32_t hisparse_onload_complete_transfer(HisparseOnloadStore *store, const char *key, int64_t version,
                                          const uint8_t *bytes, int64_t length);
int32_t hisparse_onload_finish_transfer(HisparseOnloadStore *store, const char *key, int64_t version, int32_t ok);
int32_t hisparse_onload_defer_transfers(HisparseOnloadStore *store, int32_t enable);
int64_t hisparse_onload_deferred_transfer_calls(void);
void hisparse_onload_restart(HisparseOnloadStore *store);
int64_t hisparse_onload_local_bytes(HisparseOnloadStore *store);
int64_t hisparse_onload_generation(HisparseOnloadStore *store);
int32_t hisparse_onload_locality(HisparseOnloadStore *store, const char *key);

int32_t hisparse_onload_gather_rows(const uintptr_t *pageBases, const int64_t *pageLengths, const int64_t *validRows,
                                    int64_t pageCount, int32_t access, int64_t generation,
                                    const HisparseOnloadLayout *src, const HisparseOnloadLayout *dst,
                                    const int64_t *entries, int64_t count, int64_t dstRows, uint8_t *dstBase,
                                    int64_t dstBytes, HisparseOnloadReport *report);
int32_t hisparse_onload_write_blocks(const uint8_t *src, int64_t srcBytes, int64_t srcRows,
                                     const HisparseOnloadLayout *srcLayout, const uintptr_t *pageBases,
                                     const int64_t *pageLengths, const int64_t *validRows, int64_t pageCount,
                                     int32_t access, int64_t generation, const HisparseOnloadLayout *dstLayout,
                                     const int64_t *ranges, int64_t count, HisparseOnloadReport *report);
int32_t hisparse_onload_compact_by_reach(const int64_t *srcRows, const int64_t *dstRows, const int64_t *counts,
                                         int64_t requests, int64_t width, const uint8_t *reach, int64_t reachPages,
                                         int64_t pageTokens, HisparseOnloadCompact *compact);
int32_t hisparse_onload_compact_by_mask(const int64_t *srcRows, const int64_t *dstRows, const int64_t *counts,
                                        int64_t requests, int64_t width, const uint8_t *mask,
                                        HisparseOnloadCompact *compact);
void hisparse_onload_compact_free(HisparseOnloadCompact *compact);

#ifdef __cplusplus
}
#endif
#endif  // DATASYSTEM_CLIENT_HISPARSE_ONLOAD_INCLUDE_HISPARSE_ONLOAD_C_API_H
