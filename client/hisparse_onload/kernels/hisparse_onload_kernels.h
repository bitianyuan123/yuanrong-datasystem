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
 * Description: C entry points of the device operators. Build all kernel sources of this directory into one
 * shared library with nvcc -shared -Xcompiler -fPIC.
 *
 * NOT COMPILED in the development environment (no CUDA toolkit). Every buffer except the layouts and the
 * status must be device memory. Launches are stream ordered and safe to capture; the caller keeps the
 * page table, the plan and the destination alive until the stream passes the launch.
 */
#ifndef DATASYSTEM_CLIENT_HISPARSE_ONLOAD_KERNELS_HISPARSE_ONLOAD_KERNELS_H
#define DATASYSTEM_CLIENT_HISPARSE_ONLOAD_KERNELS_HISPARSE_ONLOAD_KERNELS_H

#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

typedef struct {
    int64_t offset;
    int64_t tokenStride;
    int64_t bytes;
} HisparseOnloadSegment;

typedef struct {
    int64_t pageTokens;
    int64_t pageBytes;
    int64_t pageStride;
    int64_t blockPages;
    int64_t blockStride;
    int32_t segmentCount;
    HisparseOnloadSegment segments[4];
} HisparseOnloadRowLayout;

typedef struct {
    const uint8_t *base;
    int64_t length;
    int64_t validRows;
} HisparseOnloadDevicePage;

typedef struct {
    const HisparseOnloadDevicePage *pages;
    int64_t pageCount;
} HisparseOnloadDeviceBinding;

/* code is a StatusCode value (0 until an entry fails); failedIndex is the first failure a thread observed. */
typedef struct {
    int32_t code;
    int32_t reserved;
    int64_t rows;
    int64_t bytes;
    int64_t failedIndex;
} HisparseOnloadTransferStatus;

enum {
    HISPARSE_ONLOAD_KERNEL_OK = 0,
    HISPARSE_ONLOAD_KERNEL_INVALID_ARGUMENT = 1,
    HISPARSE_ONLOAD_KERNEL_LAUNCH_FAILED = 2,
};

/* entries: device int64[count * 3] = (source page, row in page, destination row). */
int32_t HisparseOnloadGatherRows(const HisparseOnloadDeviceBinding *binding, const HisparseOnloadRowLayout *src,
                                 const HisparseOnloadRowLayout *dst, const int64_t *entries, int64_t count,
                                 uint8_t *dstBase, int64_t dstRows, int64_t dstBytes,
                                 HisparseOnloadTransferStatus *status, void *stream);

/* ranges: device int64[count * 4] = (source row, destination page, first destination row, rows). */
int32_t HisparseOnloadWriteBlocks(const uint8_t *srcBase, int64_t srcBytes, const HisparseOnloadRowLayout *src,
                                  int64_t srcRows, const HisparseOnloadDeviceBinding *binding,
                                  const HisparseOnloadRowLayout *dst, const int64_t *ranges, int64_t count,
                                  HisparseOnloadTransferStatus *status, void *stream);

/* Outputs keep the [requests, width] shape: row r holds its ready pairs from column 0, then nothing. */
int32_t HisparseOnloadCompactByReach(const int64_t *srcRows, const int64_t *dstRows, const int64_t *counts,
                                     int64_t requests, int64_t width, const uint8_t *reach, int64_t reachPages,
                                     int64_t pageTokens, int64_t *readySrc, int64_t *readyDst, int64_t *readyCounts,
                                     int64_t *pendingSrc, int64_t *pendingCounts, int32_t *code, void *stream);

#ifdef __cplusplus
}
#endif

#endif  // DATASYSTEM_CLIENT_HISPARSE_ONLOAD_KERNELS_HISPARSE_ONLOAD_KERNELS_H
