/**
 * Copyright (c) Huawei Technologies Co., Ltd. 2025. All rights reserved.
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
 * Description: Memory mmap instance.
 */

#include "datasystem/common/shared_memory/mmap/mem_mmap.h"
#include "datasystem/common/shared_memory/mmap/explicit_huge_page.h"
#include "datasystem/common/shared_memory/mmap/transport_page_audit.h"
#include "datasystem/common/shared_memory/mmap/transport_numa.h"

#include <fcntl.h>
#include <optional>
#include <sstream>
#ifdef __linux__
#include <linux/memfd.h>
#endif
#include <sys/mman.h>
#include <sys/syscall.h>
#include <unistd.h>
#include <limits.h>

#include "datasystem/common/flags/flags.h"
#include "datasystem/common/shared_memory/mmap/allocation.h"
#include "datasystem/common/flags/common_flags.h"
#include "datasystem/common/util/numa_util.h"
#include "datasystem/common/util/status_helper.h"
#include "datasystem/common/util/strings_util.h"
#include "datasystem/common/util/timer.h"
#include "datasystem/utils/optional.h"
#include "datasystem/utils/status.h"

#include "datasystem/common/rdma/fast_transport_base.h"

DS_DEFINE_bool(enable_fallocate, true,
               "Due to Kubernetes' (k8s) resource calculation policies, "
               "shared memory is sometimes counted twice,"
               "which can lead to client crashes.To address this issue, "
               "fallocate is employed to link the client and worker nodes for shared memory,"
               "Enabling fallocate will lower the efficiency of memory allocation"
               "By default, fallocate is enabled.");
DS_DEFINE_bool(
    enable_thp, false,
    "Control this process by enabling transparent huge pages, default is disabled. Enable Transparent Huge Pages (THP) "
    "can enhance performance and reduce page table overhead, but it may also lead to increased memory usage");

namespace datasystem {
namespace memory {

Status MemMmap::Initialize(uint64_t size, bool populate, bool hugepage)
{
    // 1. Create tmpfs file.
    std::string tmpfs = "datasystem";
    std::string hugeTlbOpenHint = "";

    ExplicitHugePage page;
    CHECK_FAIL_RETURN_STATUS(ExplicitHugePage::Parse(std::getenv("DS_URMA_WORKER_HUGEPAGE_MB"), size, true, page)
                                 && (!page.bytes || hugepage),
                             K_INVALID, "Explicit Worker HugeTLB requires --enable_huge_tlb, 2/32/512/1024 MiB, "
                                        "supported headers and an aligned arena");
    TransparentPageAdvice thp;
    CHECK_FAIL_RETURN_STATUS(TransparentPageAdvice::Parse(std::getenv("DS_URMA_WORKER_THP"), hugepage, thp),
                             K_INVALID, "DS_URMA_WORKER_THP requires on/off and a non-HugeTLB arena");
    TransportNuma placement;
    CHECK_FAIL_RETURN_STATUS(placement.Parse(std::getenv("DS_URMA_WORKER_NUMA_NODE")), K_INVALID,
                             "DS_URMA_WORKER_NUMA_NODE must be a decimal node in [0, 254]");
    const bool registerArena = IsUrmaEnabled() && IsRegisterWholeArenaEnabled();
    const std::string &policy = FLAGS_shared_memory_distribution_policy;
    CHECK_FAIL_RETURN_STATUS(!placement.Enabled() || (registerArena && policy == "none"), K_INVALID,
                             "Explicit Worker NUMA binding requires URMA, whole arena and distribution policy none");
    unsigned int mfdFlag = MFD_ALLOW_SEALING;
    if (hugepage) {
#ifdef MFD_HUGETLB
        mfdFlag = MFD_ALLOW_SEALING | MFD_HUGETLB | page.fileFlags;
        hugeTlbOpenHint = " huge tlb is open, this probably means you have to increase /proc/sys/vm/nr_hugepages";
#else
        RETURN_STATUS(StatusCode::K_RUNTIME_ERROR, "Huge tlb not support!");
#endif
    }

    // memfd_create is not defined in EulerOS, use syscall instead for compatibility purposes.
    fd_ = syscall(SYS_memfd_create, tmpfs.c_str(), mfdFlag);
    CHECK_FAIL_RETURN_STATUS(fd_ >= 0, StatusCode::K_RUNTIME_ERROR,
                             "memfd_create failed: " + StrErr(errno) + hugeTlbOpenHint);

    if (!page.MatchesFile(fd_)) {
        RETRY_ON_EINTR(close(fd_));
        fd_ = -1;
        RETURN_STATUS(K_RUNTIME_ERROR, "Unexpected Worker HugeTLB memfd page size");
    }
    unsigned int flags = MAP_SHARED;
    if (hugepage) {
        flags = MAP_SHARED | MAP_HUGETLB | page.mapFlags;
    }
    if (populate && !thp.mode && !placement.Enabled()) {
        flags |= MAP_POPULATE;
    }
    type_ = "memory";
    RETURN_IF_NOT_OK(SetupFileMapping(size, flags, true));
    if (page.bytes) {
        LOG(INFO) << "[URMA_HUGETLB] Worker arena bytes=" << size << " page_bytes=" << page.bytes;
    }
    if (thp.mode) {
        int err = thp.Apply(pointer_, mmapSize_);
        CHECK_FAIL_RETURN_STATUS(err == 0, K_RUNTIME_ERROR,
                                 "Worker THP advice failed (on requires --enable_thp=true): " + StrErr(err));
    } else if (FLAGS_enable_thp && !hugepage) {
        int ret = madvise(pointer_, mmapSize_, MADV_HUGEPAGE);
        if (ret != 0) {
            LOG(WARNING) << "madvise HUGEPAGE " << type_ << " failed: " << StrErr(errno);
        }
    }
    if (placement.Enabled()) {
        const int err = placement.BindAndPopulate(pointer_, mmapSize_, page.bytes);
        CHECK_FAIL_RETURN_STATUS(err == 0, K_RUNTIME_ERROR,
                                 "Worker NUMA bind, prefault or placement verification failed: " + StrErr(err));
    } else if (registerArena && (policy == "interleave_all_numa" || policy == "interleave_affinity_numa")) {
        Timer timer;
        Status rc = (policy == "interleave_all_numa") ? DistributeMemoryAcrossAllNumaNodes(pointer_, mmapSize_)
                                                      : DistributeMemoryAcrossAffinityNumaNodes(pointer_, mmapSize_);
        LOG_IF_ERROR(rc, "DistributeMemoryAcross failed");
        LOG(INFO) << "DistributeMemory with policy " << policy << " took " << timer.ElapsedMilliSecond() << "ms";
    }
    if (populate && thp.mode && !placement.Enabled()) {
        int err = thp.Populate(pointer_, mmapSize_);
        CHECK_FAIL_RETURN_STATUS(err == 0, K_RUNTIME_ERROR,
                                 "Worker prefault after THP advice failed: " + StrErr(err));
    }
    // If urma or rdma is enabled, register the memory.
    RETURN_IF_NOT_OK(RegisterFastTransportMemory(pointer_, mmapSize_));
    if (TransportPageAudit::Enabled()) {
        if (placement.Enabled()) {
            LOG(INFO) << placement.RegistrationTiming("worker", mmapSize_);
        }
        LOG(INFO) << TransportPageAudit::Describe("worker", pointer_, mmapSize_);
        LOG(INFO) << placement.Describe("worker", pointer_, mmapSize_, page.bytes, registerArena);
    }
    // If Remote H2D is enabled, pin and register the npu memory
    RETURN_IF_NOT_OK(RegisterHostMemory(pointer_, mmapSize_));
    return Status::OK();
}

bool MemMmap::InRange(void *pointer, ptrdiff_t &offset)
{
    auto alloc = GetAllocation(pointer);
    if (alloc) {
        offset = alloc->offset;
        return true;
    }
    offset = 0;
    return false;
}

bool MemMmap::Commit(void *addr, size_t offset, size_t length)
{
    ptrdiff_t offsetInMmap = 0;
    if (!InRange(addr, offsetInMmap)) {
        return true;
    }
    VLOG(1) << "fallocate fd:" << fd_ << ", offsetInMmap:" << offsetInMmap << ", offset:" << offset
            << ", length:" << length;
    if (offsetInMmap < 0 || length > SSIZE_MAX || offset > SSIZE_MAX
        || offsetInMmap > SSIZE_MAX - static_cast<ssize_t>(offset)) {
        LOG(ERROR) << "Invalid Commit info: offsetInMmap:" << offsetInMmap << ", offset:" << offset
                   << ", length:" << length;
        return true;
    }
    if (!FLAGS_enable_fallocate) {
        return false;
    }
    // retry for EINTR
    int remainRetryTimes = 3;
    while (fallocate(fd_, 0, static_cast<ssize_t>(offsetInMmap + offset), static_cast<ssize_t>(length)) != 0) {
        LOG(ERROR) << "Failed to fallocate file:" << StrErr(errno);
        remainRetryTimes--;
        if (errno != EINTR || remainRetryTimes == 0) {
            return true;
        }
    }
    return false;
}

bool MemMmap::Decommit(void *addr, size_t offset, size_t length)
{
    if (IsFastTransportEnabled() || IsRemoteH2DEnabled()) {
        // if urma/rdma/RH2D is enabled memory is pinned
        // Decommit is a noop
        return false;
    }
    if (!FLAGS_enable_fallocate) {
        return false;
    }
    return BaseMmap::Decommit(addr, offset, length);
}

}  // namespace memory
}  // namespace datasystem
