/**
 * Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 * http://www.apache.org/licenses/LICENSE-2.0
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include <gtest/gtest.h>
#include <sys/syscall.h>
#include <unistd.h>
#include "datasystem/common/shared_memory/mmap/explicit_huge_page.h"
#include "datasystem/common/shared_memory/mmap/transport_page_audit.h"
#include "datasystem/common/shared_memory/mmap/transport_numa.h"

namespace datasystem::memory {
TEST(TransportPages, HugePageShiftsAndMisalignedPools)
{
    ExplicitHugePage page;
    EXPECT_FALSE(ExplicitHugePage::Parse("16", 1U << 30, true, page));
    EXPECT_FALSE(ExplicitHugePage::Parse("512", 1U << 28, false, page));
#if defined(MAP_HUGETLB) && defined(MAP_HUGE_SHIFT) && defined(MFD_HUGE_SHIFT) && defined(MFD_HUGETLB)
    for (unsigned int shift : { 21U, 25U, 29U, 30U }) {
        std::string label = std::to_string(1U << (shift - 20));
        ASSERT_TRUE(ExplicitHugePage::Parse(label.c_str(), 1U << 30, true, page));
        EXPECT_EQ(page.bytes, 1U << shift);
        EXPECT_EQ(page.fileFlags >> MFD_HUGE_SHIFT, shift);
        EXPECT_EQ(page.mapFlags >> MAP_HUGE_SHIFT, shift);
        EXPECT_FALSE(ExplicitHugePage::Parse(label.c_str(), (1U << 30) + 1, false, page));
        ASSERT_TRUE(ExplicitHugePage::Parse(label.c_str(), 1U << 30, false, page));
        EXPECT_EQ(page.fileFlags, 0U);
    }
#endif
}

TEST(TransportPages, AdviceIsOptInAndExcludesHugeTlb)
{
    TransparentPageAdvice thp;
    ASSERT_TRUE(TransparentPageAdvice::Parse(nullptr, true, thp));
    EXPECT_EQ(thp.Apply(nullptr, 1), 0);
    EXPECT_FALSE(TransparentPageAdvice::Parse("", false, thp));
    EXPECT_FALSE(TransparentPageAdvice::Parse("auto", false, thp));
    for (auto mode : { "on", "off" }) {
        EXPECT_FALSE(TransparentPageAdvice::Parse(mode, true, thp));
#if defined(MADV_HUGEPAGE) && defined(MADV_NOHUGEPAGE)
        ASSERT_TRUE(TransparentPageAdvice::Parse(mode, false, thp));
        EXPECT_NE(thp.Apply(reinterpret_cast<void *>(1), 1), 0);
#endif
    }
}

TEST(TransportPages, SummarizeSplitRegionsAndHideAddresses)
{
    std::string vma = "KernelPageSize: 64 kB\nMMUPageSize: 64 kB\nShmemPmdMapped: 64 kB\nVmFlags: rd wr hg\n";
    std::istringstream full("20000-30000 rw-s\n" + vma + "30000-40000 rw-s\n" + vma);
    auto text = TransportPageAudit::Summarize(full, "worker", 0x20000, 0x20000);
    EXPECT_NE(text.find("status=ok regions=2 kernel_kib=64"), std::string::npos);
    EXPECT_NE(text.find("shmem_pmd_kib=128"), std::string::npos);
    EXPECT_NE(text.find("hg=2"), std::string::npos);
    EXPECT_EQ(text.find("20000-"), std::string::npos);
    std::istringstream partial("20000-40000 rw-s\n" + vma);
    EXPECT_NE(TransportPageAudit::Summarize(partial, "client", 0x30000, 0x10000).find("status=ambiguous"),
              std::string::npos);
    std::istringstream missing("");
    EXPECT_NE(TransportPageAudit::Summarize(missing, "client", 0x30000, 0x10000).find("status=unavailable"),
              std::string::npos);
}

#if defined(SYS_memfd_create) && defined(MADV_POPULATE_WRITE) && defined(MADV_NOHUGEPAGE)
TEST(TransportPages, WorkerAndClientMappingsCanBeMeasuredBeforeUse)
{
    auto size = static_cast<size_t>(getpagesize()) * 4;
    TransparentPageAdvice thp;
    ASSERT_TRUE(TransparentPageAdvice::Parse("off", false, thp));
    for (bool shared : { false, true }) {
        int fd = -1;
        if (shared) {
            fd = syscall(SYS_memfd_create, "ds-test", 0);
            ASSERT_GE(fd, 0);
            const int rc = ftruncate(fd, static_cast<off_t>(size));
            if (rc) {
                close(fd);
            }
            ASSERT_EQ(rc, 0);
        }
        int flags = shared ? MAP_SHARED : MAP_PRIVATE | MAP_ANONYMOUS;
        void *base = mmap(nullptr, size, PROT_READ | PROT_WRITE, flags, fd, 0);
        if (shared) {
            close(fd);
        }
        ASSERT_NE(base, MAP_FAILED);
        int advise = thp.Apply(base, size);
        int populate = thp.Populate(base, size);
        auto summary = TransportPageAudit::Describe(shared ? "worker" : "client", base, size);
        EXPECT_EQ(munmap(base, size), 0);
        if (advise == EINVAL || populate == EINVAL || summary.find("status=unavailable") != std::string::npos) {
            GTEST_SKIP() << "THP or MADV_POPULATE_WRITE or procfs unavailable";
        }
        EXPECT_EQ(advise, 0);
        EXPECT_EQ(populate, 0);
        EXPECT_NE(summary.find("status=ok"), std::string::npos) << summary;
        EXPECT_NE(summary.find("nh=1"), std::string::npos) << summary;
    }
}
#endif

TEST(TransportPages, StrictNumaSettingsAndDisabledPath)
{
    TransportNuma placement;
    EXPECT_TRUE(placement.Parse(nullptr));
    EXPECT_FALSE(placement.Enabled());
    EXPECT_EQ(placement.BindAndPopulate(nullptr, 0, 0), 0);
    for (auto setting : { "0", "12", "63", "64", "254" }) {
        EXPECT_TRUE(placement.Parse(setting));
        EXPECT_TRUE(placement.Enabled());
        EXPECT_EQ(placement.target, std::stoi(setting));
    }
    for (auto setting : { "", "off", "+0", "1 ", "-1", "1,2", "255", "4294967297" }) {
        EXPECT_FALSE(placement.Parse(setting));
        EXPECT_FALSE(placement.Enabled());
    }
    ASSERT_TRUE(placement.Parse("0"));
    EXPECT_NE(placement.BindAndPopulate(nullptr, 1ULL << 30, 1ULL << 30), 0);
    EXPECT_NE(placement.BindAndPopulate(reinterpret_cast<void *>(1U << 21), 1U << 30, 1U << 30), 0);
}

TEST(TransportPages, StrictNumaRejectsPartialOrUnobservedPlacement)
{
    TransportNumaSample sample;
    EXPECT_EQ(sample.Result(0), ENODATA);
    sample.Observe(3, 3);
    sample.Observe(3, 3);
    EXPECT_EQ(sample.Result(3), 0);
    sample.Observe(1, 3);
    EXPECT_EQ(sample.Result(3), EXDEV);
    EXPECT_EQ(sample.Result(-1), 0);
    EXPECT_EQ(sample.samples, 3U);
    EXPECT_EQ(sample.onTarget, 2U);
    EXPECT_EQ(sample.minNode, 1);
    EXPECT_EQ(sample.maxNode, 3);
    sample.Observe(-ENOENT, 3);
    EXPECT_EQ(sample.Result(-1), ENOENT);
    EXPECT_EQ(sample.unknown, 1U);
    EXPECT_EQ(sample.onTarget, 2U);
}

#if defined(SYS_move_pages) && defined(SYS_mbind) && defined(SYS_memfd_create) && defined(MADV_POPULATE_WRITE)
TEST(TransportPages, BindBeforeFirstFaultForClientAndSharedWorker)
{
    const size_t size = getpagesize() * (TransportNuma::MAX_SAMPLES + 1);
    TransportNuma placement;
    void *probe = mmap(nullptr, size, PROT_READ | PROT_WRITE, MAP_ANONYMOUS | MAP_PRIVATE, -1, 0);
    ASSERT_NE(probe, MAP_FAILED);
    *static_cast<volatile char *>(probe) = 1;
    auto local = placement.Sample(probe, getpagesize(), 0);
    ASSERT_EQ(munmap(probe, size), 0);
    if (local.queryError == EPERM || local.queryError == EACCES || local.queryError == ENOSYS) {
        GTEST_SKIP() << "NUMA queries unavailable";
    }
    ASSERT_EQ(local.Result(-1), 0);
    ASSERT_TRUE(placement.Parse(std::to_string(local.minNode).c_str()));
    for (bool shared : { false, true }) {
        int fd = shared ? syscall(SYS_memfd_create, "ds-numa", 0) : -1;
        if (shared) {
            ASSERT_GE(fd, 0);
            const int rc = ftruncate(fd, static_cast<off_t>(size));
            if (rc) {
                close(fd);
            }
            ASSERT_EQ(rc, 0);
        }
        const int flags = shared ? MAP_SHARED : MAP_PRIVATE | MAP_ANONYMOUS;
        void *base = mmap(nullptr, size, PROT_READ | PROT_WRITE, flags, fd, 0);
        if (shared) {
            close(fd);
        }
        ASSERT_NE(base, MAP_FAILED);
        const int rc = placement.BindAndPopulate(base, size, 0);
        auto observed = placement.Sample(base, size, 0);
        auto text = placement.Describe(shared ? "worker" : "client", base, size, 0, false);
        EXPECT_EQ(munmap(base, size), 0);
        if (rc == EPERM || rc == EACCES || rc == ENOSYS || rc == EOPNOTSUPP) {
            GTEST_SKIP() << "NUMA or prefault unavailable";
        }
        ASSERT_EQ(rc, 0);
        EXPECT_EQ(observed.Result(placement.target), 0);
        EXPECT_EQ(observed.samples, TransportNuma::MAX_SAMPLES);
        EXPECT_EQ(observed.onTarget, observed.samples);
        const auto timing = placement.RegistrationTiming(shared ? "worker" : "client", size);
        EXPECT_NE(timing.find(" bind_ns="), std::string::npos);
        EXPECT_NE(timing.find(" prefault_ns="), std::string::npos);
        EXPECT_NE(timing.find(" verify_ns="), std::string::npos);
        EXPECT_NE(timing.find(" register_ns="), std::string::npos);
        EXPECT_NE(text.find("registered_bytes=0"), std::string::npos);
        EXPECT_NE(text.find("status=ok query_errno=0"), std::string::npos);
        EXPECT_EQ(text.find("0x"), std::string::npos);
    }
}
#endif
}  // namespace datasystem::memory
