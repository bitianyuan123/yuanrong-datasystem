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

#ifndef DATASYSTEM_EXPLICIT_HUGE_PAGE_H
#define DATASYSTEM_EXPLICIT_HUGE_PAGE_H

#include <cerrno>
#include <cstdint>
#include <cstdlib>
#include <string_view>
#include <sys/mman.h>
#ifdef __linux__
#include <linux/memfd.h>
#include <sys/prctl.h>
#include <sys/vfs.h>
#endif

namespace datasystem::memory {
struct ExplicitHugePage {
    uint64_t bytes = 0;
    unsigned int fileFlags = 0;
    unsigned int mapFlags = 0;

    static bool Parse(const char *env, uint64_t size, bool shared, ExplicitHugePage &result)
    {
        result = {};
        const std::string_view value = env ? env : "";
        if (value.empty() || value == "0") {
            return true;
        }
#if defined(MAP_HUGETLB) && defined(MAP_HUGE_SHIFT) && defined(MFD_HUGE_SHIFT) && defined(MFD_HUGETLB)
        constexpr struct {
            std::string_view mib;
            unsigned int shift;
        } sizes[] = { { "2", 21U }, { "32", 25U }, { "512", 29U }, { "1024", 30U } };
        unsigned int shift = 0;
        for (const auto &page : sizes) {
            if (value == page.mib) {
                shift = page.shift;
                break;
            }
        }
        if (!shift || !size || size % (uint64_t{ 1 } << shift)) {
            return false;
        }
        result.bytes = uint64_t{ 1 } << shift;
        if (shared) {
            result.fileFlags = MFD_HUGETLB | (shift << MFD_HUGE_SHIFT);
        }
        result.mapFlags = MAP_HUGETLB | (shift << MAP_HUGE_SHIFT);
        return true;
#else
        (void)size;
        (void)shared;
        return false;
#endif
    }

    bool MatchesFile(int fd) const
    {
#ifdef __linux__
        struct statfs fs {};
        return bytes == 0 || (fstatfs(fd, &fs) == 0 && static_cast<uint64_t>(fs.f_bsize) == bytes);
#else
        (void)fd;
        return bytes == 0;
#endif
    }
};

struct TransparentPageAdvice {
    int mode = 0;

    static bool Parse(const char *setting, bool hugeTlb, TransparentPageAdvice &out)
    {
        out = {};
        if (setting == nullptr) {
            return true;
        }
#if defined(MADV_HUGEPAGE) && defined(MADV_NOHUGEPAGE)
        std::string_view value(setting);
        if (!hugeTlb && (value == "on" || value == "off")) {
            out.mode = value == "on" ? MADV_HUGEPAGE : MADV_NOHUGEPAGE;
            return true;
        }
#else
        (void)hugeTlb;
#endif
        return false;
    }

    int Apply(void *base, size_t size) const
    {
#if defined(PR_GET_THP_DISABLE) && defined(MADV_HUGEPAGE)
        if (mode == MADV_HUGEPAGE) {
            const int disabled = prctl(PR_GET_THP_DISABLE, 0UL, 0UL, 0UL, 0UL);
            if (disabled < 0) {
                return errno;
            }
            if (disabled == 1) {
                return EACCES;
            }
        }
#endif
        return (mode == 0 || madvise(base, size, mode) == 0) ? 0 : errno;
    }

    int Populate(void *base, size_t size) const
    {
#ifdef MADV_POPULATE_WRITE
        return madvise(base, size, MADV_POPULATE_WRITE) == 0 ? 0 : errno;
#else
        (void)base;
        (void)size;
        return ENOTSUP;
#endif
    }
};
}  // namespace datasystem::memory
#endif
